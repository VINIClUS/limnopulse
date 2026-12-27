from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_deployments import (
    DynamoDeploymentRepository,
    deployment_marker_item,
    deployment_to_item,
)
from limnopulse_core.adapters.dynamodb_integrations import (
    device_integration_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder, DynamoV2RepositoryBase
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.deployments import Deployment, DeploymentStatus
from limnopulse_core.domain.ingestion import (
    IngressEnvelope,
    IngressFailureCategory,
    IngressRecord,
    IngressRecordAction,
)
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService
from limnopulse_workers.adapters.dynamodb_ingest_state import DynamoIngestStateRepository
from limnopulse_workers.services.ingest_processor import IngestMessageProcessor, RetryPolicy
from limnopulse_workers.services.ingest_state import IngestStateService
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import TelemetryPipeline
from tests.contracts.m1_fakes import InMemoryM1Repositories
from tests.contracts.test_p2_acceptance_gate import seed_legacy_device
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    DEFAULT_COMPONENT,
    DEVICE,
    INTEGRATION,
    RECEIVED,
    TENANT,
    device_integration,
    integration_account,
    source_observation,
)
from tests.support.ingestion_contract_kits import device as kit_device
from tests.support.ingestion_contract_kits import envelope as kit_envelope
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.ingestion_fakes import (
    FakeIngestStateRepository,
    FakeQuarantineRepository,
    FakeTrustedMapping,
    KitSubject,
    RecordingTelemetryMetrics,
)
from tests.support.provider_ingress_world import (
    RecordingWriter,
    build_provider_ingress,
    ingress_record,
    make_provider_world,
    provider_body,
)
from tests.support.provider_ingress_world import reading as provider_reading
from tests.support.suspension_world import open_gate

pytestmark = pytest.mark.asyncio

TABLE = "LimnopulseDomain"
KEYS = DynamoV2KeyBuilder()
NOW = RECEIVED + timedelta(seconds=30)
CREATED = datetime(2026, 1, 1, tzinfo=UTC)
FIRST_DEPLOYMENT = "dep_" + "1" * 32
POND = "pond-west"
REDEPLOY_AT = datetime(2026, 10, 30, 11, 59, tzinfo=UTC)


def throttled() -> ClientError:
    return ClientError(
        {"Error": {"Code": "ProvisionedThroughputExceededException", "Message": "slow down"}},
        "TransactWriteItems",
    )


def reading(**overrides: Any) -> Any:
    payload: dict[str, Any] = {
        "component_id": DEFAULT_COMPONENT,
        "metric_key": "water.temperature",
        "source_unit": "degC",
        "observed_at": REDEPLOY_AT,
    }
    payload.update(overrides)
    return source_observation(**payload)


def envelope(**overrides: Any) -> IngressEnvelope:
    return kit_envelope(**{"replay": True, **overrides})


def message_for(item: IngressEnvelope, *, attempt: int = 1) -> IngressRecord:
    return IngressRecord(body=item.to_json(), attempt=attempt, received_at=RECEIVED)


@dataclass
class TraceWorld:
    subject: KitSubject
    writer: RecordingWriter
    processor: IngestMessageProcessor
    client: IngestionDynamoClient | None = None
    deployments: DynamoDeploymentRepository | None = None

    @property
    def store(self) -> Any:
        return self.subject.store

    def decommission(self) -> None:
        key = (TENANT, INTEGRATION)
        current = self.store.device_integrations[key]
        self.store.device_integrations[key] = current.model_copy(
            update={"status": DeviceIntegrationStatus.DECOMMISSIONED}
        )

    def durable(self) -> tuple[object, ...]:
        store = self.store
        return (
            {key: dict(row) for key, row in store.component_states.items()},
            {key: dict(row) for key, row in store.device_states.items()},
            {key: dict(row) for key, row in store.connector_health.items()},
            dict(store.quarantine),
            dict(store.completions),
            list(self.writer.points),
        )


async def fake_world() -> TraceWorld:
    subject = KitSubject(
        mapping=lambda s: FakeTrustedMapping(s.store),
        quarantine=lambda s: FakeQuarantineRepository(s.store),
        state=lambda s: FakeIngestStateRepository(s.store),
    )
    subject.set_now(NOW)
    await subject.seed_account(integration_account())
    await subject.seed_device_integration(device_integration())
    await subject.seed_device(kit_device())
    repos = InMemoryM1Repositories(clock=lambda: NOW)
    await seed_legacy_device(repos, tenant_id=TENANT, device_id=DEVICE, pond_id=POND)
    writer = RecordingWriter()
    processor = IngestMessageProcessor(
        provider=build_provider_ingress(subject, repos),
        suspension=open_gate(),
        mapping=subject.mapping,
        pipeline=TelemetryPipeline(
            normalizer=TelemetryNormalizer(components=repos, deployments=repos, clock=lambda: NOW),
            write_service=ObservationWriteService(writer=writer),
        ),
        quarantine=subject.quarantine,
        state=IngestStateService(subject.state, clock=lambda: NOW),
        metrics=RecordingTelemetryMetrics(),
        clock=lambda: NOW,
        retry=RetryPolicy(random=lambda: 0.5),
    )
    return TraceWorld(subject, writer, processor)


async def dynamo_world() -> TraceWorld:
    subject = KitSubject(
        mapping=lambda s: FakeTrustedMapping(s.store),
        quarantine=lambda s: FakeQuarantineRepository(s.store),
    )
    subject.set_now(NOW)
    await subject.seed_account(integration_account())
    await subject.seed_device_integration(device_integration())
    await subject.seed_device(kit_device())
    repos = InMemoryM1Repositories(clock=lambda: NOW)
    await seed_legacy_device(repos, tenant_id=TENANT, device_id=DEVICE, pond_id=POND)
    client = IngestionDynamoClient()
    writes = DynamoV2RepositoryBase(TABLE, client)
    writes.put_item_sync(writes.put_request(device_integration_to_item(device_integration(), KEYS)))
    first = Deployment(
        tenant_id=TENANT,
        deployment_id=FIRST_DEPLOYMENT,
        component_id=DEFAULT_COMPONENT,
        site_id="site_" + "1" * 32,
        asset_id="ast_" + "1" * 32,
        started_at=CREATED,
        status=DeploymentStatus.ACTIVE,
        created_at=CREATED,
        updated_at=CREATED,
        version=1,
    )
    for form in ("mirror", "history", "current"):
        writes.put_item_sync(writes.put_request(deployment_to_item(first, form=form)))
    writes.put_item_sync(
        writes.put_request(
            deployment_marker_item(TENANT, DEFAULT_COMPONENT, seq=1, last_ended_at=None)
        )
    )
    deployments = DynamoDeploymentRepository(TABLE, client, clock=lambda: NOW)
    writer = RecordingWriter()
    processor = IngestMessageProcessor(
        provider=build_provider_ingress(subject, repos),
        suspension=open_gate(),
        mapping=subject.mapping,
        pipeline=TelemetryPipeline(
            normalizer=TelemetryNormalizer(
                components=repos, deployments=deployments, clock=lambda: NOW
            ),
            write_service=ObservationWriteService(writer=writer),
        ),
        quarantine=subject.quarantine,
        state=IngestStateService(DynamoIngestStateRepository(TABLE, client), clock=lambda: NOW),
        metrics=RecordingTelemetryMetrics(),
        clock=lambda: NOW,
        retry=RetryPolicy(random=lambda: 0.5),
    )
    return TraceWorld(subject, writer, processor, client, deployments)


async def test_at_most_once_effect_trace_a_retroactive_end_is_rejected_by_the_horizon() -> None:
    world = await dynamo_world()
    assert world.client is not None and world.deployments is not None
    item = envelope(observations=[reading()])
    world.client.fail_next("transact_write_items", throttled())

    crashed = await world.processor.process(message_for(item))
    with pytest.raises(ConflictError):
        await world.deployments.end_deployment(
            TENANT, FIRST_DEPLOYMENT, expected_version=1, ended_at=REDEPLOY_AT
        )
    with pytest.raises(ConflictError):
        await world.deployments.end_deployment(
            TENANT, FIRST_DEPLOYMENT, expected_version=1, ended_at=REDEPLOY_AT - timedelta(hours=1)
        )
    redelivered = await world.processor.process(message_for(item, attempt=2))

    assert crashed.category == IngressFailureCategory.STORE_UNAVAILABLE
    assert redelivered.category == IngressFailureCategory.PROCESSED
    deployments_by_event: dict[str, set[str]] = {}
    for point in world.writer.points:
        deployments_by_event.setdefault(point.event_id, set()).add(point.resolved.deployment_id)
    assert deployments_by_event and all(len(ids) == 1 for ids in deployments_by_event.values())
    assert set().union(*deployments_by_event.values()) == {FIRST_DEPLOYMENT}


async def test_at_most_once_effect_trace_an_end_after_the_horizon_still_commits() -> None:
    world = await dynamo_world()
    assert world.deployments is not None
    await world.processor.process(message_for(envelope(observations=[reading()])))

    ended = await world.deployments.end_deployment(
        TENANT,
        FIRST_DEPLOYMENT,
        expected_version=1,
        ended_at=REDEPLOY_AT + timedelta(microseconds=1),
    )

    assert ended.status is DeploymentStatus.ENDED


async def test_at_most_once_effect_trace_the_horizon_is_raised_before_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = await dynamo_world()
    assert world.client is not None and world.deployments is not None
    deployments = world.deployments

    async def end_during_resolution(*args: Any, **kwargs: Any) -> Any:
        with pytest.raises(ConflictError):
            await deployments.end_deployment(
                TENANT, FIRST_DEPLOYMENT, expected_version=1, ended_at=REDEPLOY_AT
            )
        return await original(*args, **kwargs)

    original = deployments.get_deployment_at
    monkeypatch.setattr(deployments, "get_deployment_at", end_during_resolution)

    decision = await world.processor.process(message_for(envelope(observations=[reading()])))

    assert decision.category == IngressFailureCategory.PROCESSED
    assert {point.resolved.deployment_id for point in world.writer.points} == {FIRST_DEPLOYMENT}


async def test_replay_noop_trace_a_completed_message_redelivered_after_decommission() -> None:
    world = await fake_world()
    item = envelope(observations=[reading(sequence=1)])

    completed = await world.processor.process(message_for(item))
    world.decommission()
    before = world.durable()
    redelivered = await world.processor.process(message_for(item, attempt=2))

    assert completed.category == IngressFailureCategory.PROCESSED
    assert redelivered.action is IngressRecordAction.DONE
    assert redelivered.category == IngressFailureCategory.DUPLICATE
    assert world.durable() == before


async def test_replay_noop_trace_a_completed_fence_redelivered_writes_nothing() -> None:
    world = await fake_world()
    world.decommission()
    item = envelope(observations=[reading()])

    fenced = await world.processor.process(message_for(item))
    before = world.durable()
    redelivered = await world.processor.process(message_for(item, attempt=2))

    assert fenced.category == IngressFailureCategory.FENCED
    assert redelivered.category == IngressFailureCategory.DUPLICATE
    assert world.durable() == before


async def test_r3_trace_a_point_written_before_the_decommission_commit_is_never_accepted() -> None:
    world = await make_provider_world()
    document = {"observations": [provider_reading(sequence=1)]}

    def decommission() -> None:
        world.set_integration(status=DeviceIntegrationStatus.DECOMMISSIONED)

    world.writer.before_write = decommission

    decision = await world.processor.process(ingress_record(provider_body(document)))

    assert decision.action is IngressRecordAction.DONE
    assert decision.category == IngressFailureCategory.FENCED
    assert len(world.writer.points) == 1
    connector = world.store.connector_health[ACCOUNT]
    assert connector.get("last_accepted_at") is None
    assert connector["last_fence_reason"] == "integration_decommissioned"
    assert all(row.get("last_ingested_at") is None for row in world.store.component_states.values())
    assert world.store.device_states == {}
    assert {row.reason for row in world.store.quarantine.values()} == {
        "fenced_integration_decommissioned"
    }


async def test_r3_trace_an_integration_leaving_active_mid_flight_is_retried_not_accepted() -> None:
    world = await fake_world()
    item = envelope(observations=[reading()])

    def to_error() -> None:
        key = (TENANT, INTEGRATION)
        world.store.device_integrations[key] = world.store.device_integrations[key].model_copy(
            update={"status": DeviceIntegrationStatus.ERROR}
        )

    world.writer.before_write = to_error

    decision = await world.processor.process(message_for(item))

    assert decision.action is IngressRecordAction.RETRY
    assert decision.category == IngressFailureCategory.DEFERRED
    assert world.store.completions == {}
    assert world.store.connector_health == {}


async def test_r3_trace_on_dynamodb_the_acceptance_conditions_on_the_integration_row() -> None:
    world = await dynamo_world()
    assert world.client is not None
    writes = DynamoV2RepositoryBase(TABLE, world.client)

    def decommission_both() -> None:
        world.decommission()
        writes.put_item_sync(
            writes.put_request(
                device_integration_to_item(
                    device_integration(status=DeviceIntegrationStatus.DECOMMISSIONED), KEYS
                )
            )
        )

    world.writer.before_write = decommission_both

    decision = await world.processor.process(message_for(envelope(observations=[reading()])))

    assert decision.category == IngressFailureCategory.FENCED
    connector = world.client.items.get(
        (KEYS.connector_health(ACCOUNT)["PK"], KEYS.connector_health(ACCOUNT)["SK"])
    )
    assert connector is None
