import asyncio
import logging
import signal
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from influxdb_client import InfluxDBClient

from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from limnopulse_core.adapters.telemetry_metrics_log import METRICS_LOGGER
from limnopulse_core.domain.ingestion import DeadLetter
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditActor, ProviderAuditActorKind
from limnopulse_core.domain.provisioning import DecommissionCommand
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT
from limnopulse_core.services.device_provisioning import DeviceProvisioningService
from limnopulse_workers.settings import WorkerSettings
from limnopulse_workers.telemetry_composition import build_ingest_queue
from tests.support.influx_harness import influx_settings
from tests.support.ingestion_contract_kits import (
    COMPONENT,
    DEVICE,
    INTEGRATION,
    OTHER_COMPONENT,
    OTHER_DEVICE,
    OTHER_INTEGRATION,
    TENANT,
)
from tests.support.ingestion_harness import (
    IngestionTables,
    dynamodb_client,
    s3_client,
)
from tests.support.ingestion_probes import (
    MetricLines,
    iso,
    points,
    quarantine_rows,
    recent,
    state_rows,
)
from tests.support.ingestion_world import (
    DEPLOYMENT,
    KeyedState,
    dead_letters,
    ingress_of,
    run_keyed,
    seed_integration,
    seed_provider_world,
)
from tests.support.provider_ingress_world import (
    ENVIRONMENT,
    FINGERPRINT,
    OTHER_FINGERPRINT,
    provider_body,
)
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject

pytestmark = pytest.mark.asyncio

GUARD_SECONDS = 90
TEMPERATURE = 27.5
OTHER_TEMPERATURE = 19.25
RECEIVE_DELAY = timedelta(seconds=2)
DECOMMISSIONED_BY = ProviderAuditActor(kind=ProviderAuditActorKind.USER, id="user-1")
SITE = DEPLOYMENT.site_id
ASSET = DEPLOYMENT.asset_id
NO_STATE = {"component": None, "device": None, "connector": None}

WaitHandled = Callable[..., Awaitable[None]]


@pytest.fixture(autouse=True)
def _hard_deadline() -> Iterator[None]:
    def expire(signum: int, frame: Any) -> None:
        raise TimeoutError("test exceeded its hard deadline")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, 4 * GUARD_SECONDS)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@pytest.fixture
def provider_metrics() -> Iterator[MetricLines]:
    logger = logging.getLogger(METRICS_LOGGER)
    handler = MetricLines()
    previous = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous)


class HookedWriteApi:
    def __init__(self, inner: Any, before_write: list[Callable[[], None]]) -> None:
        self.inner = inner
        self.before_write = before_write

    def write(self, *args: Any, **kwargs: Any) -> Any:
        while self.before_write:
            self.before_write.pop(0)()
        return self.inner.write(*args, **kwargs)


class HookedInfluxClient:
    def __init__(self, client: InfluxDBClient, before_write: list[Callable[[], None]]) -> None:
        self.client = client
        self.before_write = before_write

    def write_api(self, **options: Any) -> HookedWriteApi:
        return HookedWriteApi(self.client.write_api(**options), self.before_write)


@dataclass
class InfluxClients:
    before_write: list[Callable[[], None]] = field(default_factory=list)
    opened: list[InfluxDBClient] = field(default_factory=list)

    def open(self, **kwargs: Any) -> HookedInfluxClient:
        client = InfluxDBClient(**kwargs)
        self.opened.append(client)
        return HookedInfluxClient(client, self.before_write)

    def close(self) -> None:
        for client in self.opened:
            client.close()


def message(
    *,
    observed_at: datetime,
    value: float = TEMPERATURE,
    component_id: str = COMPONENT,
    device_integration_id: str = INTEGRATION,
    principal_id: str = FINGERPRINT,
    sequence: int = 1,
) -> str:
    document = {
        "observations": [
            {
                "component_id": component_id,
                "metric_key": "water.temperature",
                "value": value,
                "source_unit": "degC",
                "observed_at": iso(observed_at),
                "sequence": sequence,
            }
        ]
    }
    return provider_body(
        document,
        device_integration_id=device_integration_id,
        principal_id=principal_id,
        received_at_ms=int((observed_at + RECEIVE_DELAY).timestamp() * 1000),
    )


@dataclass
class ProviderLocal:
    tables: IngestionTables
    archive_bucket: str
    bucket: str
    metrics: MetricLines
    subject: DynamoIngestionSubject
    influx: InfluxClients
    state: KeyedState = field(default_factory=KeyedState)

    def seed(self) -> None:
        seed_provider_world(self.subject)

    def seed_integration(self, integration: DeviceIntegration) -> None:
        seed_integration(self.subject, integration)

    def settings(self, **overrides: Any) -> WorkerSettings:
        influx = influx_settings()
        values: dict[str, Any] = dict(
            _env_file=None,
            app_env="test",
            environment_name=ENVIRONMENT,
            aws_region="us-east-1",
            dynamodb_endpoint_url=dynamodb_client().meta.endpoint_url,
            dynamodb_domain_table=self.tables.domain,
            s3_endpoint_url=s3_client().meta.endpoint_url,
            telemetry_archive_bucket=self.archive_bucket,
            influxdb_url=influx.url,
            influxdb_token=influx.token,
            influxdb_org=influx.org,
            influxdb_bucket_raw=self.bucket,
            telemetry_ingest_retry_base_seconds=1,
            telemetry_ingest_retry_cap_seconds=2,
            telemetry_ingest_retry_attempts=4,
            telemetry_ingest_processing_deadline_seconds=20,
        )
        values.update(overrides)
        return WorkerSettings(**values)

    def send(self, body: str) -> None:
        self.state.send(body)

    def dead_letters(self) -> list[DeadLetter]:
        return dead_letters(s3_client(), self.archive_bucket)

    def handled(self, **labels: str) -> int:
        return self.metrics.total("ingress_messages_total", **labels)

    def denied(self, reason: str) -> int:
        return self.metrics.total("ingest_admission_denied_total", reason=reason)

    @asynccontextmanager
    async def worker(self, **overrides: Any) -> AsyncIterator[WaitHandled]:
        queue = build_ingest_queue(
            self.settings(**overrides), influx_client_factory=self.influx.open
        )
        stop = asyncio.Event()
        task = asyncio.create_task(run_keyed(queue, self.state, stop))

        async def wait_handled(count: int, **labels: str) -> None:
            clock = asyncio.get_running_loop()
            deadline = clock.time() + GUARD_SECONDS
            while self.handled(**labels) < count:
                assert not task.done(), "the worker loop exited"
                assert clock.time() < deadline, f"timed out waiting for {count} {labels}"
                await asyncio.sleep(0.05)

        try:
            yield wait_handled
        finally:
            stop.set()
            await asyncio.wait_for(task, GUARD_SECONDS)

    async def decommission(self) -> None:
        service = DeviceProvisioningService(
            DynamoDeviceProvisioningRepository(
                self.tables.domain, dynamodb_client(), audit_table_name=self.tables.audit
            )
        )
        current = await service.store.get_device_integration(TENANT, INTEGRATION)
        assert current is not None and current.status is DeviceIntegrationStatus.ACTIVE
        await service.commit_decommission(
            DecommissionCommand(
                command_id="cmd_" + "9" * 32,
                tenant_id=TENANT,
                device_integration_id=INTEGRATION,
                requested_by=DECOMMISSIONED_BY,
                requested_at=datetime.now(UTC),
            ),
            expected_version=current.version,
        )
        stored = await service.store.get_device_integration(TENANT, INTEGRATION)
        assert stored is not None and stored.status is DeviceIntegrationStatus.DECOMMISSIONED

    def completion(self, body: str) -> dict[str, Any] | None:
        return self.subject.item(
            self.subject.integrations.keys.ingress_completion(ingress_of(body))
        )

    def observations(self) -> dict[tuple[Any, ...], dict[str, Any]]:
        return {
            key: fields
            for key, fields in points(self.bucket).items()
            if key[0] == OBSERVATION_MEASUREMENT
        }

    async def durable(self, *bodies: str) -> dict[str, Any]:
        rows = await quarantine_rows(self.tables)
        return {
            "observations": self.observations(),
            "state": await state_rows(self.tables),
            "other_state": await state_rows(
                self.tables, component_id=OTHER_COMPONENT, device_id=OTHER_DEVICE
            ),
            "quarantine": sorted((row.entry_key, row.kind.value, row.reason) for row in rows),
            "completions": [self.completion(body) for body in bodies],
        }

    async def drained(self) -> bool:
        return self.state.idle and self.dead_letters() == []


@pytest.fixture
def local(
    ingestion_tables: IngestionTables,
    ingestion_bucket: str,
    influx_bucket: str,
    provider_metrics: MetricLines,
) -> Iterator[ProviderLocal]:
    influx = InfluxClients()
    world = ProviderLocal(
        tables=ingestion_tables,
        archive_bucket=ingestion_bucket,
        bucket=influx_bucket,
        metrics=provider_metrics,
        subject=DynamoIngestionSubject(
            dynamodb_client(),
            domain_table=ingestion_tables.domain,
            audit_table=ingestion_tables.audit,
        ),
        influx=influx,
    )
    world.seed()
    try:
        yield world
    finally:
        influx.close()


async def test_a_provider_ingress_message_produces_an_observation_in_observation_numeric(
    local: ProviderLocal,
) -> None:
    observed_at = recent()
    body = message(observed_at=observed_at)
    local.send(body)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")

    assert await local.drained()
    ((measurement, tags, at), fields), *rest = local.observations().items()
    assert rest == []
    assert (measurement, at) == (OBSERVATION_MEASUREMENT, observed_at)
    assert {
        "tenant_id": TENANT,
        "device_id": DEVICE,
        "component_id": COMPONENT,
        "deployment_id": DEPLOYMENT.deployment_id,
        "site_id": SITE,
        "asset_id": ASSET,
        "metric_key": "water.temperature",
    }.items() <= dict(tags).items()
    assert fields["value"] == TEMPERATURE
    assert fields["source_type"] == SourceType.MQTT.value
    state = await state_rows(local.tables)
    assert state["connector"]["last_accepted_at"] == observed_at + RECEIVE_DELAY
    assert state["device"]["last_received_at"] == observed_at + RECEIVE_DELAY
    assert state["component"]["last_observed_at"] == observed_at
    assert await quarantine_rows(local.tables) == []
    completion = local.completion(body)
    assert completion is not None and completion["outcome"] == "processed"
    assert local.metrics.total("ingress_observations_total", result="accepted") == 1


async def test_a_duplicate_provider_ingress_message_is_a_noop(local: ProviderLocal) -> None:
    body = message(observed_at=recent())
    local.send(body)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")
        before = await local.durable(body)
        local.send(body)
        await wait_handled(1, category="duplicate")

    assert await local.drained()
    assert await local.durable(body) == before
    assert len(before["observations"]) == 1
    assert before["completions"][0] is not None
    assert local.handled() == 2
    assert local.metrics.total("ingress_observations_total") == 1


async def test_a_message_consumed_after_decommission_is_denied_as_integration_inactive(
    local: ProviderLocal,
) -> None:
    observed_at = recent()
    queued_before = message(observed_at=observed_at, sequence=1)
    local.send(queued_before)
    await local.decommission()
    queued_after = message(observed_at=observed_at + timedelta(seconds=1), sequence=2)
    local.send(queued_after)

    async with local.worker() as wait_handled:
        await wait_handled(2, category="rejected")

    assert await local.drained()
    assert local.denied("integration_inactive") == 2
    assert local.handled() == 2
    durable = await local.durable(queued_before, queued_after)
    assert durable["observations"] == {}
    assert durable["state"] == NO_STATE
    assert durable["quarantine"] == []
    assert durable["completions"] == [None, None]


async def test_a_decommission_committed_during_the_write_fences_the_message(
    local: ProviderLocal,
) -> None:
    body = message(observed_at=recent())
    local.influx.before_write.append(lambda: asyncio.run(local.decommission()))
    local.send(body)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="fenced")
        fenced = await local.durable(body)
        local.send(body)
        await wait_handled(1, category="duplicate")

    assert await local.drained()
    assert local.influx.before_write == []
    assert local.handled(category="processed") == 0
    assert len(fenced["observations"]) == 1
    connector = fenced["state"]["connector"]
    assert connector["last_accepted_at"] is None
    assert connector["last_fence_reason"] == "integration_decommissioned"
    assert fenced["state"]["device"] is None
    component_state = fenced["state"]["component"]
    assert component_state is None or component_state["last_received_at"] is None
    assert sorted(kind for _key, kind, _reason in fenced["quarantine"]) == [
        "fenced_message",
        "fenced_observation",
    ]
    assert {reason for _key, _kind, reason in fenced["quarantine"]} == {
        "fenced_integration_decommissioned"
    }
    (completion,) = fenced["completions"]
    assert completion is not None and completion["outcome"] == "fenced"
    assert await local.durable(body) == fenced


async def test_a_principal_bound_to_another_device_integration_is_rejected(
    local: ProviderLocal,
) -> None:
    observed_at = recent()
    own = message(
        observed_at=observed_at,
        value=OTHER_TEMPERATURE,
        component_id=OTHER_COMPONENT,
        device_integration_id=OTHER_INTEGRATION,
        principal_id=OTHER_FINGERPRINT,
    )
    spoofed = message(observed_at=observed_at, principal_id=OTHER_FINGERPRINT, sequence=2)
    borrowed = message(
        observed_at=observed_at + timedelta(seconds=1),
        value=OTHER_TEMPERATURE + 1,
        component_id=OTHER_COMPONENT,
        device_integration_id=OTHER_INTEGRATION,
        principal_id=FINGERPRINT,
        sequence=3,
    )
    local.send(own)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")
        admitted = await local.durable(own, spoofed, borrowed)
        local.send(spoofed)
        local.send(borrowed)
        await wait_handled(2, category="rejected")

    assert await local.drained()
    assert local.denied("credential_mismatch") == 2
    assert local.handled() == 3
    ((_measurement, tags, _at), fields), *rest = admitted["observations"].items()
    assert rest == []
    assert (dict(tags)["device_id"], fields["value"]) == (OTHER_DEVICE, OTHER_TEMPERATURE)
    assert (admitted["state"]["component"], admitted["state"]["device"]) == (None, None)
    assert admitted["other_state"]["device"]["last_received_at"] == observed_at + RECEIVE_DELAY
    own_completion, *foreign = admitted["completions"]
    assert own_completion is not None and foreign == [None, None]
    assert await local.durable(own, spoofed, borrowed) == admitted
