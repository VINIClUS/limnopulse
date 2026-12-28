import ast
import asyncio
import inspect
import json
import socket
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from typing import Any

import boto3
import pytest
from botocore.exceptions import ReadTimeoutError
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_billing import entitlement_snapshot_to_item
from limnopulse_core.adapters.dynamodb_entitlements import DynamoEntitlementReader
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.domain.billing import (
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
)
from limnopulse_core.domain.ingestion import (
    IngressFailureCategory,
    IngressRecordAction,
)
from limnopulse_core.repositories.billing import BillingFactsReader
from limnopulse_workers.services import suspension_gate
from limnopulse_workers.services.ingest_processor import IngestMessageProcessor
from limnopulse_workers.services.keyed_retry import KeyedRetryQueue, PendingRecord
from limnopulse_workers.services.suspension_gate import Admission, SuspensionGate
from limnopulse_workers.settings import WorkerSettings
from limnopulse_workers.telemetry_composition import build_ingest_queue
from scripts.dev.sensor_sim import DeviceIdentity, SimulationConfig, deliveries
from tests.support.ingestion_contract_kits import (
    INTEGRATION,
    RECEIVED,
    TENANT,
    envelope,
    store_errors,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.ingestion_fakes import FakeTelemetryArchive, Faults
from tests.support.provider_ingress_world import (
    ENVIRONMENT,
    FINGERPRINT,
    MQTT_IDENTITY_HASH,
    NOW,
    ProviderWorld,
    ingress_record,
    make_provider_world,
    provider_body,
    reading,
)
from tests.support.sensor_sim_strategies import health_windows
from tests.support.suspension_world import STOPPED, FakeEntitlements, standing

AUDIT, ENFORCE = EnforcementMode.AUDIT, EnforcementMode.ENFORCE
SERVED = [status for status in BillingStatus if status not in STOPPED]
SECOND = timedelta(seconds=1)
DROPPED = "ingress_suspension_dropped_total"
WOULD_DROP = "ingress_suspension_would_drop_total"
SIMULATED = DeviceIdentity(
    device_integration_id=INTEGRATION, environment=ENVIRONMENT, principal_id=FINGERPRINT
)
UNREADABLE = [*store_errors(), TimeoutError(), ValueError("malformed row"), RuntimeError("other")]


async def world_of(
    mode: EnforcementMode,
    snapshot: EntitlementSnapshot | None = None,
    error: Exception | None = None,
) -> ProviderWorld:
    world = await make_provider_world(enforcement=mode)
    world.entitlements.snapshot = snapshot
    world.entitlements.error = error
    return world


def body(sequence: int = 1) -> str:
    return provider_body({"observations": [reading(sequence=sequence)]})


def counters(world: ProviderWorld) -> tuple[float, float]:
    return world.count(DROPPED), world.count(WOULD_DROP)


def assert_no_trace(world: ProviderWorld) -> None:
    store = world.store
    assert world.writer.points == []
    assert world.quarantine_rows == []
    assert store.completions == {}
    assert store.component_states == {}
    assert store.device_states == {}
    assert store.connector_health == {}
    assert store.resolution_horizons == {}


async def gate_admission(
    mode: EnforcementMode, entitlements: FakeEntitlements, received_at: datetime | None = NOW
) -> Admission:
    gate = SuspensionGate(entitlements, mode, read_seconds=0.05)
    return await gate.admission(TENANT, received_at=received_at, at=NOW)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entitlements", "audit", "enforce"),
    [
        (FakeEntitlements(), Admission.ADMIT, Admission.ADMIT),
        (FakeEntitlements(error=RuntimeError()), Admission.ADMIT, Admission.RETRY),
        (FakeEntitlements(hangs=True), Admission.ADMIT, Admission.RETRY),
        *(
            (FakeEntitlements(standing(status, RECEIVED)), Admission.ADMIT, Admission.ADMIT)
            for status in SERVED
        ),
        *(
            (FakeEntitlements(standing(status, RECEIVED)), Admission.WOULD_DROP, Admission.DROP)
            for status in STOPPED
        ),
    ],
    ids=["missing", "unreadable", "hanging", *SERVED, *STOPPED],
)
async def test_each_verdict_has_one_admission_in_each_mode(
    entitlements: FakeEntitlements, audit: Admission, enforce: Admission
) -> None:
    assert await gate_admission(AUDIT, entitlements) is audit
    assert await gate_admission(ENFORCE, entitlements) is enforce
    assert entitlements.reads == [(TENANT, True)] * 2


@pytest.mark.asyncio
async def test_a_stop_recorded_after_a_served_read_drops_the_next_reading() -> None:
    entitlements = FakeEntitlements(standing(BillingStatus.ACTIVE, RECEIVED))
    gate = SuspensionGate(entitlements, ENFORCE)

    served = await gate.admission(TENANT, received_at=NOW, at=NOW)
    entitlements.snapshot = standing(BillingStatus.SUSPENDED, RECEIVED)
    stopped = await gate.admission(TENANT, received_at=NOW, at=NOW)

    assert (served, stopped) == (Admission.ADMIT, Admission.DROP)


@pytest.mark.asyncio
async def test_an_unknown_receipt_instant_admits_a_stopped_tenant() -> None:
    entitlements = FakeEntitlements(standing(BillingStatus.SUSPENDED, RECEIVED))

    assert await gate_admission(ENFORCE, entitlements, received_at=None) is Admission.ADMIT


@pytest.mark.asyncio
async def test_a_cancelled_read_is_not_taken_for_unreadable_facts() -> None:
    gate = SuspensionGate(FakeEntitlements(hangs=True), ENFORCE)
    task = asyncio.create_task(gate.admission(TENANT, received_at=NOW, at=NOW))
    await asyncio.sleep(0)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
@pytest.mark.parametrize("status", STOPPED)
async def test_a_dropped_reading_leaves_no_trace_and_the_record_is_done(
    status: BillingStatus,
) -> None:
    world = await world_of(ENFORCE, standing(status, RECEIVED))

    decision = await world.processor.process(ingress_record(body()))

    assert decision.action is IngressRecordAction.DONE
    assert decision.category is IngressFailureCategory.REJECTED
    assert_no_trace(world)
    assert counters(world) == (1, 0)
    assert world.entitlements.reads == [(TENANT, True)]


@pytest.mark.asyncio
async def test_a_reading_received_before_the_stop_is_admitted_when_it_is_processed_late() -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, RECEIVED + SECOND))
    world.clock[0] = NOW + timedelta(days=2)

    decision = await world.processor.process(ingress_record(body()))

    assert decision.category is IngressFailureCategory.PROCESSED
    assert len(world.writer.points) == 1
    assert counters(world) == (0, 0)


@pytest.mark.asyncio
async def test_the_instant_of_the_record_decides_and_not_the_clock_of_the_job() -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, RECEIVED + SECOND))
    replayed = ingress_record(body()).model_copy(update={"received_at": NOW + timedelta(days=9)})

    decision = await world.processor.process(replayed)

    assert decision.category is IngressFailureCategory.PROCESSED


@pytest.mark.asyncio
async def test_a_reading_dropped_under_enforcement_is_accepted_by_a_replay_after_the_return() -> (
    None
):
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, RECEIVED))
    record = ingress_record(body())

    dropped = await world.processor.process(record)
    world.entitlements.snapshot = standing(BillingStatus.ACTIVE, RECEIVED)
    accepted = await world.processor.process(record)
    repeated = await world.processor.process(record)

    assert [dropped.category, accepted.category, repeated.category] == [
        IngressFailureCategory.REJECTED,
        IngressFailureCategory.PROCESSED,
        IngressFailureCategory.DUPLICATE,
    ]
    assert len(world.writer.points) == 1
    assert counters(world) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("error", UNREADABLE, ids=lambda error: type(error).__name__)
async def test_a_failed_read_retries_under_enforcement_and_admits_in_audit(
    error: Exception,
) -> None:
    enforced = await world_of(ENFORCE, error=error)
    audited = await world_of(AUDIT, error=error)

    retried = await enforced.processor.process(ingress_record(body()))
    admitted = await audited.processor.process(ingress_record(body()))

    assert retried.action is IngressRecordAction.RETRY
    assert retried.category is IngressFailureCategory.STORE_UNAVAILABLE
    assert_no_trace(enforced)
    assert admitted.category is IngressFailureCategory.PROCESSED
    assert counters(enforced) == counters(audited) == (0, 0)


@pytest.mark.asyncio
async def test_a_read_that_never_recovers_ends_in_the_dead_letters_and_not_in_a_drop() -> None:
    world = await world_of(ENFORCE, error=RuntimeError())
    archive = FakeTelemetryArchive(Faults())
    queue = KeyedRetryQueue(
        processor=world.processor,
        dead_letters=archive,
        metrics=world.metrics,
        clock=lambda: world.clock[0],
        deadline_seconds=5,
    )
    pending: Sequence[PendingRecord] = (await queue.on_record((), body())).pending
    while pending:
        world.clock[0] = pending[0].due_at
        pending = (await queue.on_timer(pending)).pending

    (letter,) = [item async for item in archive.dead_letters()]
    assert letter.body == body()
    assert letter.category is IngressFailureCategory.STORE_UNAVAILABLE
    assert letter.attempt == world.processor.retry.max_attempts
    assert_no_trace(world)
    assert counters(world) == (0, 0)


@pytest.mark.asyncio
async def test_audit_admits_the_readings_of_a_stopped_tenant_and_counts_each_once() -> None:
    world = await world_of(AUDIT, standing(BillingStatus.CANCELED, RECEIVED))
    record = ingress_record(body())
    world.subject.fail_next("accept_ingress", store_errors()[0])

    failed = await world.processor.process(record)
    accepted = await world.processor.process(record)
    repeated = await world.processor.process(record)

    assert failed.action is IngressRecordAction.RETRY
    assert accepted.category is IngressFailureCategory.PROCESSED
    assert repeated.category is IngressFailureCategory.DUPLICATE
    assert counters(world) == (0, 1)


@pytest.mark.asyncio
async def test_an_accepted_reading_stays_a_duplicate_during_a_stop() -> None:
    world = await world_of(ENFORCE)
    record = ingress_record(body())
    accepted = await world.processor.process(record)
    world.entitlements.snapshot = standing(BillingStatus.SUSPENDED, RECEIVED)
    repeated = await world.processor.process(record)

    assert accepted.category is IngressFailureCategory.PROCESSED
    assert repeated.category is IngressFailureCategory.DUPLICATE
    assert counters(world) == (0, 0)


@pytest.mark.asyncio
async def test_a_replay_that_the_fence_refuses_never_reaches_the_gate() -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, RECEIVED))
    replay = envelope(replay=True, provider_key="mqtt_direct", external_identity_hash="0" * 64)

    decision = await world.processor.process(ingress_record(replay.to_json()))

    assert decision.category is not IngressFailureCategory.REJECTED
    assert world.entitlements.reads == []
    assert counters(world) == (0, 0)


@pytest.mark.asyncio
async def test_a_plan_that_no_longer_exists_rejects_no_reading() -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.ACTIVE, RECEIVED, plan="farm@99"))

    decision = await world.processor.process(ingress_record(body()))

    assert decision.category is IngressFailureCategory.PROCESSED


@pytest.mark.asyncio
async def test_an_invalid_payload_of_a_stopped_tenant_keeps_its_path() -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, RECEIVED))

    decision = await world.processor.process(ingress_record(provider_body(b"not json")))

    assert decision.category is IngressFailureCategory.FENCED
    assert len(world.quarantine_rows) == 1
    assert world.entitlements.reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stopped_at", "category"),
    [
        (RECEIVED, IngressFailureCategory.REJECTED),
        (RECEIVED + SECOND, IngressFailureCategory.PROCESSED),
    ],
    ids=["received-at-the-stop", "received-before-the-stop"],
)
async def test_a_quarantine_replay_follows_the_same_rule(
    stopped_at: datetime, category: IngressFailureCategory
) -> None:
    world = await world_of(ENFORCE, standing(BillingStatus.SUSPENDED, stopped_at))
    replay = envelope(
        replay=True, provider_key="mqtt_direct", external_identity_hash=MQTT_IDENTITY_HASH
    )

    decision = await world.processor.process(ingress_record(replay.to_json()))

    assert decision.category is category


def simulated(config: SimulationConfig) -> list[tuple[str, datetime]]:
    return [
        (
            json.dumps(item["message"]),
            datetime.fromtimestamp(item["message"]["received_at_ms"] / 1000, tz=NOW.tzinfo),
        )
        for item in deliveries(config, SIMULATED)
    ]


def effects(world: ProviderWorld) -> list[tuple[str, object]]:
    return sorted((point.event_id, point.observation.value) for point in world.writer.points)


async def categories(world: ProviderWorld, bodies: Sequence[str]) -> list[IngressFailureCategory]:
    return [(await world.processor.process(ingress_record(item))).category for item in bodies]


@settings(max_examples=30, deadline=None)
@given(
    config=health_windows(RECEIVED),
    mode=st.sampled_from(EnforcementMode),
    entitlements=st.none()
    | st.sampled_from(UNREADABLE)
    | st.sampled_from([standing(status, RECEIVED - timedelta(days=1)) for status in SERVED]),
)
def test_no_reading_is_dropped_unless_the_facts_record_a_stop(
    config: SimulationConfig,
    mode: EnforcementMode,
    entitlements: EntitlementSnapshot | Exception | None,
) -> None:
    async def run() -> None:
        items = simulated(config)
        assume(items)
        broken = isinstance(entitlements, Exception)
        world = await world_of(
            mode,
            snapshot=None if isinstance(entitlements, Exception) else entitlements,
            error=entitlements if isinstance(entitlements, Exception) else None,
        )
        found = await categories(world, [item for item, _ in items])

        assert world.entitlements.reads
        assert counters(world) == (0, 0)
        assert IngressFailureCategory.REJECTED not in found
        if broken and mode is ENFORCE:
            assert set(found) == {IngressFailureCategory.STORE_UNAVAILABLE}
        else:
            assert set(found) <= {
                IngressFailureCategory.PROCESSED,
                IngressFailureCategory.DUPLICATE,
            }

    asyncio.run(run())


@settings(max_examples=30, deadline=None)
@given(data=st.data(), config=health_windows(RECEIVED), status=st.sampled_from(STOPPED))
def test_a_stop_drops_exactly_what_it_received_and_a_replay_after_the_return_restores_it(
    data: st.DataObject, config: SimulationConfig, status: BillingStatus
) -> None:
    async def run() -> None:
        items = simulated(config)
        assume(items)
        bodies = [item for item, _ in items]
        stopped_at = data.draw(st.sampled_from([received for _, received in items]))
        enforced = await world_of(ENFORCE, standing(status, stopped_at))
        audited = await world_of(AUDIT, standing(status, stopped_at))

        found = await categories(enforced, bodies)
        lossless = await categories(audited, bodies)

        for (_, received), category in zip(items, found, strict=True):
            if category is not IngressFailureCategory.DUPLICATE:
                assert (category is IngressFailureCategory.REJECTED) == (received >= stopped_at)
        assert counters(enforced)[0] == found.count(IngressFailureCategory.REJECTED)
        assert IngressFailureCategory.REJECTED not in lossless

        enforced.entitlements.snapshot = standing(BillingStatus.ACTIVE, stopped_at)
        assert IngressFailureCategory.REJECTED not in await categories(enforced, bodies)
        assert set(await categories(enforced, bodies)) == {IngressFailureCategory.DUPLICATE}
        assert set(enforced.store.completions) == set(audited.store.completions)
        assert effects(enforced) == effects(audited)

    asyncio.run(run())


@pytest.mark.asyncio
async def test_the_reader_returns_the_stored_facts_from_a_consistent_read() -> None:
    client = IngestionDynamoClient()
    reader = DynamoEntitlementReader("LimnopulseDomain", client)
    writes = DynamoV2RepositoryBase("LimnopulseDomain", client)
    stored = standing(BillingStatus.SUSPENDED, RECEIVED)
    asked: list[bool] = []
    read = client.get_item

    def recorded(**request: object) -> object:
        asked.append(bool(request["ConsistentRead"]))
        return read(**request)

    client.get_item = recorded  # type: ignore[method-assign]

    assert await reader.get_billing_facts(TENANT, consistent=True) is None
    writes.put_item_sync(writes.put_request(entitlement_snapshot_to_item(stored)))
    assert await reader.get_billing_facts(TENANT, consistent=True) == stored.facts
    assert isinstance(reader, BillingFactsReader)
    assert asked == [True, True]


@pytest.mark.parametrize("mode", EnforcementMode)
def test_the_composition_hands_the_enforcement_setting_to_the_gate(mode: EnforcementMode) -> None:
    class Client:
        def __init__(self, *args: object, **kwargs: object) -> None: ...

        def write_api(self, **options: object) -> object:
            return object()

    queue = build_ingest_queue(
        WorkerSettings(
            _env_file=None,
            app_env="test",
            telemetry_archive_bucket="lp-archive",
            billing_enforcement=mode,
        ),
        client_factory=Client,
        influx_client_factory=Client,
    )

    assert isinstance(queue.processor, IngestMessageProcessor)
    gate = queue.processor.suspension
    assert gate.mode is mode
    assert 0 < gate.read_seconds <= 2.0
    assert isinstance(gate.entitlements, DynamoEntitlementReader)


def test_a_processor_cannot_be_built_without_the_suspension_gate() -> None:
    parameter = inspect.signature(IngestMessageProcessor).parameters["suspension"]

    assert parameter.default is inspect.Parameter.empty


def plan_reads(source: str) -> list[str]:
    return sorted(
        name
        for node in ast.walk(ast.parse(source))
        for name in (
            [node.attr]
            if isinstance(node, ast.Attribute)
            else [node.id]
            if isinstance(node, ast.Name)
            else [alias.name for alias in node.names]
            if isinstance(node, ast.ImportFrom)
            else []
        )
        if "plan" in name.lower() or name in {"look_up_entitlements", "decide_action", "permits"}
    )


def test_the_gate_reads_no_plan() -> None:
    source = inspect.getsource(suspension_gate)

    assert plan_reads(source) == []
    assert plan_reads(source + "\nstore.get_plan_version('farm@1')\n") == ["get_plan_version"]
    assert plan_reads(source + "\nadmitted = decision.permits\n") == ["permits"]


Item = dict[str, Any]


def unknown_plan(item: Item) -> None:
    item["plan_version_id"] = "aquapro@1"


def unknown_fact(item: Item) -> None:
    item["facts"]["a_newer_fact"] = "x"


def without_facts(item: Item) -> None:
    del item["facts"]


def malformed_facts(item: Item) -> None:
    item["facts"] = {"basis": "unheard_of"}


def unknown_schema(item: Item) -> None:
    item["schema_version"] = 2


UNREADABLE_ITEMS = [without_facts, malformed_facts, unknown_schema]


async def world_reading(
    mode: EnforcementMode,
    status: BillingStatus,
    since: datetime,
    change: Callable[[Item], None],
) -> ProviderWorld:
    world = await make_provider_world(enforcement=mode)
    client = IngestionDynamoClient()
    writes = DynamoV2RepositoryBase("LimnopulseDomain", client)
    item = entitlement_snapshot_to_item(standing(status, since))
    change(item)
    writes.put_item_sync(writes.put_request(item))
    world.processor.suspension = SuspensionGate(
        DynamoEntitlementReader("LimnopulseDomain", client), mode
    )
    return world


@pytest.mark.asyncio
@pytest.mark.parametrize("status", SERVED)
@pytest.mark.parametrize("change", [unknown_plan, unknown_fact])
async def test_an_unknown_plan_key_or_fact_admits_a_tenant_with_a_live_status(
    status: BillingStatus, change: Callable[[Item], None]
) -> None:
    world = await world_reading(ENFORCE, status, RECEIVED, change)

    decision = await world.processor.process(ingress_record(body()))

    assert decision.category is IngressFailureCategory.PROCESSED
    assert len(world.writer.points) == 1
    assert counters(world) == (0, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", STOPPED)
@pytest.mark.parametrize("before_receipt", [timedelta(0), SECOND], ids=["at", "after"])
@pytest.mark.parametrize("change", [unknown_plan, unknown_fact])
async def test_an_unknown_plan_key_or_fact_does_not_hide_a_recorded_stop(
    status: BillingStatus, before_receipt: timedelta, change: Callable[[Item], None]
) -> None:
    world = await world_reading(ENFORCE, status, RECEIVED - before_receipt, change)

    decision = await world.processor.process(ingress_record(body()))

    assert decision.category is IngressFailureCategory.REJECTED
    assert_no_trace(world)
    assert counters(world) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", UNREADABLE_ITEMS)
async def test_unreadable_facts_retry_under_enforcement_and_admit_in_audit(
    change: Callable[[Item], None],
) -> None:
    enforced = await world_reading(ENFORCE, BillingStatus.ACTIVE, RECEIVED, change)
    audited = await world_reading(AUDIT, BillingStatus.ACTIVE, RECEIVED, change)

    retried = await enforced.processor.process(ingress_record(body()))
    admitted = await audited.processor.process(ingress_record(body()))

    assert retried.category is IngressFailureCategory.STORE_UNAVAILABLE
    assert_no_trace(enforced)
    assert admitted.category is IngressFailureCategory.PROCESSED
    assert counters(enforced) == counters(audited) == (0, 0)


class SilentInflux:
    def __init__(self, **kwargs: object) -> None: ...

    def write_api(self, **options: object) -> object:
        return object()


def composed_queue(client_factory: Callable[..., object], **overrides: Any) -> KeyedRetryQueue:
    return build_ingest_queue(
        WorkerSettings(
            _env_file=None, app_env="test", telemetry_archive_bucket="lp-archive", **overrides
        ),
        client_factory=client_factory,
        influx_client_factory=SilentInflux,
    )


def test_only_the_entitlement_reader_gets_the_short_timeouts() -> None:
    class Client:
        def __init__(self, service_name: str, **kwargs: Any) -> None:
            self.config = kwargs["config"]

    queue = composed_queue(Client)

    processor = queue.processor
    assert isinstance(processor, IngestMessageProcessor)
    reader = processor.suspension.entitlements
    assert isinstance(reader, DynamoEntitlementReader)
    normalizer = processor.pipeline.normalizer  # type: ignore[attr-defined]
    trusted, provider = processor.mapping, processor.provider.mapping
    repositories: list[Any] = [
        normalizer.components,
        normalizer.deployments,
        trusted.resolver,  # type: ignore[attr-defined]
        trusted.integrations,  # type: ignore[attr-defined]
        trusted.devices,  # type: ignore[attr-defined]
        provider.resolver,
        provider.integrations,
        provider.devices,
        provider.components,
        provider.bindings,
        processor.quarantine,
        processor.state.repository,  # type: ignore[attr-defined]
    ]
    shared = repositories[0].client
    assert all(repository.client is shared for repository in repositories)
    assert shared is not reader.client
    assert (reader.client.config.connect_timeout, reader.client.config.read_timeout) == (1, 1)
    assert (shared.config.connect_timeout, shared.config.read_timeout) == (3, 10)
    assert reader.client.config.retries == shared.config.retries


@pytest.mark.asyncio
async def test_a_hung_read_holds_its_thread_for_about_two_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    with socket.socket() as silent:
        silent.bind(("127.0.0.1", 0))
        silent.listen(8)
        queue = composed_queue(
            lambda service_name, **kwargs: boto3.client(service_name, **kwargs),
            dynamodb_endpoint_url=f"http://127.0.0.1:{silent.getsockname()[1]}",
        )
        processor = queue.processor
        assert isinstance(processor, IngestMessageProcessor)
        started = time.monotonic()

        with pytest.raises(ReadTimeoutError):
            await processor.suspension.entitlements.get_billing_facts(TENANT, consistent=True)

        assert time.monotonic() - started < 5
