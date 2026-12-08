import asyncio
import hashlib
from collections import Counter, deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import count
from types import MappingProxyType
from typing import Any

import pytest

from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.assets import AssetWithPondProfile
from limnopulse_core.domain.entities import Device, Pond, Tenant
from limnopulse_core.domain.ids import default_component_id_for_legacy_device
from limnopulse_core.domain.legacy_projection import (
    asset_and_profile_for_legacy_pond,
    component_for_legacy_device,
    default_site_for_tenant,
    deployment_for_legacy_device,
    device_v2_from_legacy,
)
from limnopulse_core.domain.metric_catalog import METRIC_CATALOGS
from limnopulse_core.domain.telemetry_v2 import (
    MAX_OBSERVATIONS_PER_BATCH,
    CanonicalObservation,
    NormalizationResult,
    NormalizationVersions,
    QualityFlag,
    QualityState,
    QuarantineReason,
    SourceObservation,
    SourceType,
    TrustedSourceContext,
    observation_event_id,
)
from limnopulse_core.domain.telemetry_v2_schema import encode_observation_line, observation_tags
from limnopulse_core.domain.v2_common import IdempotencyReceipt, new_idempotency_receipt
from limnopulse_core.services.telemetry_v2_writes import (
    ObservationWriteService,
    TelemetryWriteOutcome,
)
from limnopulse_workers.domain.telemetry_quality import QUALITY_POLICIES, QualityPolicy
from limnopulse_workers.domain.telemetry_units import UNIT_MAPPINGS
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome, TelemetryPipeline
from tests.contracts.m1_fakes import InMemoryM1Repositories

TENANT = "tenant-a"
DEVICE = "dev-legacy-1"
POND = "pond-west"
CREATED = datetime(2026, 1, 1, tzinfo=UTC)
FIRST_TS = datetime(2026, 7, 9, 12, 0, tzinfo=UTC)
INGESTED = datetime(2026, 7, 9, 12, 30, tzinfo=UTC)
COMPONENT = default_component_id_for_legacy_device(TENANT, DEVICE)
SAMPLE = (
    ("water.temperature", 25.1, "degC"),
    ("water.ph", 7.2, "pH"),
    ("water.dissolved_oxygen", 6.4, "mg/L"),
    ("water.turbidity", 3.1, "NTU"),
    ("water.salinity", 11.8, "ppt"),
    ("device.battery_voltage", 3.82, "V"),
    ("device.rssi", -67, "dBm"),
)
CLOSED_COUNT_KEYS = frozenset(NormalizationResult(accepted=(), quarantined=()).counts())

_receipts = count()


def receipt() -> IdempotencyReceipt:
    digest = hashlib.sha256(f"p2-06-pipeline-{next(_receipts)}".encode()).hexdigest()
    return new_idempotency_receipt(
        tenant_id=TENANT,
        scope="p2-06/pipeline",
        key_hash=digest,
        request_hash=digest,
        response_snapshot_json="{}",
        created_at=CREATED,
    )


async def _seed(repos: InMemoryM1Repositories) -> AssetWithPondProfile:
    tenant = Tenant(tenant_id=TENANT, name="A", created_at=CREATED, updated_at=CREATED, version=1)
    site = await repos.create_site(default_site_for_tenant(tenant), receipt())
    pond = Pond(
        tenant_id=TENANT,
        pond_id=POND,
        name="West",
        created_at=CREATED,
        updated_at=CREATED,
        version=1,
    )
    asset = asset_and_profile_for_legacy_pond(pond, site.site_id)
    await repos.create_asset(asset.asset, asset.pond_profile, receipt())
    device = Device(
        tenant_id=TENANT,
        pond_id=POND,
        device_id=DEVICE,
        name="Legacy",
        created_at=CREATED,
        updated_at=CREATED,
        version=1,
    )
    await repos.create_device(device_v2_from_legacy(device), receipt())
    await repos.create_component(component_for_legacy_device(device), receipt())
    await repos.start_deployment(
        deployment_for_legacy_device(device, asset.asset.asset_id, site.site_id), receipt()
    )
    return asset


# In-memory InfluxDB stand-in with fault injection ------------------------------------------------


@dataclass
class PointStore:
    v2: dict[tuple[tuple[tuple[str, str], ...], datetime], str] = field(default_factory=dict)
    v2_observations: dict[tuple[tuple[tuple[str, str], ...], datetime], CanonicalObservation] = (
        field(default_factory=dict)
    )

    def snapshot(self) -> dict[Any, str]:
        return dict(self.v2)


class FaultyObservationWriter:
    """Writes in chunks; `fail_at_chunk` raises before that chunk, after earlier chunks landed."""

    def __init__(self, store: PointStore, *, chunk_size: int = 3) -> None:
        self.store = store
        self.chunk_size = chunk_size
        self.fail_at_chunk: int | None = None
        self.error: BaseException = TelemetryWriteError("influx unavailable", retryable=True)
        self.calls = 0

    async def write_observations(self, observations: Sequence[CanonicalObservation]) -> None:
        self.calls += 1
        for index, start in enumerate(range(0, len(observations), self.chunk_size)):
            if self.fail_at_chunk is not None and index >= self.fail_at_chunk:
                raise self.error
            for o in observations[start : start + self.chunk_size]:
                key = (tuple(sorted(observation_tags(o).items())), o.observation.observed_at)
                self.store.v2[key] = encode_observation_line(o)
                self.store.v2_observations[key] = o


@dataclass
class Harness:
    repos: InMemoryM1Repositories
    store: PointStore
    writer: FaultyObservationWriter
    pipeline: TelemetryPipeline

    def clear_faults(self) -> None:
        self.writer.fail_at_chunk = None
        self.writer.error = TelemetryWriteError("influx unavailable", retryable=True)


def build_harness(
    repos: InMemoryM1Repositories | None = None,
    store: PointStore | None = None,
    **normalizer_kwargs: Any,
) -> Harness:
    if repos is None:
        repos = InMemoryM1Repositories(clock=lambda: CREATED)
        asyncio.run(_seed(repos))
    store = store or PointStore()
    writer = FaultyObservationWriter(store)
    service = ObservationWriteService(writer=writer)
    normalizer = TelemetryNormalizer(
        components=repos, deployments=repos, clock=lambda: INGESTED, **normalizer_kwargs
    )
    return Harness(
        repos=repos,
        store=store,
        writer=writer,
        pipeline=TelemetryPipeline(normalizer=normalizer, write_service=service),
    )


@pytest.fixture
def harness() -> Harness:
    return build_harness()


# At-least-once queue fake and a consumer that follows the ack contract ---------------------------


@dataclass
class Message:
    message_id: str
    context: TrustedSourceContext
    observations: Sequence[SourceObservation]


class AtLeastOnceQueue:
    def __init__(self, messages: Sequence[Message]) -> None:
        self.pending: deque[Message] = deque(messages)
        self.acked: list[str] = []
        self.deliveries: Counter[str] = Counter()

    def receive(self) -> Message | None:
        if not self.pending:
            return None
        message = self.pending.popleft()
        self.deliveries[message.message_id] += 1
        return message

    def ack(self, message: Message) -> None:
        self.acked.append(message.message_id)

    def nack(self, message: Message) -> None:
        self.pending.append(message)


async def consume_one(
    queue: AtLeastOnceQueue, pipeline: TelemetryPipeline
) -> PipelineOutcome | BaseException:
    message = queue.receive()
    assert message is not None
    try:
        outcome = await pipeline.ingest(message.context, message.observations)
    except Exception as exc:  # noqa: BLE001 - the consumer redelivers on any failure
        queue.nack(message)
        return exc
    queue.ack(message)
    return outcome


async def drain(queue: AtLeastOnceQueue, pipeline: TelemetryPipeline) -> dict[str, PipelineOutcome]:
    outcomes: dict[str, PipelineOutcome] = {}
    while queue.pending:
        message_id = queue.pending[0].message_id
        result = await consume_one(queue, pipeline)
        assert isinstance(result, PipelineOutcome), result
        outcomes[message_id] = result
    return outcomes


def sample(observed_at: datetime, *, sequence: int = 1, **values: float) -> list[SourceObservation]:
    return [
        SourceObservation(
            component_id=COMPONENT,
            metric_key=key,
            value=values.get(key, value),
            source_unit=unit,
            observed_at=observed_at,
            sequence=sequence,
        )
        for key, value, unit in SAMPLE
    ]


def source_context(received_at: datetime, **changes: Any) -> TrustedSourceContext:
    values: dict[str, Any] = {
        "tenant_id": TENANT,
        "device_id": DEVICE,
        "integration_id": None,
        "integration_type": "local.mqtt",
        "source_type": SourceType.MQTT,
        "connector_version": None,
        "received_at": received_at,
    }
    values.update(changes)
    return TrustedSourceContext(**values)


def messages() -> list[Message]:
    second_ts = FIRST_TS + timedelta(minutes=1)
    return [
        Message("m1", source_context(FIRST_TS + timedelta(seconds=2)), sample(FIRST_TS)),
        Message(
            "m2",
            source_context(second_ts + timedelta(seconds=2)),
            sample(second_ts, sequence=2, **{"water.temperature": 25.3}),
        ),
    ]


def baseline() -> tuple[PointStore, dict[str, PipelineOutcome]]:
    harness = build_harness()
    queue = AtLeastOnceQueue(messages())
    outcomes = asyncio.run(drain(queue, harness.pipeline))
    assert queue.acked == ["m1", "m2"]
    assert len(harness.store.v2) == 14
    return harness.store, outcomes


# Happy path ------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_batch_is_written_to_v2(harness: Harness) -> None:
    outcome = await harness.pipeline.ingest(
        source_context(FIRST_TS + timedelta(seconds=2)), sample(FIRST_TS)
    )

    assert outcome.written == TelemetryWriteOutcome(v2_points=7)
    assert tuple(outcome.quarantined) == ()
    assert outcome.counts["accepted"] == 7
    assert outcome.counts["state.valid"] == 7
    assert set(outcome.counts) <= CLOSED_COUNT_KEYS
    assert (
        sum(value for key, value in outcome.counts.items() if key.startswith("quarantined.")) == 0
    )
    stored = list(harness.store.v2_observations.values())
    assert {o.resolved.component_id for o in stored} == {COMPONENT}
    assert {o.observation.sequence for o in stored} == {1}


@pytest.mark.asyncio
async def test_ingest_writes_only_accepted_observations_and_reports_quarantines(
    harness: Harness,
) -> None:
    received = FIRST_TS + timedelta(seconds=2)
    good = SourceObservation(
        component_id=COMPONENT,
        metric_key="water.ph",
        value=7.2,
        source_unit="pH",
        observed_at=FIRST_TS,
    )
    unowned = good.model_copy(
        update={"component_id": default_component_id_for_legacy_device(TENANT, "dev-other")}
    )
    unresolved = good.model_copy(update={"observed_at": CREATED - timedelta(days=1)})

    outcome = await harness.pipeline.ingest(source_context(received), [good, unowned, unresolved])

    assert outcome.written == TelemetryWriteOutcome(v2_points=1)
    assert Counter(q.reason for q in outcome.quarantined) == Counter(
        {QuarantineReason.COMPONENT_NOT_OWNED: 1, QuarantineReason.DEPLOYMENT_UNRESOLVED: 1}
    )
    assert outcome.counts["accepted"] == 1
    assert outcome.counts["quarantined.component_not_owned"] == 1
    assert outcome.counts["quarantined.deployment_unresolved"] == 1
    assert [o.event_id for o in harness.store.v2_observations.values()] == [
        observation_event_id(TENANT, COMPONENT, "water.ph", FIRST_TS)
    ]


@pytest.mark.asyncio
async def test_unknown_pinned_version_propagates_and_writes_nothing(harness: Harness) -> None:
    pinned = source_context(
        FIRST_TS + timedelta(seconds=2),
        replay=True,
        mapping_versions=NormalizationVersions(catalog_version="metric-catalog@9"),
    )

    with pytest.raises(ValueError):
        await harness.pipeline.ingest(pinned, sample(FIRST_TS))

    assert harness.writer.calls == 0
    assert harness.store.v2 == {}


class RecordingWriteService:
    def __init__(self) -> None:
        self.calls: list[Sequence[CanonicalObservation]] = []

    async def write(self, observations: Sequence[CanonicalObservation]) -> TelemetryWriteOutcome:
        self.calls.append(observations)
        return TelemetryWriteOutcome(v2_points=0)


@pytest.mark.asyncio
async def test_over_limit_batch_raises_value_error_before_any_write(harness: Harness) -> None:
    write_service = RecordingWriteService()
    pipeline = TelemetryPipeline(
        normalizer=TelemetryNormalizer(
            components=harness.repos, deployments=harness.repos, clock=lambda: INGESTED
        ),
        write_service=write_service,
    )
    source = SourceObservation(
        component_id=COMPONENT,
        metric_key="water.ph",
        value=7.2,
        source_unit="pH",
        observed_at=FIRST_TS,
    )

    # P3 consumer contract: ValueError is caller misuse; TelemetryWriteError is a write failure.
    with pytest.raises(ValueError) as raised:
        await pipeline.ingest(
            source_context(FIRST_TS + timedelta(seconds=2)),
            [source] * (MAX_OBSERVATIONS_PER_BATCH + 1),
        )

    assert not isinstance(raised.value, TelemetryWriteError)
    assert write_service.calls == []


# Ack contract (D9): failed writes are never acknowledged; redelivery recovers -------------------


def inject_v2_failure(harness: Harness) -> None:
    harness.writer.fail_at_chunk = 0


def inject_mid_chunk_failure(harness: Harness) -> None:
    harness.writer.fail_at_chunk = 1


def inject_permanent_failure(harness: Harness) -> None:
    harness.writer.fail_at_chunk = 1
    harness.writer.error = RuntimeError("unclassified writer bug")


FAULTS = {
    "v2-fails": (inject_v2_failure, True, 0),
    "mid-chunk": (inject_mid_chunk_failure, True, 6),
    "permanent": (inject_permanent_failure, False, 6),
}


@pytest.mark.parametrize("fault", sorted(FAULTS))
def test_failed_write_is_never_acknowledged_and_redelivery_matches_the_baseline(
    fault: str,
) -> None:
    inject, retryable, partial_v2 = FAULTS[fault]
    expected_store, expected_outcomes = baseline()
    harness = build_harness()
    queue = AtLeastOnceQueue(messages())
    inject(harness)

    failures = [asyncio.run(consume_one(queue, harness.pipeline)) for _ in range(3)]

    assert all(isinstance(item, TelemetryWriteError) for item in failures), failures
    assert {item.retryable for item in failures if isinstance(item, TelemetryWriteError)} == {
        retryable
    }
    assert queue.acked == []
    assert queue.deliveries["m1"] == 2 and queue.deliveries["m2"] == 1
    assert len(harness.store.v2) == partial_v2

    harness.clear_faults()
    outcomes = asyncio.run(drain(queue, harness.pipeline))

    assert sorted(queue.acked) == ["m1", "m2"]
    assert harness.store.snapshot() == expected_store.snapshot()
    assert outcomes.keys() == expected_outcomes.keys()
    for message_id, outcome in outcomes.items():
        expected = expected_outcomes[message_id]
        assert outcome.written == expected.written
        assert dict(outcome.counts) == dict(expected.counts)
        assert tuple(outcome.quarantined) == tuple(expected.quarantined)


@pytest.mark.asyncio
async def test_write_error_propagates_unchanged_from_ingest(harness: Harness) -> None:
    error = TelemetryWriteError("influx unavailable", retryable=True)
    harness.writer.fail_at_chunk = 0
    harness.writer.error = error

    with pytest.raises(TelemetryWriteError) as raised:
        await harness.pipeline.ingest(
            source_context(FIRST_TS + timedelta(seconds=2)), sample(FIRST_TS)
        )

    assert raised.value is error


def test_failed_ingest_is_never_acknowledged_and_redelivery_matches_the_baseline() -> None:
    received = FIRST_TS + timedelta(seconds=2)
    batch = [
        SourceObservation(
            component_id=COMPONENT,
            metric_key=key,
            value=value,
            source_unit=unit,
            observed_at=FIRST_TS,
            sequence=4,
        )
        for key, value, unit in [
            ("water.ph", 7.2, "pH"),
            ("water.temperature", 77.0, "degF"),
            ("device.battery_voltage", 3820, "mV"),
            ("device.rssi", -67, "dBm"),
        ]
    ]

    async def consume(harness: Harness, queue: deque[list[SourceObservation]]) -> bool:
        message = queue.popleft()
        try:
            await harness.pipeline.ingest(source_context(received), message)
        except TelemetryWriteError:
            queue.append(message)
            return False
        return True

    expected = build_harness()
    assert asyncio.run(consume(expected, deque([batch]))) is True
    harness = build_harness()
    harness.writer.fail_at_chunk = 1
    queue = deque([batch])

    acked = asyncio.run(consume(harness, queue))

    assert acked is False
    assert len(queue) == 1
    assert len(harness.store.v2) == 3
    harness.clear_faults()
    assert asyncio.run(consume(harness, queue)) is True
    assert harness.store.snapshot() == expected.store.snapshot()
    assert len(harness.store.v2) == 4


# ADR-005 end to end: a pinned replay after a catalog revision restores the original mapping -------

V1 = NormalizationVersions()
V2 = NormalizationVersions(
    catalog_version="metric-catalog@2",
    unit_mapping_version="unit-mapping@2",
    quality_policy_version="quality-policy@2",
)


def revised_registries() -> dict[str, Any]:
    catalog = tuple(
        d.model_copy(update={"plausible_max": 25.0}) if d.metric_key == "water.temperature" else d
        for d in METRIC_CATALOGS["metric-catalog@1"]
    )
    units = dict(UNIT_MAPPINGS["unit-mapping@1"])
    units["water.temperature"] = MappingProxyType({"degC": lambda value: float(value) + 0.5})
    policy = QualityPolicy(
        delay_threshold=timedelta(seconds=10),
        future_skew_threshold=timedelta(seconds=300),
        past_extreme_skew_threshold=timedelta(days=30),
    )
    return {
        "catalogs": MappingProxyType({**METRIC_CATALOGS, "metric-catalog@2": catalog}),
        "unit_mappings": MappingProxyType(
            {**UNIT_MAPPINGS, "unit-mapping@2": MappingProxyType(units)}
        ),
        "policies": MappingProxyType({**QUALITY_POLICIES, "quality-policy@2": policy}),
    }


def test_pinned_replay_through_the_pipeline_restores_the_v1_point_in_the_same_series() -> None:
    original = build_harness(**revised_registries(), default_versions=V1)
    revised = build_harness(
        original.repos, original.store, **revised_registries(), default_versions=V2
    )
    first_context = source_context(FIRST_TS + timedelta(seconds=60))
    source = SourceObservation(
        component_id=COMPONENT,
        metric_key="water.temperature",
        value=25.1,
        source_unit="degC",
        observed_at=FIRST_TS,
        sequence=1,
    )
    event_id = observation_event_id(TENANT, COMPONENT, "water.temperature", FIRST_TS)

    asyncio.run(original.pipeline.ingest(first_context, [source]))
    (key,) = original.store.v2_observations
    first = original.store.v2_observations[key]
    asyncio.run(revised.pipeline.ingest(first_context, [source]))
    overwritten = original.store.v2_observations[key]
    replay_context = first_context.model_copy(update={"replay": True, "mapping_versions": V1})
    outcome = asyncio.run(revised.pipeline.ingest(replay_context, [source]))
    replayed = original.store.v2_observations[key]

    assert list(original.store.v2_observations) == [key]
    assert first.mapping == V1 and first.event_id == event_id
    assert overwritten.mapping == V2 and overwritten.event_id == event_id
    assert overwritten.quality.state is QualityState.OUT_OF_RANGE
    assert replayed.mapping == V1
    assert replayed.event_id == event_id
    assert replayed.observation.value == first.observation.value == 25.1
    assert replayed.quality.state is first.quality.state is QualityState.VALID
    assert replayed.quality.flags == (QualityFlag.REPLAY,)
    assert replayed.source.received_at == first.source.received_at
    assert outcome.written.v2_points == 1
    assert outcome.counts["flag.replay"] == 1


@pytest.mark.asyncio
async def test_outcome_counts_are_read_only(harness: Harness) -> None:
    outcome = await harness.pipeline.ingest(
        source_context(FIRST_TS + timedelta(seconds=2)), sample(FIRST_TS)
    )

    with pytest.raises(TypeError):
        outcome.counts["accepted"] = 0  # type: ignore[index]
    assert outcome.counts["accepted"] == 7
