import gzip
import io
import json
import logging
import signal
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_billing import entitlement_snapshot_to_item
from limnopulse_core.adapters.telemetry_metrics_log import METRICS_LOGGER
from limnopulse_core.domain.billing import BillingStatus, EnforcementMode
from limnopulse_core.domain.ingestion import SequenceEvent
from limnopulse_core.domain.telemetry_v2 import QualityState
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT
from limnopulse_workers.admin import telemetry_replay
from scripts.dev.sensor_sim import (
    DeviceIdentity,
    Fault,
    FaultKind,
    Frame,
    SimulationConfig,
    deliveries,
    simulate,
)
from tests.ingestion.test_provider_ingress_local import InfluxClients, ProviderLocal
from tests.support.ingestion_contract_kits import COMPONENT, INTEGRATION
from tests.support.ingestion_fakes import RecordingTelemetryMetrics
from tests.support.ingestion_harness import IngestionTables, dynamodb_client, s3_client
from tests.support.ingestion_probes import MetricLines, points, quarantine_rows, recent, state_rows
from tests.support.ingestion_world import archive_of
from tests.support.provider_ingress_world import ENVIRONMENT, FINGERPRINT
from tests.support.suspension_world import standing
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject

pytestmark = pytest.mark.asyncio

GUARD_SECONDS = 300
SEED = 20261209
INTERVAL = timedelta(seconds=30)
DEVICE = DeviceIdentity(
    component_id=COMPONENT,
    device_integration_id=INTEGRATION,
    environment=ENVIRONMENT,
    principal_id=FINGERPRINT,
)


@pytest.fixture(autouse=True)
def _hard_deadline() -> Iterator[None]:
    def expire(signum: int, frame: Any) -> None:
        raise TimeoutError("the simulator scenario exceeded its hard deadline")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, GUARD_SECONDS)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@contextmanager
def captured_metrics() -> Iterator[MetricLines]:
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


@pytest.fixture
def device_world(
    ingestion_tables: IngestionTables,
    ingestion_bucket: str,
    influx_bucket: str,
) -> Iterator[ProviderLocal]:
    influx = InfluxClients()
    with captured_metrics() as metrics:
        world = ProviderLocal(
            tables=ingestion_tables,
            archive_bucket=ingestion_bucket,
            bucket=influx_bucket,
            metrics=metrics,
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


def scenario(kind: FaultKind, rate: float, magnitude: float, steps: int) -> SimulationConfig:
    return SimulationConfig(
        seed=SEED,
        steps=steps,
        interval=INTERVAL,
        start=recent() - INTERVAL * steps,
        faults=(Fault(kind, rate, magnitude),),
    )


async def stream_through_the_worker(
    world: ProviderLocal, config: SimulationConfig
) -> tuple[Frame, ...]:
    items = deliveries(config, DEVICE)
    async with world.worker() as wait_handled:
        for handled, item in enumerate(items, start=1):
            world.send(json.dumps(item["message"]))
            await wait_handled(handled)
    return simulate(config)


def written(bucket: str) -> dict[tuple[str, datetime], dict[str, Any]]:
    return {
        (dict(tags)["metric_key"], at): fields
        for (measurement, tags, at), fields in points(bucket).items()
        if measurement == OBSERVATION_MEASUREMENT
    }


def events(metrics: MetricLines) -> dict[SequenceEvent, int]:
    counted = {
        event: metrics.total("ingress_sequence_events_total", event=event.value)
        for event in SequenceEvent
    }
    return {event: count for event, count in counted.items() if count}


async def test_duplicate_device_messages_are_written_once(device_world: ProviderLocal) -> None:
    frames = await stream_through_the_worker(
        device_world, scenario(FaultKind.DUPLICATE, 0.5, 1.0, steps=10)
    )

    copies = [frame for frame in frames if FaultKind.DUPLICATE in frame.faults]
    originals = len(frames) - len(copies)
    metrics_per_frame = len(frames[0].readings)
    assert copies and originals == 10
    assert device_world.handled(category="processed") == originals
    assert device_world.handled(category="duplicate") == len(copies)
    assert len(written(device_world.bucket)) == originals * metrics_per_frame
    assert device_world.metrics.total("ingress_observations_total", result="accepted") == (
        originals * metrics_per_frame
    )
    assert events(device_world.metrics) == {
        SequenceEvent.FIRST: 1,
        SequenceEvent.CONTIGUOUS: originals - 1,
    }
    assert await device_world.drained()


async def test_out_of_order_device_messages_are_all_accepted(device_world: ProviderLocal) -> None:
    frames = await stream_through_the_worker(
        device_world, scenario(FaultKind.OUT_OF_ORDER, 0.4, 1.0, steps=12)
    )

    late = [frame for frame in frames if FaultKind.OUT_OF_ORDER in frame.faults]
    newest = max(frames, key=lambda frame: frame.sequence)
    assert late
    assert len(written(device_world.bucket)) == 12 * len(newest.readings)
    assert events(device_world.metrics)[SequenceEvent.LATE] == len(late)
    assert sum(events(device_world.metrics).values()) == len(frames)
    state = await state_rows(device_world.tables)
    assert state["component"]["last_observed_sequence"] == newest.sequence
    assert state["component"]["last_observed_at"] == newest.observed_at
    assert await quarantine_rows(device_world.tables) == []
    assert await device_world.drained()


async def test_out_of_range_readings_are_written_with_their_quality_state(
    device_world: ProviderLocal,
) -> None:
    frames = await stream_through_the_worker(
        device_world, scenario(FaultKind.OUT_OF_RANGE, 0.4, 1.0, steps=10)
    )

    found = written(device_world.bucket)
    tagged = 0
    assert len(found) == sum(len(frame.readings) for frame in frames)
    for frame in frames:
        for reading in frame.readings:
            fields = found[(reading.metric_key, frame.observed_at)]
            beyond = FaultKind.OUT_OF_RANGE in reading.faults
            tagged += beyond
            expected = QualityState.OUT_OF_RANGE if beyond else QualityState.VALID
            assert fields["quality_state"] == expected.value
            assert fields["value"] == reading.value
    assert tagged
    assert await quarantine_rows(device_world.tables) == []
    assert await device_world.drained()


async def test_a_reporting_gap_keeps_the_pipeline_flowing(device_world: ProviderLocal) -> None:
    frames = await stream_through_the_worker(
        device_world, scenario(FaultKind.GAP, 0.3, 2.0, steps=15)
    )

    resumed = [
        index for index, frame in enumerate(frames) if index and FaultKind.GAP in frame.faults
    ]
    assert resumed and len(frames) < 15
    assert len(written(device_world.bucket)) == sum(len(frame.readings) for frame in frames)
    assert events(device_world.metrics) == {
        SequenceEvent.FIRST: 1,
        SequenceEvent.GAP: len(resumed),
        SequenceEvent.CONTIGUOUS: len(frames) - 1 - len(resumed),
    }
    state = await state_rows(device_world.tables)
    assert state["component"]["last_observed_sequence"] == frames[-1].sequence
    assert await quarantine_rows(device_world.tables) == []
    assert await device_world.drained()


async def test_an_iot_rule_that_redelivers_every_message_changes_nothing(
    device_world: ProviderLocal,
) -> None:
    config = scenario(FaultKind.DUPLICATE, 1.0, 2.0, steps=6)
    items = deliveries(config, DEVICE)
    originals = [item for item in items if FaultKind.DUPLICATE.value not in item["faults"]]
    copies = len(items) - len(originals)
    metrics_per_frame = len(config.metrics)
    assert len(originals) == 6 and copies == 2 * len(originals)

    async with device_world.worker() as wait_handled:
        for handled, item in enumerate(items, start=1):
            device_world.send(json.dumps(item["message"]))
            await wait_handled(handled)
        before = written(device_world.bucket)
        for handled, item in enumerate(items, start=len(items) + 1):
            device_world.send(json.dumps(item["message"]))
            await wait_handled(handled)

    assert written(device_world.bucket) == before
    assert len(before) == len(originals) * metrics_per_frame
    assert device_world.handled(category="processed") == len(originals)
    assert device_world.handled(category="duplicate") == 2 * len(items) - len(originals)
    assert device_world.metrics.total("ingress_observations_total", result="accepted") == (
        len(originals) * metrics_per_frame
    )
    state = await state_rows(device_world.tables)
    assert state["component"]["last_observed_sequence"] == simulate(config)[-1].sequence
    assert await quarantine_rows(device_world.tables) == []
    assert await device_world.drained()


class InboxProducer:
    def __init__(self, world: ProviderLocal) -> None:
        self.world = world

    async def put(self, body: str, *, partition_key: str) -> None:
        self.world.send(body)


def archive_raw(bucket: str, items: list[dict[str, Any]]) -> None:
    for index, item in enumerate(items):
        received = datetime.fromtimestamp(item["message"]["received_at_ms"] / 1000, tz=UTC)
        s3_client().put_object(
            Bucket=bucket,
            Key=f"raw/{received:%Y/%m/%d/%H}/{index:04d}.gz",
            Body=gzip.compress((json.dumps(item["message"]) + "\n").encode("utf-8")),
        )


async def replay_archive(world: ProviderLocal, start: datetime) -> None:
    code = await telemetry_replay.run(
        [
            "archive",
            "--from",
            start.isoformat(),
            "--to",
            (start + timedelta(hours=2)).isoformat(),
            "--apply",
        ],
        archive=archive_of(s3_client(), world.archive_bucket),
        producer=InboxProducer(world),
        metrics=RecordingTelemetryMetrics(),
        out=io.StringIO(),
    )
    assert code == telemetry_replay.EXIT_OK


@pytest.mark.parametrize("mode", EnforcementMode)
async def test_a_stop_drops_what_it_receives_and_the_archive_restores_it_after_the_payment(
    device_world: ProviderLocal, mode: EnforcementMode
) -> None:
    world = device_world
    config = scenario(FaultKind.NOISE, 0.3, 1.0, steps=12)
    items = deliveries(config, DEVICE)
    bodies = [json.dumps(item["message"]) for item in items]
    received = [frame.received_at for frame in simulate(config)]
    before, late, stopped, after = bodies[:3], bodies[3:4], bodies[4:8], bodies[8:]
    enforced = mode is EnforcementMode.ENFORCE
    lost = len(stopped) if enforced else 0
    archive_raw(world.archive_bucket, items[:8])

    def stand(status: BillingStatus) -> None:
        world.subject.put(entitlement_snapshot_to_item(standing(status, received[4])))

    async with world.worker(billing_enforcement=mode) as wait_handled:
        handled = 0

        async def deliver(*sent: str) -> None:
            nonlocal handled
            for body in sent:
                world.send(body)
            handled += len(sent)
            await wait_handled(handled)

        async def replay_archived(records: int) -> None:
            nonlocal handled
            await replay_archive(world, config.start)
            handled += records
            await wait_handled(handled)

        stand(BillingStatus.ACTIVE)
        await deliver(*before)
        stand(BillingStatus.SUSPENDED)
        await deliver(*late)
        durable = await world.durable(*stopped)
        assert len(written(world.bucket)) == 4 * len(config.metrics)

        await deliver(*stopped)
        assert (await world.durable(*stopped) == durable) is enforced
        assert world.handled(category="rejected") == lost

        await replay_archived(8)
        assert (await world.durable(*stopped) == durable) is enforced
        assert world.handled(category="rejected") == 2 * lost

        stand(BillingStatus.ACTIVE)
        await deliver(*after)
        archive_raw(world.archive_bucket, items)
        await replay_archived(len(items))
        restored = written(world.bucket)
        await replay_archived(len(items))

    assert written(world.bucket) == restored
    assert len(restored) == len(bodies) * len(config.metrics)
    assert world.handled(category="processed") == len(bodies)
    assert world.handled() == handled
    assert world.metrics.total("ingress_suspension_dropped_total") == 2 * lost
    assert world.metrics.total("ingress_suspension_would_drop_total") == (
        0 if enforced else len(stopped)
    )
    assert world.metrics.total("ingress_observations_total", result="accepted") == len(restored)
    assert all(world.completion(body) is not None for body in bodies)
    assert await quarantine_rows(world.tables) == []
    assert await world.drained()
