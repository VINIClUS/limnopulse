import asyncio
import json
import logging
import signal
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any

import pytest

from limnopulse_core.adapters.telemetry_metrics_log import METRICS_LOGGER
from limnopulse_core.domain.ingestion import SequenceEvent
from limnopulse_core.domain.telemetry_v2 import QualityState
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT
from scripts.dev.sensor_sim import (
    DeviceIdentity,
    EntryPoint,
    Fault,
    FaultKind,
    Frame,
    SimulationConfig,
    deliveries,
    simulate,
)
from tests.ingestion.test_p3_acceptance_ingestion import (
    INGEST_PATH,
    TOKEN,
    MetricLines,
    composed_api,
    drain_bodies,
    gate_settings,
    kit_world,
    points,
    quarantine_rows,
    queue_counts,
    recent,
    resend,
    running_worker,
    state_rows,
)
from tests.ingestion.test_provider_ingress_local import InfluxClients, ProviderLocal
from tests.support.ingestion_contract_kits import COMPONENT, EXTERNAL_DEVICE, INTEGRATION
from tests.support.ingestion_harness import IngestionQueuePair, IngestionTables, dynamodb_client
from tests.support.provider_ingress_world import ENVIRONMENT, FINGERPRINT
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject

pytestmark = pytest.mark.asyncio

GUARD_SECONDS = 300
SEED = 20261209
INTERVAL = timedelta(seconds=30)
IOT_DEVICE = DeviceIdentity(
    component_id=COMPONENT,
    device_integration_id=INTEGRATION,
    environment=ENVIRONMENT,
    principal_id=FINGERPRINT,
)
HTTPS_DEVICE = DeviceIdentity(external_device_id=EXTERNAL_DEVICE, component_id=COMPONENT)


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
    ingestion_queue_pair: Callable[..., IngestionQueuePair],
    influx_bucket: str,
) -> Iterator[ProviderLocal]:
    influx = InfluxClients()
    with captured_metrics() as metrics:
        world = ProviderLocal(
            tables=ingestion_tables,
            queues=ingestion_queue_pair(max_receive_count=8, visibility_seconds=10),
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
    items = deliveries(config, IOT_DEVICE, EntryPoint.IOT)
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
    assert device_world.drained()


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
    assert device_world.drained()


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
    assert device_world.drained()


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
    assert device_world.drained()


async def test_https_duplicates_are_replayed_by_the_ingress_and_skipped_by_the_worker(
    ingestion_tables: IngestionTables,
    ingestion_queue_pair: Callable[..., IngestionQueuePair],
    influx_bucket: str,
) -> None:
    queues = ingestion_queue_pair(max_receive_count=8, visibility_seconds=30)
    settings = gate_settings(ingestion_tables, queues, influx_bucket)
    await kit_world(ingestion_tables)
    config = scenario(FaultKind.DUPLICATE, 0.5, 1.0, steps=8)
    items = deliveries(config, HTTPS_DEVICE, EntryPoint.HTTPS)
    first_answers: dict[str, dict[str, Any]] = {}

    async with composed_api(settings) as (_runtimes, http):
        for item in items:
            duplicate = FaultKind.DUPLICATE.value in item["faults"]
            if duplicate:
                await asyncio.sleep(0.05)
            response = await http.post(
                INGEST_PATH,
                content=json.dumps(item["body"]),
                headers={**item["headers"], "Authorization": f"Bearer {TOKEN}"},
            )
            assert response.status_code == 202, response.text
            answer = response.json()
            assert answer["replayed"] is duplicate
            if duplicate:
                assert answer == {**first_answers[item["idempotency_key"]], "replayed": True}
            else:
                first_answers[item["idempotency_key"]] = answer

    originals = len(first_answers)
    assert originals == 8 and len(items) > originals
    bodies = drain_bodies(queues.source_url, expected=originals)
    assert len(bodies) == originals
    with captured_metrics() as metrics:
        resend(queues.source_url, bodies)
        async with running_worker(settings, metrics) as worker:
            await worker.wait_handled(originals)
            before = written(influx_bucket)
            resend(queues.source_url, bodies)
            await worker.wait_handled(2 * originals)

    assert written(influx_bucket) == before
    assert len(before) == originals * len(config.metrics)
    assert metrics.total("ingress_messages_total", category="duplicate") == originals
    newest = simulate(config)[-1]
    state = await state_rows(ingestion_tables)
    assert state["component"]["last_observed_sequence"] == newest.sequence
    assert queue_counts(queues.source_url) == (0, 0)
    assert queue_counts(queues.dlq_url) == (0, 0)
