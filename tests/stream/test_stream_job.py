from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_billing import entitlement_snapshot_to_item
from limnopulse_core.domain.billing import BillingStatus
from limnopulse_core.domain.ingestion import IngressFailureCategory
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT
from limnopulse_workers.services.keyed_retry import record_key
from scripts.dev.sensor_sim import (
    DeviceIdentity,
    Fault,
    FaultKind,
    SimulationConfig,
    deliveries,
)
from tests.stream.stream_process import (
    StreamJob,
    completed_checkpoints,
    job_environment,
    newest_checkpoint_number,
    start_job,
    wait_for,
)
from tests.support.ingestion_contract_kits import COMPONENT, INTEGRATION
from tests.support.ingestion_harness import (
    IngestionStream,
    IngestionTables,
    dynamodb_client,
    kinesis_client,
    s3_client,
)
from tests.support.ingestion_probes import points, recent
from tests.support.ingestion_world import dead_letters, ingress_of, seed_provider_world
from tests.support.provider_ingress_world import ENVIRONMENT, FINGERPRINT
from tests.support.suspension_world import standing
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject

STARTUP_SECONDS = 180
PROCESS_SECONDS = 120
CHECKPOINT_SECONDS = 90
RSS_LIMIT_MIB = 1229
INTERVAL = timedelta(seconds=30)
STEPS = 4
IDENTITY = DeviceIdentity(
    component_id=COMPONENT,
    device_integration_id=INTEGRATION,
    environment=ENVIRONMENT,
    principal_id=FINGERPRINT,
)


@dataclass
class World:
    stream: IngestionStream
    archive_bucket: str
    tables: IngestionTables
    influx_bucket: str
    subject: DynamoIngestionSubject
    root: Path

    def environment(self, initial_position: str, **overrides: Any) -> dict[str, str]:
        scratch = self.root / "tmp"
        scratch.mkdir(exist_ok=True)
        environment = job_environment(
            stream_arn=self.stream.arn,
            stream_name=self.stream.name,
            archive_bucket=self.archive_bucket,
            domain_table=self.tables.domain,
            influx_bucket=self.influx_bucket,
            checkpoint_dir=self.root / "checkpoints",
            scratch=scratch,
            initial_position=initial_position,
            **overrides,
        )
        return environment

    def start(self, initial_position: str, name: str, **overrides: Any) -> StreamJob:
        return start_job(self.environment(initial_position, **overrides), self.root / name)

    @property
    def checkpoints(self) -> Path:
        return self.root / "checkpoints"

    def put(self, *bodies: str) -> None:
        for body in bodies:
            partition_key = record_key(body)
            kinesis_client().put_record(
                StreamName=self.stream.name, Data=body.encode("utf-8"), PartitionKey=partition_key
            )

    def written(self) -> int:
        return sum(1 for key in points(self.influx_bucket) if key[0] == OBSERVATION_MEASUREMENT)

    def completion(self, body: str) -> dict[str, Any] | None:
        return self.subject.item(
            self.subject.integrations.keys.ingress_completion(ingress_of(body))
        )

    def completed(self, bodies: Sequence[str]) -> int:
        return sum(self.completion(body) is not None for body in bodies)


@pytest.fixture
def world(
    ingestion_stream: IngestionStream,
    ingestion_bucket: str,
    ingestion_tables: IngestionTables,
    influx_bucket: str,
    tmp_path: Path,
) -> Iterator[World]:
    subject = DynamoIngestionSubject(
        dynamodb_client(), domain_table=ingestion_tables.domain, audit_table=ingestion_tables.audit
    )
    seed_provider_world(subject)
    (tmp_path / "checkpoints").mkdir()
    yield World(
        stream=ingestion_stream,
        archive_bucket=ingestion_bucket,
        tables=ingestion_tables,
        influx_bucket=influx_bucket,
        subject=subject,
        root=tmp_path,
    )


def simulated(first_step: int, steps: int, *, faults: tuple[Fault, ...] = ()) -> list[str]:
    config = SimulationConfig(
        seed=20261219,
        steps=first_step + steps,
        interval=INTERVAL,
        start=recent() - INTERVAL * (first_step + steps),
        faults=faults,
    )
    chosen = deliveries(config, IDENTITY)[first_step : first_step + steps]
    return [json.dumps(item["message"]) for item in chosen]


def healthcheck(scratch: Path) -> int:
    return subprocess.run(
        [sys.executable, "-m", "limnopulse_stream", "healthcheck"],
        env={"TMPDIR": str(scratch), "PATH": ""},
        capture_output=True,
        check=False,
        timeout=60,
    ).returncode


def test_the_job_processes_survives_a_kill_and_resumes_from_the_retained_checkpoint(
    world: World,
) -> None:
    records = simulated(0, STEPS + 3)
    first, during_downtime, sentinel = (
        records[:STEPS],
        records[STEPS : STEPS + 2],
        records[STEPS + 2 :],
    )
    metrics_per_record = 3
    job = world.start("TRIM_HORIZON", "first.log")
    try:
        world.put(*first)
        wait_for(
            lambda: world.completed(first) == len(first) or not job.alive(),
            "the first records to complete",
            timeout=STARTUP_SECONDS,
        )
        assert job.alive(), job.output()[-3000:]
        wait_for(
            lambda: world.written() == len(first) * metrics_per_record,
            "the first points in InfluxDB",
            timeout=PROCESS_SECONDS,
        )
        assert healthcheck(world.root / "tmp") == 0
        rss = job.rss_mib()
        print(f"stream job RSS under the mini-cluster: {rss:.0f} MiB")
        assert 0 < rss < RSS_LIMIT_MIB
        retained = newest_checkpoint_number(world.checkpoints)
        wait_for(
            lambda: newest_checkpoint_number(world.checkpoints) > retained,
            "a checkpoint after the first records",
            timeout=CHECKPOINT_SECONDS,
        )
    finally:
        job.kill()
    snapshot = points(world.influx_bucket)
    assert len(snapshot) == len(first) * metrics_per_record
    assert len(completed_checkpoints(world.checkpoints)) >= 1

    world.put(*during_downtime)
    replayed_copy = first[0]
    restarted = world.start("LATEST", "second.log")
    try:
        wait_for(
            lambda: (
                world.completed(during_downtime) == len(during_downtime) or not restarted.alive()
            ),
            "the records put while the job was down",
            timeout=STARTUP_SECONDS,
        )
        assert restarted.alive(), restarted.output()[-3000:]
        world.put(replayed_copy, *sentinel)
        wait_for(
            lambda: world.completed(sentinel) == 1,
            "the sentinel after the duplicate",
            timeout=PROCESS_SECONDS,
        )
    finally:
        restarted.kill()

    expected = (len(first) + len(during_downtime) + len(sentinel)) * metrics_per_record
    found = points(world.influx_bucket)
    assert len(found) == expected
    assert {key: value for key, value in found.items() if key in snapshot} == snapshot
    assert world.completed([*first, *during_downtime, *sentinel]) == len(first) + 3
    assert dead_letters(s3_client(), world.archive_bucket) == []


def test_a_poison_record_is_dead_lettered_and_the_job_keeps_going(world: World) -> None:
    poison = "not json: poison"
    good = simulated(0, 2)
    job = world.start("TRIM_HORIZON", "poison.log")
    try:
        world.put(poison, *good)
        wait_for(
            lambda: len(dead_letters(s3_client(), world.archive_bucket)) == 1 or not job.alive(),
            "the poison record in the dead letters",
            timeout=STARTUP_SECONDS,
        )
        assert job.alive(), job.output()[-3000:]
        wait_for(
            lambda: world.completed(good) == len(good),
            "the good records after the poison one",
            timeout=PROCESS_SECONDS,
        )
    finally:
        job.stop()

    (letter,) = dead_letters(s3_client(), world.archive_bucket)
    assert letter.body == poison
    assert letter.category is IngressFailureCategory.ENVELOPE_INVALID
    assert world.written() == len(good) * 3


def test_a_stopped_job_exits_cleanly_on_sigterm(world: World) -> None:
    job = world.start("TRIM_HORIZON", "term.log")
    wait_for(
        lambda: healthcheck(world.root / "tmp") == 0 or not job.alive(),
        "the liveness stamp",
        timeout=STARTUP_SECONDS,
    )
    assert job.alive(), job.output()[-3000:]

    assert job.stop() == 0


def test_the_enforcement_setting_reaches_the_function_and_a_return_restores_the_dropped_records(
    world: World,
) -> None:
    records = simulated(0, 4)
    before, stopped = records[:2], records[2:]
    stopped_at = datetime.fromtimestamp(json.loads(stopped[0])["received_at_ms"] / 1000, tz=UTC)

    def stand(status: BillingStatus) -> None:
        world.subject.put(entitlement_snapshot_to_item(standing(status, stopped_at)))

    stand(BillingStatus.SUSPENDED)
    job = world.start("TRIM_HORIZON", "suspension.log", enforcement="enforce")
    try:
        world.put(*stopped, *before)
        wait_for(
            lambda: world.completed(before) == len(before) or not job.alive(),
            "the records received before the stop",
            timeout=STARTUP_SECONDS,
        )
        assert job.alive(), job.output()[-3000:]
        assert world.completed(stopped) == 0
        assert dead_letters(s3_client(), world.archive_bucket) == []

        stand(BillingStatus.ACTIVE)
        world.put(*stopped)
        wait_for(
            lambda: world.completed(stopped) == len(stopped),
            "the replayed records after the return",
            timeout=PROCESS_SECONDS,
        )
    finally:
        job.stop()

    assert world.written() == len(records) * 3
    assert dead_letters(s3_client(), world.archive_bucket) == []


def test_the_duplicate_and_out_of_order_faults_flow_through_the_job(world: World) -> None:
    faults = (Fault(FaultKind.DUPLICATE, 0.5, 1.0), Fault(FaultKind.OUT_OF_ORDER, 0.3, 1.0))
    bodies = simulated(0, 6, faults=faults)
    unique = list({ingress_of(body): body for body in bodies}.values())
    job = world.start("TRIM_HORIZON", "faults.log")
    try:
        world.put(*bodies)
        wait_for(
            lambda: world.completed(unique) == len(unique) or not job.alive(),
            "every distinct record to complete",
            timeout=STARTUP_SECONDS,
        )
        assert job.alive(), job.output()[-3000:]
    finally:
        job.stop()

    assert world.written() == len(unique) * 3
