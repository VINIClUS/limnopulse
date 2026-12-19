import gzip
import hashlib
import io
import json
from datetime import timedelta
from typing import Any

import pytest

from limnopulse_core.core.errors import IngressRecordTooLarge, IngressStreamError
from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    DeadLetter,
    IngressFailureCategory,
)
from limnopulse_workers.admin import telemetry_replay
from limnopulse_workers.services.keyed_retry import INVALID_RECORD_KEY
from limnopulse_workers.settings import WorkerSettings
from tests.support.ingestion_contract_kits import INTEGRATION, RECEIVED
from tests.support.ingestion_fakes import (
    FakeIngressStream,
    FakeTelemetryArchive,
    Faults,
    RecordingTelemetryMetrics,
)

NOW = RECEIVED + timedelta(days=1)
HOUR = RECEIVED.replace(minute=0)
FROM = (HOUR - timedelta(hours=1)).isoformat()
TO = (HOUR + timedelta(hours=3)).isoformat()
SENTINEL = "SENTINEL-replay-must-not-leak"
OTHER_INTEGRATION = "di_" + "7" * 32
Category = IngressFailureCategory


def body_of(integration: str, number: int) -> str:
    return json.dumps({"device_integration_id": integration, "n": number})


def digest(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def letter(body: str, category: Category = Category.WRITE_PERMANENT) -> DeadLetter:
    return DeadLetter(body=body, category=category, attempt=8, dead_lettered_at=RECEIVED)


class Harness:
    def __init__(self) -> None:
        self.faults = Faults()
        self.archive = FakeTelemetryArchive(self.faults)
        self.stream = FakeIngressStream(self.faults)
        self.metrics = RecordingTelemetryMetrics()
        self.out = io.StringIO()
        self.events: list[str] = []

    def seed_archive(self, *bodies: str, hours: int = 0) -> None:
        for body in bodies:
            self.archive.seed_archived(HOUR + timedelta(hours=hours, minutes=5), body)

    async def seed_letters(self, *letters: DeadLetter) -> None:
        for item in letters:
            await self.archive.put_dead_letter(item)

    async def run(self, *argv: str, producer: Any = "stream") -> int:
        self.out = io.StringIO()
        return await telemetry_replay.run(
            list(argv),
            archive=self.archive,
            producer=self.stream if producer == "stream" else producer,
            metrics=self.metrics,
            out=self.out,
            clock=lambda: NOW,
        )

    def lines(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.out.getvalue().splitlines() if line.strip()]

    def results(self) -> list[dict[str, Any]]:
        return [line for line in self.lines() if "result" in line]

    def summary(self) -> dict[str, Any]:
        (summary,) = [line for line in self.lines() if "command" in line]
        return summary

    def counted(self, result: str) -> int:
        return sum(
            record["value"]
            for record in self.metrics.records
            if record["metric"] == "ingress_replayed_total"
            and record["labels"] == {"result": result}
        )


@pytest.fixture
def harness() -> Harness:
    return Harness()


@pytest.mark.asyncio
async def test_an_archive_dry_run_plans_every_record_and_touches_nothing(
    harness: Harness,
) -> None:
    first, second = body_of(INTEGRATION, 1), "not json"
    harness.seed_archive(first, second)

    code = await harness.run("archive", "--from", FROM, "--to", TO)

    assert code == telemetry_replay.EXIT_OK
    assert harness.results() == [
        {"result": "planned", "record": digest(first), "key": INTEGRATION},
        {"result": "planned", "record": digest(second), "key": INVALID_RECORD_KEY},
    ]
    assert harness.summary() == {
        "command": "archive",
        "apply": False,
        "replayed": 0,
        "planned": 2,
        "skipped": 0,
        "failed": 0,
    }
    assert harness.stream.records == []
    assert harness.metrics.records == []


@pytest.mark.asyncio
async def test_an_archive_apply_puts_each_body_unchanged_under_its_record_key(
    harness: Harness,
) -> None:
    first, second, third = body_of(INTEGRATION, 1), body_of(OTHER_INTEGRATION, 2), "not json"
    harness.seed_archive(first, second, third)

    code = await harness.run("archive", "--from", FROM, "--to", TO, "--apply")

    assert code == telemetry_replay.EXIT_OK
    assert harness.stream.produced() == [
        (first, INTEGRATION),
        (second, OTHER_INTEGRATION),
        (third, INVALID_RECORD_KEY),
    ]
    assert [line["result"] for line in harness.results()] == ["replayed"] * 3
    assert harness.summary()["replayed"] == 3 and harness.summary()["apply"] is True
    assert harness.counted("replayed") == 3


@pytest.mark.asyncio
async def test_an_archive_replay_reads_only_the_requested_hours(harness: Harness) -> None:
    inside = body_of(INTEGRATION, 1)
    harness.seed_archive(inside, hours=1)
    harness.seed_archive(body_of(INTEGRATION, 2), hours=-5)
    harness.seed_archive(body_of(INTEGRATION, 3), hours=9)

    await harness.run("archive", "--from", FROM, "--to", TO, "--apply")

    assert harness.stream.produced() == [(inside, INTEGRATION)]


@pytest.mark.parametrize("end", [FROM, (HOUR - timedelta(hours=2)).isoformat()])
@pytest.mark.asyncio
async def test_an_empty_archive_range_is_refused(harness: Harness, end: str) -> None:
    harness.seed_archive(body_of(INTEGRATION, 1))

    code = await harness.run("archive", "--from", FROM, "--to", end, "--apply")

    assert code == telemetry_replay.EXIT_ERROR
    assert harness.lines() == [{"error": "empty_range"}]
    assert harness.stream.records == []


@pytest.mark.asyncio
async def test_a_range_older_than_the_ledger_needs_beyond_ledger(harness: Harness) -> None:
    old = NOW - INGRESS_COMPLETION_TTL - timedelta(seconds=1)
    end = (old + timedelta(hours=2)).isoformat()
    harness.archive.seed_archived(old, body_of(INTEGRATION, 1))

    refused = await harness.run("archive", "--from", old.isoformat(), "--to", end, "--apply")

    assert refused == telemetry_replay.EXIT_ERROR
    assert harness.lines() == [{"error": "beyond_ledger"}]
    assert harness.stream.records == []

    allowed = await harness.run(
        "archive", "--from", old.isoformat(), "--to", end, "--apply", "--beyond-ledger"
    )

    assert allowed == telemetry_replay.EXIT_OK
    assert len(harness.stream.records) == 1


@pytest.mark.asyncio
async def test_a_range_exactly_at_the_ledger_edge_needs_no_override(harness: Harness) -> None:
    edge = NOW - INGRESS_COMPLETION_TTL
    end = (edge + timedelta(hours=1)).isoformat()

    code = await harness.run("archive", "--from", edge.isoformat(), "--to", end)

    assert code == telemetry_replay.EXIT_OK


@pytest.mark.asyncio
async def test_a_replay_that_finds_nothing_succeeds_with_an_empty_summary(
    harness: Harness,
) -> None:
    assert await harness.run("archive", "--from", FROM, "--to", TO, "--apply") == 0
    assert harness.results() == []
    assert harness.summary() == {
        "command": "archive",
        "apply": True,
        "replayed": 0,
        "planned": 0,
        "skipped": 0,
        "failed": 0,
    }


@pytest.mark.asyncio
async def test_a_dead_letter_dry_run_lists_and_keeps_every_letter(harness: Harness) -> None:
    kept = letter(body_of(INTEGRATION, 1), Category.ENVELOPE_INVALID)
    await harness.seed_letters(kept)

    code = await harness.run("dead-letters")

    assert code == telemetry_replay.EXIT_OK
    assert harness.results() == [
        {"result": "planned", "record": kept.key, "category": "envelope_invalid"}
    ]
    assert harness.archive.letters == {kept.key: kept}
    assert harness.stream.records == []


@pytest.mark.asyncio
async def test_a_dead_letter_apply_puts_then_deletes_the_letter(harness: Harness) -> None:
    letters = [letter(body_of(INTEGRATION, number)) for number in range(3)]
    await harness.seed_letters(*letters)
    order: list[str] = []
    put, delete = harness.stream.put, harness.archive.delete_dead_letter

    async def spy_put(body: str, *, partition_key: str) -> str:
        order.append("put")
        return await put(body, partition_key=partition_key)

    async def spy_delete(item: DeadLetter) -> None:
        order.append("delete")
        await delete(item)

    harness.stream.put = spy_put  # type: ignore[method-assign]
    harness.archive.delete_dead_letter = spy_delete  # type: ignore[method-assign]

    code = await harness.run("dead-letters", "--apply")

    assert code == telemetry_replay.EXIT_OK
    assert order == ["put", "delete"] * 3
    assert sorted(harness.stream.produced()) == sorted((item.body, INTEGRATION) for item in letters)
    assert harness.archive.letters == {}
    assert harness.summary()["replayed"] == 3
    assert harness.counted("replayed") == 3


@pytest.mark.asyncio
async def test_the_category_filter_replays_only_that_category(harness: Harness) -> None:
    wanted = letter(body_of(INTEGRATION, 1), Category.WRITE_PERMANENT)
    other = letter(body_of(INTEGRATION, 2), Category.ENVELOPE_INVALID)
    await harness.seed_letters(wanted, other)

    code = await harness.run("dead-letters", "--category", "write_permanent", "--apply")

    assert code == telemetry_replay.EXIT_OK
    assert harness.stream.produced() == [(wanted.body, INTEGRATION)]
    assert harness.archive.letters == {other.key: other}
    results = {line["record"]: line for line in harness.results()}
    assert results[wanted.key]["result"] == "replayed"
    assert results[other.key] == {"result": "skipped", "record": other.key, "reason": "category"}
    assert (harness.counted("replayed"), harness.counted("skipped")) == (1, 1)


@pytest.mark.asyncio
async def test_a_filtered_dead_letter_dry_run_counts_nothing(harness: Harness) -> None:
    wanted = letter(body_of(INTEGRATION, 1), Category.WRITE_PERMANENT)
    other = letter(body_of(INTEGRATION, 2), Category.ENVELOPE_INVALID)
    await harness.seed_letters(wanted, other)

    code = await harness.run("dead-letters", "--category", "write_permanent")

    assert code == telemetry_replay.EXIT_OK
    assert [line["result"] for line in harness.results()].count("skipped") == 1
    assert harness.metrics.records == []
    assert harness.archive.letters == {wanted.key: wanted, other.key: other}


@pytest.mark.parametrize(
    "error", [IngressStreamError("down", retryable=True), IngressRecordTooLarge("big")]
)
@pytest.mark.asyncio
async def test_a_failed_put_keeps_the_letter_counts_a_failure_and_exits_3(
    harness: Harness, error: Exception
) -> None:
    failing = letter(body_of(INTEGRATION, 1))
    fine = letter(body_of(OTHER_INTEGRATION, 2))
    await harness.seed_letters(failing, fine)
    harness.faults.fail_next("put", error)

    code = await harness.run("dead-letters", "--apply")

    assert code == telemetry_replay.EXIT_PARTIAL == 3
    summary = harness.summary()
    assert (summary["replayed"], summary["failed"]) == (1, 1)
    assert len(harness.archive.letters) == 1
    (remaining,) = harness.archive.letters.values()
    failed = [line for line in harness.results() if line["result"] == "failed"]
    assert failed == [
        {
            "result": "failed",
            "reason": "put_failed",
            "record": remaining.key,
            "category": remaining.category.value,
        }
    ]
    assert (harness.counted("replayed"), harness.counted("failed")) == (1, 1)


@pytest.mark.asyncio
async def test_an_archive_put_failure_exits_3_and_the_replay_goes_on(harness: Harness) -> None:
    first, second = body_of(INTEGRATION, 1), body_of(INTEGRATION, 2)
    harness.seed_archive(first, second)
    harness.faults.fail_next("put", IngressStreamError("down", retryable=True))

    code = await harness.run("archive", "--from", FROM, "--to", TO, "--apply")

    assert code == telemetry_replay.EXIT_PARTIAL
    assert harness.stream.produced() == [(second, INTEGRATION)]
    assert harness.results()[0] == {
        "result": "failed",
        "record": digest(first),
        "reason": "put_failed",
    }


@pytest.mark.asyncio
async def test_a_dry_run_never_reports_a_partial_exit(harness: Harness) -> None:
    await harness.seed_letters(letter(body_of(INTEGRATION, 1)))

    assert await harness.run("dead-letters") == telemetry_replay.EXIT_OK


@pytest.mark.asyncio
async def test_apply_without_a_stream_is_refused_before_anything_runs(harness: Harness) -> None:
    await harness.seed_letters(letter(body_of(INTEGRATION, 1)))

    code = await harness.run("dead-letters", "--apply", producer=None)

    assert code == telemetry_replay.EXIT_ERROR
    assert harness.lines() == [{"error": "stream_not_configured"}]
    assert len(harness.archive.letters) == 1


@pytest.mark.asyncio
async def test_a_dry_run_works_without_a_stream(harness: Harness) -> None:
    await harness.seed_letters(letter(body_of(INTEGRATION, 1)))

    code = await harness.run("dead-letters", producer=None)

    assert code == telemetry_replay.EXIT_OK
    assert harness.summary()["planned"] == 1


@pytest.mark.asyncio
async def test_a_failed_delete_after_a_put_aborts_as_unexpected_without_leaking(
    harness: Harness,
) -> None:
    await harness.seed_letters(letter(body_of(INTEGRATION, 1)))
    harness.faults.fail_next("delete_dead_letter", RuntimeError(SENTINEL))

    code = await harness.run("dead-letters", "--apply")

    assert code == telemetry_replay.EXIT_ERROR
    assert harness.lines()[-1] == {"error": "unexpected"}
    assert SENTINEL not in harness.out.getvalue()
    assert len(harness.stream.records) == 1


@pytest.mark.asyncio
async def test_an_archive_read_failure_is_reported_as_a_category_only(harness: Harness) -> None:
    harness.faults.fail_next("archived_bodies", RuntimeError(SENTINEL))

    code = await harness.run("archive", "--from", FROM, "--to", TO)

    assert code == telemetry_replay.EXIT_ERROR
    assert harness.lines() == [{"error": "unexpected"}]


@pytest.mark.parametrize(
    "argv",
    [
        (),
        ("archive",),
        ("archive", "--from", FROM),
        ("archive", "--from", "2026-10-30T11:00:00", "--to", "2026-10-30T12:00:00"),
        ("archive", "--from", SENTINEL, "--to", TO),
        ("dead-letters", "--category", SENTINEL),
        ("dead-letters", "--unknown"),
        (SENTINEL,),
    ],
)
@pytest.mark.asyncio
async def test_usage_errors_exit_1_without_echoing_the_arguments(
    harness: Harness, argv: tuple[str, ...]
) -> None:
    code = await harness.run(*argv)

    assert code == telemetry_replay.EXIT_ERROR
    assert harness.lines() == [{"error": "usage"}]
    assert SENTINEL not in harness.out.getvalue()


class StubS3:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = dict(objects)
        self.deleted: list[str] = []

    def get_paginator(self, operation: str) -> Any:
        client = self

        class Paginator:
            def paginate(self, *, Prefix: str, **_: Any) -> list[dict[str, Any]]:
                keys = sorted(key for key in client.objects if key.startswith(Prefix))
                return [{"Contents": [{"Key": key} for key in keys]}] if keys else [{}]

        return Paginator()

    def get_object(self, *, Key: str, **_: Any) -> dict[str, Any]:
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, *, Key: str, Body: bytes, **_: Any) -> None:
        self.objects[Key] = Body

    def delete_object(self, *, Key: str, **_: Any) -> None:
        self.deleted.append(Key)
        self.objects.pop(Key, None)


class StubKinesis:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_record(self, **kwargs: Any) -> dict[str, str]:
        self.puts.append(kwargs)
        return {"SequenceNumber": f"{len(self.puts):056d}"}


def settings(**overrides: Any) -> WorkerSettings:
    values: dict[str, Any] = {
        "telemetry_archive_bucket": "lp-archive",
        "telemetry_stream_name": "lp-stream",
    }
    values.update(overrides)
    return WorkerSettings(_env_file=None, **values)


def run_main(*argv: str, **kwargs: Any) -> tuple[int, list[dict[str, Any]], str]:
    out, err = io.StringIO(), io.StringIO()
    code = telemetry_replay.main(list(argv), out=out, err=err, clock=lambda: NOW, **kwargs)
    return code, [json.loads(line) for line in out.getvalue().splitlines()], err.getvalue()


def test_main_replays_gzip_archive_objects_through_the_composed_adapters() -> None:
    first, second = body_of(INTEGRATION, 1), body_of(OTHER_INTEGRATION, 2)
    prefix = f"raw/{HOUR:%Y/%m/%d/%H}/"
    s3 = StubS3(
        {
            f"{prefix}part-0.gz": gzip.compress(f"{first}\n{second}\n".encode()),
            f"raw/{HOUR - timedelta(hours=9):%Y/%m/%d/%H}/old": b"ignored\n",
        }
    )
    kinesis = StubKinesis()

    code, lines, err = run_main(
        "archive", "--from", FROM, "--to", TO, "--apply",
        settings=settings(), s3_client=s3, kinesis_client=kinesis,
    )  # fmt: skip

    assert code == 0
    assert [(put["StreamName"], put["PartitionKey"]) for put in kinesis.puts] == [
        ("lp-stream", INTEGRATION),
        ("lp-stream", OTHER_INTEGRATION),
    ]
    assert [put["Data"].decode() for put in kinesis.puts] == [first, second]
    assert lines[-1]["replayed"] == 2
    metrics = [json.loads(line) for line in err.splitlines()]
    assert (
        metrics
        == [{"metric": "ingress_replayed_total", "value": 1, "labels": {"result": "replayed"}}] * 2
    )


def test_main_replays_and_deletes_dead_letters_in_s3() -> None:
    item = letter(body_of(INTEGRATION, 1))
    key = f"deadletter/{item.key}.json"
    s3 = StubS3({key: item.model_dump_json().encode()})
    kinesis = StubKinesis()

    code, lines, _ = run_main(
        "dead-letters", "--apply", settings=settings(), s3_client=s3, kinesis_client=kinesis
    )

    assert code == 0
    assert s3.deleted == [key] and s3.objects == {}
    assert [put["Data"].decode() for put in kinesis.puts] == [item.body]
    assert lines[-1]["replayed"] == 1


def test_main_without_the_archive_bucket_reports_a_settings_error() -> None:
    code, lines, _ = run_main("dead-letters", settings=settings(telemetry_archive_bucket=""))

    assert code == telemetry_replay.EXIT_ERROR
    assert lines == [{"error": "settings"}]


def test_main_with_invalid_settings_reports_a_settings_error_without_the_value(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_ATTEMPTS", SENTINEL)
    out, err = io.StringIO(), io.StringIO()

    code = telemetry_replay.main(["dead-letters"], out=out, err=err)

    assert code == telemetry_replay.EXIT_ERROR
    assert json.loads(out.getvalue()) == {"error": "settings"}
    assert SENTINEL not in out.getvalue() + err.getvalue()


def test_main_apply_without_a_stream_name_is_refused() -> None:
    code, lines, _ = run_main(
        "dead-letters", "--apply", settings=settings(telemetry_stream_name=""), s3_client=StubS3({})
    )

    assert code == telemetry_replay.EXIT_ERROR
    assert lines == [{"error": "stream_not_configured"}]


def test_main_builds_its_own_clients_from_the_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[dict[str, Any]] = []
    s3, kinesis = StubS3({}), StubKinesis()

    def client(service: str, **kwargs: Any) -> Any:
        built.append({"service": service, **kwargs})
        return s3 if service == "s3" else kinesis

    monkeypatch.setattr(telemetry_replay.boto3, "client", client)

    code, _, _ = run_main(
        "dead-letters",
        settings=settings(
            aws_region="sa-east-1",
            s3_endpoint_url="http://s3.local:4566",
            kinesis_endpoint_url="http://kinesis.local:4566",
        ),
    )

    assert code == 0
    by_service = {item["service"]: item for item in built}
    assert by_service["s3"]["region_name"] == "sa-east-1"
    assert by_service["s3"]["endpoint_url"] == "http://s3.local:4566"
    assert by_service["kinesis"]["endpoint_url"] == "http://kinesis.local:4566"
