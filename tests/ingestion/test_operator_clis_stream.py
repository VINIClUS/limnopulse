"""The operator CLIs end to end through `main`, on kinesis-mock, the S3 emulator and DynamoDB Local.

- quarantine -> `replay --apply` -> the record on the stream equals the expected replay envelope
  (D10), keyed by the device integration, and the rows are `replayed` with that id;
- `telemetry_replay dead-letters --apply` puts N dead letters back on the stream with their bodies
  byte for byte and deletes them; a dry run leaves every object where it is;
- `telemetry_replay archive` replays the archived NDJSON objects of a time range and refuses a
  range older than the completion ledger without `--beyond-ledger`.

Skips unless ``RUN_INGESTION_INTEGRATION=1`` (``make verify-ingestion``).
"""

from __future__ import annotations

import asyncio
import gzip
import io
import json
import threading
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from limnopulse_core.domain.ids import replay_ingress_id
from limnopulse_core.domain.ingestion import (
    INGRESS_ENVELOPE_SCHEMA,
    DeadLetter,
    IngressEnvelope,
    IngressFailureCategory,
    IngressFence,
    IngressFenceReason,
    NormalizationVersions,
    QuarantineEntry,
    QuarantineEntryKind,
    QuarantineEntryStatus,
    build_quarantine_entries,
)
from limnopulse_core.domain.telemetry_v2 import SourceObservation
from limnopulse_workers.adapters.dynamodb_quarantine import DynamoQuarantineRepository
from limnopulse_workers.admin import telemetry_quarantine, telemetry_replay
from limnopulse_workers.services.keyed_retry import record_key
from limnopulse_workers.settings import WorkerSettings
from tests.support.ingestion_contract_kits import (
    INGRESS,
    INTEGRATION,
    OBSERVED,
    RECEIVED,
    TENANT,
    envelope,
    source_observation,
)
from tests.support.ingestion_fakes import RecordingTelemetryMetrics
from tests.support.ingestion_harness import (
    IngestionStream,
    IngestionTables,
    dynamodb_client,
    kinesis_client,
    s3_client,
)
from tests.support.ingestion_world import archive_of, dead_letters, stream_records

CLI_TIMEOUT_SECONDS = 120


def _bounded(main: Callable[..., int], argv: list[str], **kwargs: Any) -> int:
    result: list[int] = []
    errors: list[BaseException] = []

    def target() -> None:
        try:
            result.append(main(argv, **kwargs))
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    worker = threading.Thread(target=target, daemon=True)
    worker.start()
    worker.join(CLI_TIMEOUT_SECONDS)
    if worker.is_alive():
        raise AssertionError(f"the CLI did not finish within {CLI_TIMEOUT_SECONDS}s")
    if errors:
        raise errors[0]
    return result[0]


DEAD_LETTER_BODIES = [
    envelope().to_json(),
    "not json, replayed as-is \U0001f600",
    '{ "spacing" : "kept" ,\n "schema":"unknown@9" }',
    envelope(ingress_id="ing_" + "9" * 32, connector_version="fw-2").to_json(),
]


PINNED_VERSIONS = NormalizationVersions(
    catalog_version="catalog@pinned",
    unit_mapping_version="units@pinned",
    quality_policy_version="quality@pinned",
)


def _entries() -> list[QuarantineEntry]:
    message = envelope(
        connector_version="fw-1.2",
        mapping_versions=PINNED_VERSIONS,
        observations=[
            source_observation(observed_at=OBSERVED + timedelta(seconds=index), sequence=index)
            for index in range(3)
        ],
    )
    rows = build_quarantine_entries(
        message,
        fence=IngressFence(
            reason=IngressFenceReason.INTEGRATION_DECOMMISSIONED, account_verified=True
        ),
        now=datetime.now(UTC),
    )
    return [row for row in rows if row.kind == QuarantineEntryKind.FENCED_OBSERVATION]


def _expected_envelope(entries: Sequence[QuarantineEntry]) -> IngressEnvelope:
    first = entries[0]
    ordered = sorted(entries, key=lambda entry: entry.entry_key)
    return IngressEnvelope.model_validate(
        {
            "schema": INGRESS_ENVELOPE_SCHEMA,
            "ingress_id": replay_ingress_id([entry.entry_key for entry in entries]),
            "replay_of": first.ingress_id,
            "tenant_id": first.tenant_id,
            "integration_account_id": first.integration_account_id,
            "provider_key": first.provider_key,
            "external_identity_hash": first.external_identity_hash,
            "device_integration_id": first.device_integration_id,
            "device_id": first.device_id,
            "source_type": first.source_type,
            "connector_version": first.connector_version,
            "received_at": first.received_at,
            "replay": True,
            "mapping_versions": first.mapping_versions,
            "observations": [
                SourceObservation.model_validate_json(entry.source_observation_json or "")
                for entry in ordered
            ],
        }
    )


def _settings(
    stream: IngestionStream, bucket: str, tables: IngestionTables | None = None
) -> WorkerSettings:
    values: dict[str, Any] = {
        "telemetry_stream_name": stream.name,
        "kinesis_endpoint_url": kinesis_client().meta.endpoint_url,
        "s3_endpoint_url": s3_client().meta.endpoint_url,
        "telemetry_archive_bucket": bucket,
    }
    if tables is not None:
        values["dynamodb_domain_table"] = tables.domain
    return WorkerSettings(_env_file=None, **values)


def _replay(settings: WorkerSettings, *argv: str) -> tuple[int, list[dict[str, Any]], list[str]]:
    out, err = io.StringIO(), io.StringIO()
    code = _bounded(
        telemetry_replay.main,
        list(argv),
        settings=settings,
        s3_client=s3_client(),
        kinesis_client=kinesis_client(),
        out=out,
        err=err,
    )
    return (
        code,
        [json.loads(line) for line in out.getvalue().splitlines()],
        err.getvalue().splitlines(),
    )


def _letter(body: str, category: IngressFailureCategory, minute: int) -> DeadLetter:
    return DeadLetter(
        body=body,
        category=category,
        attempt=3,
        dead_lettered_at=RECEIVED + timedelta(minutes=minute),
    )


def _put_dead_letters(bucket: str, letters: Sequence[DeadLetter]) -> None:
    for letter in letters:
        asyncio.run(archive_of(s3_client(), bucket).put_dead_letter(letter))


def test_quarantine_replay_puts_the_expected_envelope_on_the_stream(
    ingestion_tables: IngestionTables, ingestion_stream: IngestionStream, ingestion_bucket: str
) -> None:
    dynamodb = dynamodb_client()
    repository = DynamoQuarantineRepository(ingestion_tables.domain, dynamodb)
    entries = _entries()
    asyncio.run(repository.put_quarantine_entries(entries))
    keys = [entry.entry_key for entry in entries]
    metrics = RecordingTelemetryMetrics()
    settings = _settings(ingestion_stream, ingestion_bucket, ingestion_tables)

    def replay(*extra: str, out: io.StringIO | None = None) -> int:
        return _bounded(
            telemetry_quarantine.main,
            ["replay", "--tenant", TENANT, "--entry", *keys, *extra],
            settings=settings,
            dynamodb_client=dynamodb,
            kinesis_client=kinesis_client(),
            metrics=metrics,
            out=out or io.StringIO(),
            err=io.StringIO(),
        )

    assert replay() == 0
    assert stream_records(kinesis_client(), ingestion_stream.name, wait=0) == []

    out = io.StringIO()
    code = replay("--apply", out=out)

    assert code == 0, out.getvalue()
    ((partition_key, body),) = stream_records(kinesis_client(), ingestion_stream.name, expected=1)
    sent = IngressEnvelope.model_validate_json(body)
    assert sent == _expected_envelope(entries)
    assert partition_key == record_key(body) == INTEGRATION
    assert sent.ingress_id != INGRESS and sent.replay_of == INGRESS and sent.replay is True
    assert sent.received_at == RECEIVED
    assert json.loads(body)["mapping_versions"] == PINNED_VERSIONS.model_dump()
    for entry in entries:
        row = asyncio.run(repository.get_quarantine_entry(TENANT, entry.entry_key))
        assert row is not None
        assert row.status == QuarantineEntryStatus.REPLAYED
        assert row.replayed_ingress_id == sent.ingress_id
    replayed = sum(
        record["value"] for record in metrics.records if record["labels"] == {"result": "replayed"}
    )
    assert replayed == 3

    assert replay("--apply") == 3
    assert len(stream_records(kinesis_client(), ingestion_stream.name, expected=1)) == 1


def test_dead_letter_replay_moves_every_letter_back_onto_the_stream_with_its_body(
    ingestion_stream: IngestionStream, ingestion_bucket: str
) -> None:
    letters = [
        _letter(body, category, index)
        for index, (body, category) in enumerate(
            zip(
                DEAD_LETTER_BODIES,
                (
                    IngressFailureCategory.ENVELOPE_INVALID,
                    IngressFailureCategory.WRITE_RETRYABLE,
                    IngressFailureCategory.ENVELOPE_INVALID,
                    IngressFailureCategory.CONTRACT_VIOLATION,
                ),
                strict=True,
            )
        )
    ]
    _put_dead_letters(ingestion_bucket, letters)
    settings = _settings(ingestion_stream, ingestion_bucket)

    code, lines, _ = _replay(settings, "dead-letters")
    assert code == 0
    assert lines[-1] == {
        "command": "dead-letters",
        "apply": False,
        "replayed": 0,
        "planned": 4,
        "skipped": 0,
        "failed": 0,
    }
    assert len(dead_letters(s3_client(), ingestion_bucket)) == 4
    assert stream_records(kinesis_client(), ingestion_stream.name, wait=0) == []

    code, lines, _ = _replay(settings, "dead-letters", "--category", "write_retryable", "--apply")
    assert code == 0
    assert (lines[-1]["replayed"], lines[-1]["skipped"]) == (1, 3)
    assert [
        item.body for item in stream_records(kinesis_client(), ingestion_stream.name, expected=1)
    ] == [DEAD_LETTER_BODIES[1]]
    assert len(dead_letters(s3_client(), ingestion_bucket)) == 3

    code, lines, err = _replay(settings, "dead-letters", "--apply")
    assert code == 0, lines
    assert (lines[-1]["replayed"], lines[-1]["failed"]) == (3, 0)
    assert dead_letters(s3_client(), ingestion_bucket) == []
    moved = stream_records(kinesis_client(), ingestion_stream.name, expected=4)
    assert sorted(item.body for item in moved) == sorted(DEAD_LETTER_BODIES)
    assert all(item.partition_key == record_key(item.body) for item in moved)
    assert sum(json.loads(line)["labels"] == {"result": "replayed"} for line in err) == 3


def _archive_object(bucket: str, hour: datetime, bodies: Sequence[str]) -> None:
    key = f"raw/{hour:%Y/%m/%d/%H}/telemetry-archive-0-{hour:%Y-%m-%d-%H}-0001.gz"
    s3_client().put_object(
        Bucket=bucket,
        Key=key,
        Body=gzip.compress("".join(f"{body}\n" for body in bodies).encode("utf-8")),
    )


def test_archive_replay_puts_the_records_of_the_range_on_the_stream(
    ingestion_stream: IngestionStream, ingestion_bucket: str
) -> None:
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    inside = [envelope().to_json(), envelope(ingress_id="ing_" + "8" * 32).to_json()]
    outside = [envelope(ingress_id="ing_" + "7" * 32).to_json()]
    _archive_object(ingestion_bucket, hour, inside)
    _archive_object(ingestion_bucket, hour + timedelta(hours=1), outside)
    settings = _settings(ingestion_stream, ingestion_bucket)
    window = ["--from", hour.isoformat(), "--to", (hour + timedelta(hours=1)).isoformat()]

    code, lines, _ = _replay(settings, "archive", *window)
    assert code == 0 and lines[-1]["planned"] == 2 and lines[-1]["replayed"] == 0
    assert stream_records(kinesis_client(), ingestion_stream.name, wait=0) == []

    code, lines, _ = _replay(settings, "archive", *window, "--apply")
    assert code == 0 and lines[-1]["replayed"] == 2
    moved = stream_records(kinesis_client(), ingestion_stream.name, expected=2)
    assert sorted(item.body for item in moved) == sorted(inside)


def test_archive_replay_beyond_the_ledger_needs_an_explicit_flag(
    ingestion_stream: IngestionStream, ingestion_bucket: str
) -> None:
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(days=40)
    body = envelope().to_json()
    _archive_object(ingestion_bucket, hour, [body])
    settings = _settings(ingestion_stream, ingestion_bucket)
    window = ["--from", hour.isoformat(), "--to", (hour + timedelta(hours=1)).isoformat()]

    code, lines, _ = _replay(settings, "archive", *window, "--apply")
    assert code == 1 and lines == [{"error": "beyond_ledger"}]
    assert stream_records(kinesis_client(), ingestion_stream.name, wait=0) == []

    code, lines, _ = _replay(settings, "archive", *window, "--beyond-ledger", "--apply")
    assert code == 0 and lines[-1]["replayed"] == 1
    assert [
        item.body for item in stream_records(kinesis_client(), ingestion_stream.name, expected=1)
    ] == [body]
