import argparse
import asyncio
import hashlib
import json
import sys
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any, NoReturn, TextIO

import boto3
from pydantic import ValidationError

from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.adapters.kinesis_ingestion import KinesisIngressStream
from limnopulse_core.adapters.s3_telemetry_archive import S3TelemetryArchive
from limnopulse_core.core.errors import IngressRecordTooLarge, IngressStreamError
from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    IngressFailureCategory,
    require_metric_labels,
)
from limnopulse_core.repositories.ingestion import IngressRecordProducer, TelemetryArchive
from limnopulse_workers.services.keyed_retry import record_key
from limnopulse_workers.settings import (
    WorkerSettings,
    invalid_setting_names,
    kinesis_client_kwargs,
    s3_client_kwargs,
)

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_PARTIAL = 3
REPLAYED_METRIC = "ingress_replayed_total"
_CATEGORIES = tuple(category.value for category in IngressFailureCategory)

Clock = Callable[[], datetime]


class _UsageError(Exception):
    pass


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise _UsageError


def _aware(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise ValueError
    return value


def _parser() -> _ArgumentParser:
    parser = _ArgumentParser(prog="telemetry_replay", description="Telemetry stream replay.")
    commands = parser.add_subparsers(dest="command", required=True)
    archive = commands.add_parser("archive", help="replay archived records (dry run by default)")
    archive.add_argument("--from", dest="start", type=_aware, required=True)
    archive.add_argument("--to", dest="end", type=_aware, required=True)
    archive.add_argument("--apply", action="store_true")
    archive.add_argument("--beyond-ledger", action="store_true")
    letters = commands.add_parser("dead-letters", help="replay dead letters (dry run by default)")
    letters.add_argument("--category", choices=_CATEGORIES)
    letters.add_argument("--apply", action="store_true")
    return parser


def _emit(out: TextIO, payload: dict[str, Any]) -> None:
    out.write(json.dumps(payload, separators=(",", ":")) + "\n")


class _Tally:
    def __init__(self, command: str, apply: bool, out: TextIO, metrics: Any) -> None:
        self.command = command
        self.apply = apply
        self.out = out
        self.metrics = metrics
        self.counts = dict.fromkeys(("replayed", "planned", "skipped", "failed"), 0)

    def record(self, result: str, **fields: Any) -> None:
        self.counts[result] += 1
        _emit(self.out, {"result": result, **fields})
        if self.apply and result in ("replayed", "skipped", "failed"):
            require_metric_labels(REPLAYED_METRIC, {"result": result})
            self.metrics.increment(REPLAYED_METRIC, result=result)

    def finish(self) -> int:
        _emit(self.out, {"command": self.command, "apply": self.apply, **self.counts})
        if self.apply and self.counts["failed"]:
            return EXIT_PARTIAL
        return EXIT_OK


class JsonLinesMetrics:
    def __init__(self, stream: TextIO) -> None:
        self._stream = stream

    def increment(self, name: str, value: int = 1, **labels: str) -> None:
        self._stream.write(json.dumps({"metric": name, "value": value, "labels": labels}) + "\n")
        self._stream.flush()


async def _put(producer: IngressRecordProducer, body: str) -> bool:
    try:
        await producer.put(body, partition_key=record_key(body))
    except (IngressStreamError, IngressRecordTooLarge):
        return False
    return True


async def _archive(
    args: argparse.Namespace,
    archive: TelemetryArchive,
    producer: IngressRecordProducer | None,
    tally: _Tally,
    clock: Clock,
) -> int:
    if args.end <= args.start:
        _emit(tally.out, {"error": "empty_range"})
        return EXIT_ERROR
    if args.start < clock() - INGRESS_COMPLETION_TTL and not args.beyond_ledger:
        _emit(tally.out, {"error": "beyond_ledger"})
        return EXIT_ERROR
    async for body in archive.archived_bodies(start=args.start, end=args.end):
        digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
        if not args.apply or producer is None:
            tally.record("planned", record=digest, key=record_key(body))
        elif await _put(producer, body):
            tally.record("replayed", record=digest)
        else:
            tally.record("failed", record=digest, reason="put_failed")
    return tally.finish()


async def _dead_letters(
    args: argparse.Namespace,
    archive: TelemetryArchive,
    producer: IngressRecordProducer | None,
    tally: _Tally,
) -> int:
    async for letter in archive.dead_letters():
        if args.category and letter.category.value != args.category:
            tally.record("skipped", record=letter.key, reason="category")
            continue
        fields = {"record": letter.key, "category": letter.category.value}
        if not args.apply or producer is None:
            tally.record("planned", **fields)
        elif await _put(producer, letter.body):
            await archive.delete_dead_letter(letter)
            tally.record("replayed", **fields)
        else:
            tally.record("failed", reason="put_failed", **fields)
    return tally.finish()


async def run(
    argv: Sequence[str],
    *,
    archive: TelemetryArchive,
    producer: IngressRecordProducer | None,
    metrics: Any,
    out: TextIO,
    clock: Clock = utc_now,
) -> int:
    try:
        args = _parser().parse_args(list(argv))
    except _UsageError:
        _emit(out, {"error": "usage"})
        return EXIT_ERROR
    if args.apply and producer is None:
        _emit(out, {"error": "stream_not_configured"})
        return EXIT_ERROR
    tally = _Tally(args.command, args.apply, out, metrics)
    try:
        if args.command == "archive":
            return await _archive(args, archive, producer, tally, clock)
        return await _dead_letters(args, archive, producer, tally)
    except Exception:
        _emit(out, {"error": "unexpected"})
        return EXIT_ERROR


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: WorkerSettings | None = None,
    s3_client: Any = None,
    kinesis_client: Any = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
    clock: Clock | None = None,
) -> int:
    out = out or sys.stdout
    err = err or sys.stderr
    try:
        settings = settings or WorkerSettings()
    except ValidationError as error:
        _emit(out, {"error": "settings"})
        _emit(err, {"invalid_settings": invalid_setting_names(error)})
        return EXIT_ERROR
    if not settings.telemetry_archive_bucket:
        _emit(out, {"error": "settings"})
        return EXIT_ERROR
    archive = S3TelemetryArchive(
        client=s3_client or boto3.client("s3", **s3_client_kwargs(settings)),
        bucket=settings.telemetry_archive_bucket,
        archive_prefix=settings.telemetry_archive_prefix,
        dead_letter_prefix=settings.telemetry_dead_letter_prefix,
    )
    producer: IngressRecordProducer | None = None
    if settings.telemetry_stream_name:
        producer = KinesisIngressStream(
            client=kinesis_client or boto3.client("kinesis", **kinesis_client_kwargs(settings)),
            stream_name=settings.telemetry_stream_name,
        )
    return asyncio.run(
        run(
            sys.argv[1:] if argv is None else argv,
            archive=archive,
            producer=producer,
            metrics=JsonLinesMetrics(err),
            out=out,
            clock=clock or utc_now,
        )
    )


if __name__ == "__main__":
    sys.exit(main())
