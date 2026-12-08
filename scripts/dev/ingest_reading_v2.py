import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, NoReturn, Required, TypedDict

import boto3
from influxdb_client.client.influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS
from pydantic import Field, TypeAdapter, ValidationError

from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.domain.telemetry_v2 import (
    SourceObservation,
    SourceType,
    TelemetryDatetime,
    TrustedSourceContext,
)
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome, TelemetryPipeline
from limnopulse_workers.settings import WorkerSettings

MAX_BATCH_BYTES = 1024 * 1024
INTEGRATION_TYPE = "https_direct"
BATCH_KEYS = frozenset({"observations"})
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_QUARANTINED = 2

_TIMESTAMP = TypeAdapter(TelemetryDatetime)
_OBSERVATIONS: TypeAdapter[list[SourceObservation]] = TypeAdapter(
    Annotated[list[SourceObservation], Field(min_length=1)]
)


class _UsageError(Exception):
    pass


class _ArgumentParser(argparse.ArgumentParser):
    """Usage errors exit 1, never argparse's default 2 (which means quarantined here)."""

    def error(self, message: str) -> NoReturn:
        # argparse echoes unrecognized argv tokens, which may be a pasted secret.
        if message.startswith("unrecognized arguments"):
            message = "unrecognized arguments (see --help)"
        raise _UsageError(message)


def build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(
        description=(
            "Normalize one batch of observations through the canonical telemetry pipeline and "
            'write the accepted ones. --file holds {"observations": [...]}, each item a source '
            "observation with its component_id. The tenant and device come only from the "
            "arguments."
        )
    )
    parser.add_argument("--tenant", required=True, help="trusted tenant ID (never the file's)")
    parser.add_argument("--device", required=True, help="trusted device ID")
    parser.add_argument(
        "--file",
        type=Path,
        required=True,
        help="the batch: a regular file of at most 1 MiB inside the working directory",
    )
    parser.add_argument("--received-at", help="ISO-8601 receive time (default: now)")
    return parser


def _parse_time(name: str, value: str) -> datetime:
    try:
        return _TIMESTAMP.validate_python(value)
    except ValueError as exc:
        raise _UsageError(f"{name} must be an ISO-8601 timestamp with a timezone") from exc


def _contained_batch(path: Path) -> Path:
    base = Path.cwd().resolve()
    try:
        resolved = (base / path).resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise _UsageError(f"cannot read --file: {type(exc).__name__}") from exc
    if not resolved.is_relative_to(base):
        raise _UsageError("--file must be inside the current working directory")
    if not resolved.is_file():
        raise _UsageError("--file must be a regular file")
    if resolved.stat().st_size > MAX_BATCH_BYTES:
        raise _UsageError("--file must be at most 1 MiB")
    return resolved


def _read_observations(path: Path) -> list[SourceObservation]:
    payload = json.loads(_contained_batch(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or set(payload) != BATCH_KEYS:
        raise _UsageError('the batch must be a JSON object with only an "observations" list')
    return _OBSERVATIONS.validate_python(payload["observations"])


class DynamoDBClientKwargs(TypedDict, total=False):
    region_name: Required[str]
    endpoint_url: str
    aws_access_key_id: str
    aws_secret_access_key: str


def dynamodb_client_kwargs(settings: WorkerSettings) -> DynamoDBClientKwargs:
    kwargs: DynamoDBClientKwargs = {"region_name": settings.aws_region}
    if settings.dynamodb_endpoint_url is not None:
        kwargs["endpoint_url"] = settings.dynamodb_endpoint_url
    if settings.app_env in {"local", "test"} and settings.dynamodb_endpoint_url is not None:
        kwargs["aws_access_key_id"] = "local"
        kwargs["aws_secret_access_key"] = "local"
    return kwargs


async def _ingest(
    settings: WorkerSettings,
    context: TrustedSourceContext,
    observations: Sequence[SourceObservation],
) -> PipelineOutcome:
    dynamodb_client = boto3.client("dynamodb", **dynamodb_client_kwargs(settings))
    table_name = settings.dynamodb_domain_table
    with closing(
        InfluxDBClient(
            url=settings.influxdb_url, token=settings.influxdb_token, org=settings.influxdb_org
        )
    ) as influxdb_client:
        writer = InfluxObservationWriter(
            write_api=influxdb_client.write_api(write_options=SYNCHRONOUS),
            bucket=settings.influxdb_bucket_raw,
            org=settings.influxdb_org,
        )
        pipeline = TelemetryPipeline(
            normalizer=TelemetryNormalizer(
                components=DynamoDeviceComponentRepository(table_name, dynamodb_client),
                deployments=DynamoDeploymentRepository(table_name, dynamodb_client),
                clock=lambda: datetime.now(UTC),
            ),
            write_service=ObservationWriteService(writer=writer),
        )
        return await pipeline.ingest(context, observations)


def _summary(outcome: PipelineOutcome) -> dict[str, Any]:
    return {
        "written": asdict(outcome.written),
        "quarantined": len(outcome.quarantined),
        "counts": dict(outcome.counts),
    }


def _usage_detail(exc: Exception) -> str:
    return str(exc) if isinstance(exc, _UsageError) else "invalid input"


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
        received_at = (
            _parse_time("--received-at", args.received_at)
            if args.received_at is not None
            else datetime.now(UTC)
        )
        observations = _read_observations(args.file)
        context = TrustedSourceContext(
            tenant_id=args.tenant,
            device_id=args.device,
            integration_id=None,
            integration_type=INTEGRATION_TYPE,
            source_type=SourceType.HTTPS,
            connector_version=None,
            received_at=received_at,
        )
    except (_UsageError, OSError, ValueError, RecursionError) as exc:
        sys.stderr.write(f"{parser.prog}: error: {type(exc).__name__}: {_usage_detail(exc)}\n")
        return EXIT_ERROR

    try:
        settings = WorkerSettings()
    except ValidationError as exc:
        messages = "; ".join(str(error["msg"]) for error in exc.errors())
        sys.stderr.write(f"{parser.prog}: configuration error: {messages}\n")
        return EXIT_ERROR
    try:
        outcome = asyncio.run(_ingest(settings, context, observations))
    except Exception as exc:
        sys.stderr.write(f"{parser.prog}: ingest failed: {type(exc).__name__}\n")
        return EXIT_ERROR
    sys.stdout.write(json.dumps(_summary(outcome)) + "\n")
    return EXIT_QUARANTINED if outcome.quarantined else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
