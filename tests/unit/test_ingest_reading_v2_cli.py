import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, ClassVar, Self

import pytest
from botocore.exceptions import EndpointConnectionError
from influxdb_client.client.write_api import SYNCHRONOUS, WriteOptions, WriteType

from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.ids import default_component_id_for_legacy_device
from limnopulse_core.domain.telemetry_v2 import (
    SourceObservation,
    SourceType,
    TrustedSourceContext,
)
from limnopulse_core.services.telemetry_v2_writes import (
    ObservationWriteService,
    TelemetryWriteOutcome,
)
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome
from scripts.dev import ingest_reading_v2

ROOT = Path(__file__).resolve().parents[2]
TENANT = "tnt_cli"
DEVICE = "local-device-001"
COMPONENT = default_component_id_for_legacy_device(TENANT, DEVICE)
TOKEN = "p5-10-influx-token-must-not-leak"
FIXED_RECEIVED_AT = "2026-10-18T12:00:05Z"
ISOLATED_ENVIRONMENT = (
    "INGEST_V2_ENABLED",
    "SQS_TELEMETRY_INGRESS_QUEUE_URL",
    "TELEMETRY_INGEST_RETRY_BASE_SECONDS",
    "TELEMETRY_INGEST_RETRY_CAP_SECONDS",
    "TELEMETRY_V2_WRITE_ENABLED",
    "TELEMETRY_LEGACY_DUAL_WRITE_ENABLED",
)
COUNTS = {"accepted": 2, "quarantined.unit_unknown": 0, "state.valid": 2}
BATCH = {
    "observations": [
        {
            "component_id": COMPONENT,
            "metric_key": "water.temperature",
            "value": 25.1,
            "source_unit": "degC",
            "observed_at": "2026-10-18T12:00:00Z",
            "sequence": 7,
        },
        {
            "component_id": COMPONENT,
            "metric_key": "water.ph",
            "value": 7.2,
            "source_unit": "pH",
            "observed_at": "2026-10-18T12:00:00Z",
            "sequence": 7,
        },
    ]
}


def _outcome(*, v2: int = 2, quarantined: tuple[Any, ...] = ()) -> PipelineOutcome:
    return PipelineOutcome(
        written=TelemetryWriteOutcome(v2_points=v2),
        quarantined=quarantined,
        counts=MappingProxyType(dict(COUNTS)),
    )


class FakePipeline:
    instances: ClassVar[list["FakePipeline"]] = []
    result: ClassVar[PipelineOutcome | Exception] = _outcome()

    def __init__(self, *, normalizer: Any, write_service: Any) -> None:
        self.normalizer = normalizer
        self.write_service = write_service
        self.calls: list[tuple[TrustedSourceContext, Any]] = []
        FakePipeline.instances.append(self)

    async def ingest(self, context, observations) -> PipelineOutcome:
        self.calls.append((context, observations))
        if isinstance(FakePipeline.result, Exception):
            raise FakePipeline.result
        return FakePipeline.result


class FakeWriteApi:
    def __init__(self, write_options: WriteOptions) -> None:
        self._write_options = write_options

    def write(self, *args: object, **kwargs: object) -> None:
        raise AssertionError("the fake pipeline never writes")


class FakeInfluxClient:
    instances: ClassVar[list["FakeInfluxClient"]] = []

    def __init__(self, **kwargs: object) -> None:
        self.init_kwargs = kwargs
        self.write_api_calls: list[WriteOptions] = []
        self.write_api_instances: list[FakeWriteApi] = []
        self.close_calls = 0
        FakeInfluxClient.instances.append(self)

    def write_api(self, *args: object, **kwargs: object) -> FakeWriteApi:
        options = kwargs.get("write_options", args[0] if args else None)
        options = options if options is not None else WriteOptions()
        self.write_api_calls.append(options)
        write_api = FakeWriteApi(options)
        self.write_api_instances.append(write_api)
        return write_api

    def close(self) -> None:
        self.close_calls += 1

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


@pytest.fixture
def cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    FakePipeline.instances = []
    FakePipeline.result = _outcome()
    FakeInfluxClient.instances = []
    boto_calls: list[tuple[str, dict[str, object]]] = []
    fake_dynamo = object()

    def fake_boto3_client(service_name: str, *args: object, **kwargs: object) -> object:
        boto_calls.append((service_name, kwargs))
        return fake_dynamo

    for name in ISOLATED_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("INFLUXDB_URL", "http://influx.test:8086")
    monkeypatch.setenv("INFLUXDB_TOKEN", TOKEN)
    monkeypatch.setenv("INFLUXDB_ORG", "org_cli")
    monkeypatch.setenv("INFLUXDB_BUCKET_RAW", "raw_cli")
    monkeypatch.setenv("DYNAMODB_DOMAIN_TABLE", "DomainCli")
    monkeypatch.setenv("DYNAMODB_ENDPOINT_URL", "http://dynamodb.test:8001")
    monkeypatch.setenv("AWS_REGION", "sa-east-1")
    monkeypatch.setattr(ingest_reading_v2.boto3, "client", fake_boto3_client)
    monkeypatch.setattr(ingest_reading_v2, "InfluxDBClient", FakeInfluxClient)
    monkeypatch.setattr(ingest_reading_v2, "TelemetryPipeline", FakePipeline)

    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps(BATCH), encoding="utf-8")
    yield SimpleNamespace(dynamo=fake_dynamo, boto_calls=boto_calls, batch=batch, tmp_path=tmp_path)


def _run(*, file: Path, tenant: str = TENANT) -> int:
    return ingest_reading_v2.main(["--tenant", tenant, "--device", DEVICE, "--file", str(file)])


def _run_with(*extra: str, file: Path) -> int:
    argv = ["--tenant", TENANT, "--device", DEVICE, "--file", str(file), *extra]
    return ingest_reading_v2.main(argv)


def _only_call() -> tuple[TrustedSourceContext, Any]:
    assert len(FakePipeline.instances) == 1
    calls = FakePipeline.instances[0].calls
    assert len(calls) == 1
    return calls[0]


def _exit_code(argv: list[str]) -> int:
    try:
        return ingest_reading_v2.main(argv)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else 1


def _nothing_ingested() -> bool:
    return all(pipeline.calls == [] for pipeline in FakePipeline.instances)


def test_everything_written_exits_0_and_prints_a_json_count_summary(cli, capsys) -> None:
    code = _run_with("--received-at", FIXED_RECEIVED_AT, file=cli.batch)

    out, err = capsys.readouterr()
    assert code == 0
    summary = json.loads(out)
    assert summary == {"written": {"v2_points": 2}, "quarantined": 0, "counts": COUNTS}
    assert TOKEN not in out and TOKEN not in err


def test_any_quarantined_record_exits_2(cli, capsys) -> None:
    FakePipeline.result = _outcome(v2=1, quarantined=(object(),))

    code = _run(file=cli.batch)

    out, err = capsys.readouterr()
    assert code == 2
    summary = json.loads(out)
    assert summary["quarantined"] == 1
    assert summary["written"] == {"v2_points": 1}
    assert TOKEN not in out and TOKEN not in err


@pytest.mark.parametrize(
    "error",
    [
        TelemetryWriteError("observation write failed", retryable=True),
        TelemetryWriteError("observation write rejected", retryable=False),
        ValueError("telemetry batch exceeds 1000 observations"),
        EndpointConnectionError(endpoint_url="http://dynamodb.test:8001"),
        RuntimeError("unexpected failure"),
    ],
    ids=["write-retryable", "write-permanent", "caller-misuse", "dynamodb", "unexpected"],
)
def test_pipeline_errors_exit_1_and_report_nothing_written(cli, capsys, error: Exception) -> None:
    FakePipeline.result = error

    code = _run(file=cli.batch)

    out, err = capsys.readouterr()
    assert code == 1
    assert "v2_points" not in out
    assert TOKEN not in out and TOKEN not in err
    assert FakeInfluxClient.instances
    assert all(client.close_calls >= 1 for client in FakeInfluxClient.instances)


@pytest.mark.parametrize(
    "content",
    [
        "[1, 2, 3]",
        '"a string"',
        "42",
        "null",
        "{not json",
        "{}",
        '{"observations": []}',
        '{"observations": "x"}',
        '{"observations": [{"metric_key": "water.ph"}]}',
        json.dumps({**BATCH, "tenant_id": "tnt_payload"}),
        json.dumps({"ts": "2026-10-18T12:00:00Z", "temp_c": 25.1}),
    ],
    ids=[
        "array",
        "string",
        "number",
        "null",
        "malformed",
        "empty-object",
        "empty-batch",
        "not-a-list",
        "invalid-observation",
        "extra-key",
        "legacy-reading",
    ],
)
def test_a_file_that_is_not_an_observation_batch_exits_1_without_ingesting(
    cli, capsys, content: str
) -> None:
    cli.batch.write_text(content, encoding="utf-8")

    code = _run(file=cli.batch)

    out, _ = capsys.readouterr()
    assert code == 1
    assert _nothing_ingested()
    assert "v2_points" not in out


def test_a_file_outside_the_working_directory_is_rejected(cli, tmp_path_factory) -> None:
    outside = tmp_path_factory.mktemp("outside") / "batch.json"
    outside.write_text(json.dumps(BATCH), encoding="utf-8")
    link = cli.tmp_path / "link.json"
    link.symlink_to(outside)

    assert _run(file=outside) == 1
    assert _run(file=Path("..") / outside.parent.name / outside.name) == 1
    assert _run(file=link) == 1
    assert _nothing_ingested()


def test_a_missing_file_exits_1(cli, capsys) -> None:
    assert _run(file=cli.tmp_path / "missing.json") == 1
    assert _nothing_ingested()
    out, err = capsys.readouterr()
    assert TOKEN not in out and TOKEN not in err


@pytest.mark.parametrize(
    "argv",
    [
        ["--device", DEVICE, "--file", "batch.json"],
        ["--tenant", TENANT, "--file", "batch.json"],
        ["--tenant", TENANT, "--device", DEVICE],
        ["--tenant", TENANT, "--device", DEVICE, "--file", "batch.json", "--unknown-flag"],
        ["--tenant", TENANT, "--device", DEVICE, "--file", "batch.json", "--observed-at", "now"],
    ],
    ids=["no-tenant", "no-device", "no-file", "unknown-flag", "removed-observed-at"],
)
def test_a_usage_error_exits_1_never_the_quarantine_code(cli, argv: list[str]) -> None:
    assert _exit_code(argv) == 1
    assert _nothing_ingested()


def test_the_script_entry_point_returns_main_exit_code_to_the_shell(cli) -> None:
    script = ROOT / "scripts/dev/ingest_reading_v2.py"
    result = subprocess.run(
        [sys.executable, str(script), "--tenant", TENANT, "--device", DEVICE, "--file", "missing"],
        cwd=cli.tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 1, result.stderr
    assert "Traceback" not in result.stderr
    assert TOKEN not in result.stdout and TOKEN not in result.stderr


def test_help_describes_an_always_written_observation_batch(cli, capsys) -> None:
    assert _exit_code(["--help"]) == 0

    out, _ = capsys.readouterr()
    text = " ".join(out.split()).lower()
    assert "observations" in text
    assert not re.search(r"dry[- ]run|legacy|mqtt|dual", text), out


@pytest.mark.parametrize("value", ["not-a-time", "12:00", "2026-10-18T12:00:00"])
def test_an_invalid_received_at_exits_1_not_2(cli, value: str) -> None:
    assert _run_with("--received-at", value, file=cli.batch) == 1
    assert _nothing_ingested()


def test_an_invalid_setting_exits_1_naming_the_setting(
    cli, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_BASE_SECONDS", "600")
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_CAP_SECONDS", "300")

    assert _run(file=cli.batch) == 1

    out, err = capsys.readouterr()
    assert "TELEMETRY_INGEST_RETRY_BASE_SECONDS" in err
    assert TOKEN not in out and TOKEN not in err
    assert _nothing_ingested()


def test_unrecognized_arguments_are_not_echoed(cli, capsys) -> None:
    secret = "pasted-secret-value-123"

    assert _exit_code(["--tenant", TENANT, "--device", DEVICE, "--token", secret]) == 1

    out, err = capsys.readouterr()
    assert secret not in out and secret not in err


def test_json_nested_too_deeply_exits_1_without_raising(cli) -> None:
    cli.batch.write_text("[" * 100_000 + "]" * 100_000, encoding="utf-8")

    assert _run(file=cli.batch) == 1
    assert _nothing_ingested()


def test_an_invalid_tenant_argument_exits_1(cli) -> None:
    assert _run(file=cli.batch, tenant="Not A Tenant!") == 1
    assert _nothing_ingested()


def test_the_context_comes_only_from_cli_arguments(cli) -> None:
    assert _run_with("--received-at", FIXED_RECEIVED_AT, file=cli.batch) == 0

    context, observations = _only_call()
    assert context.tenant_id == TENANT
    assert context.device_id == DEVICE
    assert context.source_type is SourceType.HTTPS
    assert context.integration_type == "https_direct"
    assert context.integration_id is None
    assert context.replay is False
    assert context.mapping_versions is None
    assert context.connector_version is None
    assert context.received_at == datetime(2026, 10, 18, 12, 0, 5, tzinfo=UTC)
    assert list(observations) == [
        SourceObservation.model_validate(item) for item in BATCH["observations"]
    ]


def test_default_received_at_is_the_current_time(cli) -> None:
    before = datetime.now(UTC)
    assert _run(file=cli.batch) == 0
    after = datetime.now(UTC)

    context, _ = _only_call()
    assert before.replace(microsecond=0) <= context.received_at <= after


@pytest.mark.parametrize("removed", ["false", "true"])
def test_every_run_writes_through_one_synchronous_raw_bucket_writer(
    cli, monkeypatch: pytest.MonkeyPatch, removed: str
) -> None:
    monkeypatch.setenv("TELEMETRY_V2_WRITE_ENABLED", removed)
    monkeypatch.setenv("TELEMETRY_LEGACY_DUAL_WRITE_ENABLED", removed)

    assert _run(file=cli.batch) == 0

    assert len(FakeInfluxClient.instances) == 1
    client = FakeInfluxClient.instances[0]
    assert client.init_kwargs == {
        "url": "http://influx.test:8086",
        "token": TOKEN,
        "org": "org_cli",
    }
    assert len(client.write_api_calls) == 1
    options = client.write_api_calls[0]
    assert options is SYNCHRONOUS or options.write_type is WriteType.synchronous
    assert client.close_calls >= 1

    service = FakePipeline.instances[0].write_service
    assert isinstance(service, ObservationWriteService)
    assert isinstance(service.writer, InfluxObservationWriter)
    assert service.writer.write_api is client.write_api_instances[0]
    assert service.writer.bucket == "raw_cli"
    assert service.writer.org == "org_cli"


def test_the_normalizer_uses_the_dynamodb_m1_repositories_and_a_utc_clock(cli) -> None:
    assert _run(file=cli.batch) == 0

    assert cli.boto_calls and {name for name, _ in cli.boto_calls} == {"dynamodb"}
    for _, kwargs in cli.boto_calls:
        assert kwargs.get("endpoint_url") == "http://dynamodb.test:8001"
        assert kwargs.get("region_name") == "sa-east-1"
    normalizer = FakePipeline.instances[0].normalizer
    assert isinstance(normalizer, TelemetryNormalizer)
    assert isinstance(normalizer.components, DynamoDeviceComponentRepository)
    assert isinstance(normalizer.deployments, DynamoDeploymentRepository)
    for repository in (normalizer.components, normalizer.deployments):
        assert repository.client is cli.dynamo
        assert repository.table_name == "DomainCli"
    now = normalizer.clock()
    assert now.tzinfo is not None and now.utcoffset().total_seconds() == 0
    assert abs((datetime.now(UTC) - now).total_seconds()) < 60
