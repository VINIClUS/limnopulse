"""P3-10 diff-review regressions that outlived the SQS worker.

- Bounded botocore retries on the clients the stream job composes, so a stalled store cannot hang
  a record past the processing deadline.
- The stream composition refuses to start without the archive bucket that holds dead letters.
- The seed script reuses the API's local-only client kwargs.
"""

from contextlib import ExitStack
from pathlib import Path
from typing import Any

import pytest

from limnopulse_workers.settings import WorkerSettings
from limnopulse_workers.telemetry_composition import build_ingest_queue

ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT = (
    "APP_ENV",
    "AUTH_MODE",
    "TELEGRAM_WEBHOOK_ENABLED",
    "KINESIS_ENDPOINT_URL",
    "S3_ENDPOINT_URL",
    "TELEMETRY_ARCHIVE_BUCKET",
    "DYNAMODB_ENDPOINT_URL",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "INFLUXDB_TOKEN",
)


@pytest.fixture(autouse=True)
def _isolate(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.chdir(tmp_path)
    for name in ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    yield


class _Clients:
    def __init__(self) -> None:
        self.calls: dict[str, dict[str, Any]] = {}

    def client(self, service_name: str, **kwargs: Any) -> object:
        self.calls[service_name] = kwargs
        return object()

    def influx(self, **kwargs: Any) -> Any:
        class _Influx:
            def write_api(self, *args: Any, **kwargs: Any) -> object:
                return object()

        return _Influx()


def _settings(**overrides: Any) -> WorkerSettings:
    return WorkerSettings(
        _env_file=None, app_env="test", telemetry_archive_bucket="lp-archive", **overrides
    )


@pytest.mark.parametrize("service_name", ["dynamodb", "s3"])
def test_composed_clients_use_bounded_standard_retries(service_name: str) -> None:
    clients = _Clients()

    build_ingest_queue(
        _settings(), client_factory=clients.client, influx_client_factory=clients.influx
    )

    config = clients.calls[service_name]["config"]
    assert config.retries["mode"] == "standard"
    assert 1 <= config.retries["total_max_attempts"] <= 3
    assert config.connect_timeout > 0 and config.read_timeout > 0


def test_the_composition_refuses_to_start_without_the_archive_bucket() -> None:
    clients = _Clients()

    with pytest.raises(ValueError):
        build_ingest_queue(
            WorkerSettings(_env_file=None, app_env="test"),
            client_factory=clients.client,
            influx_client_factory=clients.influx,
        )

    assert clients.calls == {}


def test_the_composition_hands_the_retry_budget_to_the_policy() -> None:
    clients = _Clients()

    queue = build_ingest_queue(
        _settings(telemetry_ingest_retry_attempts=3),
        client_factory=clients.client,
        influx_client_factory=clients.influx,
    )

    assert queue.processor.retry.max_attempts == 3


def test_the_composition_hands_every_client_to_the_resources_it_is_given() -> None:
    closed: list[str] = []

    class _Closing:
        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)

        def write_api(self, *args: Any, **kwargs: Any) -> object:
            return object()

    with ExitStack() as resources:
        build_ingest_queue(
            _settings(),
            client_factory=lambda service_name, **kwargs: _Closing(service_name),
            influx_client_factory=lambda **kwargs: _Closing("influxdb"),
            resources=resources,
        )
        assert closed == []

    assert sorted(closed) == ["dynamodb", "influxdb", "s3"]


def test_seed_script_hard_codes_no_aws_access_keys() -> None:
    source = (ROOT / "scripts/dev/seed_ingest_local.py").read_text(encoding="utf-8")

    assert "aws_access_key_id=" not in source
    assert "aws_secret_access_key=" not in source
    assert "dynamodb_client_kwargs(settings)" in source
