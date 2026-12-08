from typing import Any

import pytest
from pydantic import ValidationError

from limnopulse_api.core.config import Settings
from limnopulse_ingress.settings import IngressSettings
from limnopulse_workers.settings import WorkerSettings

QUEUE_URL = "http://localhost:9324/000000000000/limnopulse-telemetry-ingress"
INGESTION_FIELDS: dict[str, tuple[Any, int | None, int | None]] = {
    "sqs_endpoint_url": (None, None, None),
    "ingest_rate_limit_per_minute": (120, 1, 6_000),
    "ingest_rate_limit_burst": (20, 1, 1_000),
    "ingest_rate_limiter_max_keys": (10_000, 100, 1_000_000),
    "ingest_preauth_rate_limit_per_minute": (60, 1, 6_000),
    "ingest_preauth_global_per_minute": (600, 1, 60_000),
}
BOUNDED = [
    (name, low, high) for name, (_, low, high) in INGESTION_FIELDS.items() if low is not None
]
SHARED_WITH_THE_API = {
    "app_env",
    "aws_region",
    "dynamodb_domain_table",
    "dynamodb_audit_table",
    "dynamodb_endpoint_url",
    "sqs_endpoint_url",
}


@pytest.fixture(autouse=True)
def _isolate_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in {*IngressSettings.model_fields, *Settings.model_fields}:
        monkeypatch.delenv(name.upper(), raising=False)


def _settings(**overrides: Any) -> IngressSettings:
    values: dict[str, Any] = {"app_env": "test", "sqs_telemetry_ingress_queue_url": QUEUE_URL}
    values.update(overrides)
    return IngressSettings(_env_file=None, **values)


def test_ingestion_defaults() -> None:
    settings = _settings()

    for name, (default, _, _) in INGESTION_FIELDS.items():
        assert getattr(settings, name) == default, name


@pytest.mark.parametrize(("name", "low", "high"), BOUNDED, ids=[item[0] for item in BOUNDED])
def test_integer_bounds_accept_the_edges_and_reject_beyond(name: str, low: int, high: int) -> None:
    assert getattr(_settings(**{name: low}), name) == low
    assert getattr(_settings(**{name: high}), name) == high
    for value in (low - 1, high + 1):
        with pytest.raises(ValidationError):
            _settings(**{name: value})


@pytest.mark.parametrize(
    ("env_name", "raw", "field", "expected"),
    [
        (
            "SQS_TELEMETRY_INGRESS_QUEUE_URL",
            "http://q/ingress",
            "sqs_telemetry_ingress_queue_url",
            "http://q/ingress",
        ),
        ("SQS_ENDPOINT_URL", "http://localhost:9324", "sqs_endpoint_url", "http://localhost:9324"),
        ("INGEST_RATE_LIMIT_PER_MINUTE", "300", "ingest_rate_limit_per_minute", 300),
        ("DYNAMODB_AUDIT_TABLE", "AuditUnderTest", "dynamodb_audit_table", "AuditUnderTest"),
    ],
)
def test_fields_read_their_exact_env_names(
    monkeypatch: pytest.MonkeyPatch, env_name: str, raw: str, field: str, expected: Any
) -> None:
    monkeypatch.setenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", "http://q/ingress")
    monkeypatch.setenv(env_name, raw)

    assert getattr(IngressSettings(_env_file=None), field) == expected


@pytest.mark.parametrize("missing", [{}, {"sqs_telemetry_ingress_queue_url": ""}], ids=repr)
def test_the_ingress_requires_the_queue_url(missing: dict[str, str]) -> None:
    with pytest.raises(ValidationError) as exc_info:
        IngressSettings(_env_file=None, app_env="test", **missing)

    assert "sqs_telemetry_ingress_queue_url" in str(exc_info.value)


def test_ingress_settings_errors_never_echo_values(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "zq9x-queue-secret-must-not-leak"
    monkeypatch.setenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", f"http://{secret}")
    monkeypatch.setenv("INGEST_RATE_LIMIT_BURST", secret)

    with pytest.raises(ValidationError) as exc_info:
        IngressSettings(_env_file=None)

    assert "zq9x" not in str(exc_info.value)
    assert "ingest_rate_limit_burst" in str(exc_info.value)


def test_the_ingress_settings_carry_no_api_or_worker_setting() -> None:
    fields = set(IngressSettings.model_fields)

    assert not fields & {"auth_mode", "redis_url", "influxdb_token", "telegram_webhook_enabled"}
    assert not [field for field in fields if field.startswith("telemetry_ingest_")]
    assert "ingest_v2_enabled" not in fields


def test_the_api_settings_hold_no_ingress_only_setting() -> None:
    ingress_only = set(IngressSettings.model_fields) - SHARED_WITH_THE_API

    assert ingress_only
    assert ingress_only.isdisjoint(Settings.model_fields)
    assert "ingest_v2_enabled" not in Settings.model_fields


def test_the_api_settings_hold_no_worker_only_setting() -> None:
    worker_only = set(WorkerSettings.model_fields) - {
        "app_env",
        "aws_region",
        "dynamodb_domain_table",
        "dynamodb_endpoint_url",
        "influxdb_url",
        "influxdb_token",
        "influxdb_org",
        "influxdb_bucket_raw",
        "sqs_endpoint_url",
        "environment_name",
        "provisioning_commands_queue_url",
    }

    assert worker_only
    assert worker_only.isdisjoint(Settings.model_fields)
    assert not [field for field in Settings.model_fields if field.startswith("telemetry_ingest_")]
