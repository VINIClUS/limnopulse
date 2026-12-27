import pytest
from pydantic import ValidationError

from limnopulse_api.core.config import Settings
from limnopulse_workers.settings import WorkerSettings

QUEUE_URL = "http://localhost:9324/000000000000/limnopulse-provisioning"
PROD = {
    "app_env": "prod",
    "auth_mode": "cognito",
    "environment_name": "cloud",
    "cognito_user_pool_id": "pool_1",
    "cognito_client_id": "client_1",
}
REMOVED_INGRESS_FIELDS = frozenset(
    {
        "ingest_rate_limit_per_minute",
        "ingest_rate_limit_burst",
        "ingest_rate_limiter_max_keys",
        "ingest_preauth_rate_limit_per_minute",
        "ingest_preauth_global_per_minute",
        "ingest_v2_enabled",
        "sqs_telemetry_ingress_queue_url",
    }
)
WORKER_ONLY_EXCEPTIONS = {
    "app_env",
    "billing_enforcement",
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
    "billing_events_queue_url",
}


@pytest.fixture(autouse=True)
def _isolate_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in {*Settings.model_fields, *WorkerSettings.model_fields}:
        monkeypatch.delenv(name.upper(), raising=False)


def test_the_api_settings_hold_no_removed_ingress_setting() -> None:
    assert not REMOVED_INGRESS_FIELDS & set(Settings.model_fields)


def test_the_api_settings_hold_no_worker_only_setting() -> None:
    worker_only = set(WorkerSettings.model_fields) - WORKER_ONLY_EXCEPTIONS

    assert worker_only
    assert worker_only.isdisjoint(Settings.model_fields)
    assert not [field for field in Settings.model_fields if field.startswith("telemetry_ingest_")]


@pytest.mark.parametrize("missing", ["", "   "])
def test_prod_api_settings_require_the_provisioning_commands_queue(missing: str) -> None:
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None, **PROD, provisioning_commands_queue_url=missing)

    assert "PROVISIONING_COMMANDS_QUEUE_URL" in str(exc_info.value)


def test_prod_api_settings_accept_a_provisioning_commands_queue() -> None:
    settings = Settings(_env_file=None, **PROD, provisioning_commands_queue_url=QUEUE_URL)

    assert settings.provisioning_commands_queue_url == QUEUE_URL


@pytest.mark.parametrize("app_env", ["local", "test"])
def test_non_prod_api_settings_need_no_provisioning_commands_queue(app_env: str) -> None:
    assert Settings(_env_file=None, app_env=app_env).provisioning_commands_queue_url == ""
