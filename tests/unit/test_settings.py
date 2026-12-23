import pytest
from pydantic import ValidationError

from limnopulse_api.core.config import Settings

PROVISIONING_QUEUE = "https://sqs.us-east-2.amazonaws.com/000000000000/provisioning"


def test_dev_auth_is_allowed_in_local() -> None:
    settings = Settings(app_env="local", auth_mode="dev")
    assert settings.auth_mode == "dev"


def test_dev_auth_is_allowed_in_test() -> None:
    settings = Settings(app_env="test", auth_mode="dev")
    assert settings.auth_mode == "dev"


@pytest.mark.parametrize("app_env", ["staging", "prod"])
def test_dev_auth_is_rejected_outside_local_and_test(app_env: str) -> None:
    with pytest.raises(ValidationError):
        Settings(app_env=app_env, auth_mode="dev")


def test_default_table_names_use_limnopulse() -> None:
    settings = Settings(app_env="test", auth_mode="dev")
    assert settings.dynamodb_domain_table == "LimnopulseDomain"
    assert settings.dynamodb_audit_table == "LimnopulseAudit"


def test_default_influxdb_settings_use_local_limnopulse_values() -> None:
    settings = Settings(app_env="test", auth_mode="dev")
    assert settings.influxdb_url == "http://localhost:8086"
    assert settings.influxdb_org == "limnopulse"
    assert settings.influxdb_bucket_raw == "limnopulse_raw"
    assert settings.telemetry_default_range == "-1h"
    assert settings.telemetry_max_limit == 1000


@pytest.mark.parametrize("app_env", ["staging", "prod"])
def test_hosted_cognito_settings_need_no_notification_provider_configuration(
    app_env: str,
) -> None:
    settings = Settings(
        app_env=app_env,
        auth_mode="cognito",
        environment_name="cloud",
        provisioning_commands_queue_url=PROVISIONING_QUEUE,
    )

    assert settings.app_env == app_env


@pytest.mark.parametrize("value", ["", "   ", None])
def test_blank_notification_settings_mean_not_configured(
    value: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("NOVU_SECRET_KEY", "NOVU_APPLICATION_IDENTIFIER"):
        monkeypatch.delenv(name, raising=False)
        if value is not None:
            monkeypatch.setenv(name, value)

    settings = Settings(_env_file=None, app_env="test", auth_mode="dev")

    assert settings.novu_secret_key is None
    assert settings.novu_application_identifier is None


def test_notification_settings_are_read_stripped_and_keep_the_key_out_of_repr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("NOVU_SECRET_KEY", "  sk_very_secret \n")
    monkeypatch.setenv("NOVU_APPLICATION_IDENTIFIER", " app_123 ")

    settings = Settings(_env_file=None, app_env="test", auth_mode="dev")

    assert settings.novu_secret_key is not None
    assert settings.novu_secret_key.get_secret_value() == "sk_very_secret"
    assert settings.novu_application_identifier == "app_123"
    assert "sk_very_secret" not in repr(settings)
    assert "sk_very_secret" not in str(settings.model_dump())


def test_a_secret_key_that_cannot_be_a_header_counts_as_not_configured() -> None:
    settings = Settings(novu_secret_key="chave-inválida", novu_application_identifier="app_1")

    assert settings.novu_secret_key is None
    assert settings.novu_application_identifier == "app_1"
