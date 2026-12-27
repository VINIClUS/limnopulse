import io
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError
from pydantic_core import InitErrorDetails

from limnopulse_core.adapters.aws_clients import aws_client_kwargs
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_workers.admin import billing, telemetry_quarantine, telemetry_replay
from limnopulse_workers.billing import BillingWorkerSettings
from limnopulse_workers.settings import (
    WorkerSettings,
    dynamodb_client_kwargs,
    invalid_setting_names,
    sqs_client_kwargs,
)

WORKER_FIELDS: dict[str, tuple[Any, int | None, int | None]] = {
    "app_env": ("local", None, None),
    "environment_name": ("local", None, None),
    "aws_region": ("us-east-1", None, None),
    "dynamodb_domain_table": ("LimnopulseDomain", None, None),
    "dynamodb_endpoint_url": (None, None, None),
    "sqs_endpoint_url": (None, None, None),
    "provisioning_commands_queue_url": ("", None, None),
    "device_connection_events_queue_url": ("", None, None),
    "billing_events_queue_url": ("", None, None),
    "influxdb_url": ("http://localhost:8086", None, None),
    "influxdb_token": ("local-dev-token", None, None),
    "influxdb_org": ("limnopulse", None, None),
    "influxdb_bucket_raw": ("limnopulse_raw", None, None),
    "telemetry_ingest_processing_deadline_seconds": (45, 5, 900),
    "telemetry_ingest_retry_base_seconds": (30, 1, 900),
    "telemetry_ingest_retry_cap_seconds": (900, 1, 43_200),
    "telemetry_ingest_retry_attempts": (8, 1, 32),
    "billing_enforcement": (EnforcementMode.AUDIT, None, None),
    "telemetry_archive_bucket": ("", None, None),
    "telemetry_dead_letter_prefix": ("deadletter/", None, None),
    "telemetry_archive_prefix": ("raw/", None, None),
    "kinesis_endpoint_url": (None, None, None),
    "s3_endpoint_url": (None, None, None),
    "telemetry_stream_name": ("", None, None),
    "aws_account_id": ("", None, None),
    "aws_iot_device_policy_name": ("", None, None),
    "aws_iot_provisioning_max_messages": (4, 1, 10),
    "aws_iot_provisioning_wait_seconds": (20, 0, 20),
    "aws_iot_provisioning_visibility_seconds": (120, 30, 43_200),
    "aws_iot_provisioning_processing_deadline_seconds": (90, 10, 900),
    "aws_iot_provisioning_retry_base_seconds": (30, 1, 900),
    "aws_iot_provisioning_retry_cap_seconds": (900, 1, 43_200),
    "aws_iot_provisioning_drain_seconds": (30, 1, 300),
    "aws_iot_provisioning_in_flight_timeout_seconds": (259_200, 21_600, 1_209_600),
    "aws_iot_reconcile_interval_seconds": (3_600, 300, 86_400),
    "aws_iot_reconcile_deadline_seconds": (300, 30, 3_600),
}
BOUNDED = [(name, low, high) for name, (_, low, high) in WORKER_FIELDS.items() if low is not None]
API_ONLY_ENVIRONMENT = {"AUTH_MODE": "dev"}


@pytest.fixture(autouse=True)
def _isolate_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in {*WORKER_FIELDS, *(key.lower() for key in API_ONLY_ENVIRONMENT)}:
        monkeypatch.delenv(name.upper(), raising=False)


def _settings(**overrides: Any) -> WorkerSettings:
    return WorkerSettings(_env_file=None, **overrides)


def test_worker_settings_hold_exactly_the_fields_the_worker_reads() -> None:
    assert set(WorkerSettings.model_fields) == set(WORKER_FIELDS)


def test_worker_settings_defaults() -> None:
    settings = _settings()

    for name, (default, _, _) in WORKER_FIELDS.items():
        assert getattr(settings, name) == default, name


@pytest.mark.parametrize(("name", "low", "high"), BOUNDED, ids=[item[0] for item in BOUNDED])
def test_integer_bounds_accept_the_edges_and_reject_beyond(name: str, low: int, high: int) -> None:
    extra: dict[str, Any] = {}
    if name == "telemetry_ingest_retry_cap_seconds":
        extra["telemetry_ingest_retry_base_seconds"] = 1
    if name == "telemetry_ingest_retry_base_seconds":
        extra["telemetry_ingest_retry_cap_seconds"] = 43_200
    if name == "aws_iot_provisioning_retry_cap_seconds":
        extra["aws_iot_provisioning_retry_base_seconds"] = 1
    if name == "aws_iot_provisioning_retry_base_seconds":
        extra["aws_iot_provisioning_retry_cap_seconds"] = 43_200

    assert getattr(_settings(**{name: low}, **extra), name) == low
    assert getattr(_settings(**{name: high}, **extra), name) == high
    for value in (low - 1, high + 1):
        with pytest.raises(ValidationError):
            _settings(**{name: value}, **extra)


@pytest.mark.parametrize("name", sorted(WORKER_FIELDS))
def test_fields_read_their_exact_env_names(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    default = WORKER_FIELDS[name][0]
    raw, expected = {
        int: ("7", 7),
        str: {
            "app_env": ("prod", "prod"),
            "environment_name": ("cloud", "cloud"),
            "aws_account_id": ("123456789012", "123456789012"),
            "telemetry_dead_letter_prefix": ("dead-letters/", "dead-letters/"),
            "telemetry_archive_prefix": ("archive-raw/", "archive-raw/"),
        }.get(name, ("value-from-env", "value-from-env")),
        type(None): ("http://127.0.0.1:1", "http://127.0.0.1:1"),
        EnforcementMode: ("enforce", EnforcementMode.ENFORCE),
    }[type(default)]
    if name == "telemetry_ingest_retry_cap_seconds":
        monkeypatch.setenv("TELEMETRY_INGEST_RETRY_BASE_SECONDS", "7")
    if name == "app_env":
        monkeypatch.setenv("ENVIRONMENT_NAME", "cloud")
    if name == "aws_iot_provisioning_retry_cap_seconds":
        monkeypatch.setenv("AWS_IOT_PROVISIONING_RETRY_BASE_SECONDS", "7")
    if name in {
        "aws_iot_provisioning_visibility_seconds",
        "aws_iot_provisioning_processing_deadline_seconds",
        "aws_iot_reconcile_deadline_seconds",
    }:
        raw, expected = "70", 70
    if name == "aws_iot_reconcile_interval_seconds":
        raw, expected = "700", 700
    if name == "aws_iot_provisioning_in_flight_timeout_seconds":
        raw, expected = "30000", 30000
    monkeypatch.setenv(name.upper(), raw)

    assert getattr(_settings(), name) == expected


@pytest.mark.parametrize("value", [None, "", "   ", "audit"])
def test_an_unset_or_blank_enforcement_is_audit(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is not None:
        monkeypatch.setenv("BILLING_ENFORCEMENT", value)

    assert _settings().billing_enforcement is EnforcementMode.AUDIT


@given(st.text().filter(lambda text: text.strip() not in {"", "audit", "enforce"}))
def test_an_unknown_enforcement_is_refused_and_never_means_enforce(value: str) -> None:
    with pytest.raises(ValidationError, match="billing_enforcement"):
        _settings(billing_enforcement=value)


def test_app_env_accepts_only_the_known_environments() -> None:
    for app_env in ("local", "test", "staging", "prod"):
        assert _settings(app_env=app_env, environment_name="cloud").app_env == app_env
    with pytest.raises(ValidationError):
        _settings(app_env="production")


def test_retry_base_must_not_exceed_the_cap() -> None:
    assert (
        _settings(
            telemetry_ingest_retry_base_seconds=900, telemetry_ingest_retry_cap_seconds=900
        ).telemetry_ingest_retry_cap_seconds
        == 900
    )

    with pytest.raises(ValidationError) as exc_info:
        _settings(telemetry_ingest_retry_base_seconds=600, telemetry_ingest_retry_cap_seconds=300)

    assert "TELEMETRY_INGEST_RETRY_BASE_SECONDS" in str(exc_info.value)


@pytest.mark.parametrize("app_env", ["staging", "prod"])
def test_the_api_validators_never_apply_to_the_worker(
    monkeypatch: pytest.MonkeyPatch, app_env: str
) -> None:
    for key, value in API_ONLY_ENVIRONMENT.items():
        monkeypatch.setenv(key, value)

    settings = _settings(app_env=app_env, environment_name="cloud")

    assert settings.app_env == app_env
    assert not hasattr(settings, "auth_mode")


def test_worker_settings_errors_never_echo_values(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "zq9x-queue-secret-must-not-leak"
    monkeypatch.setenv("INFLUXDB_TOKEN", secret)
    monkeypatch.setenv("TELEMETRY_STREAM_NAME", secret)
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_ATTEMPTS", f"{secret}-not-a-number")

    with pytest.raises(ValidationError) as exc_info:
        WorkerSettings(_env_file=None)

    assert "zq9x" not in str(exc_info.value)
    assert "telemetry_ingest_retry_attempts" in str(exc_info.value)


@pytest.mark.parametrize("app_env", ["local", "test", "staging", "prod"])
@pytest.mark.parametrize("endpoint", [None, "http://127.0.0.1:9"])
def test_client_kwargs_wrap_the_core_helper_with_each_service_endpoint(
    app_env: str, endpoint: str | None
) -> None:
    settings = _settings(
        app_env=app_env,
        environment_name="cloud",
        aws_region="us-east-2",
        dynamodb_endpoint_url=endpoint,
        sqs_endpoint_url=endpoint and f"{endpoint}1",
    )

    assert dynamodb_client_kwargs(settings) == aws_client_kwargs(
        region_name="us-east-2", app_env=app_env, endpoint_url=endpoint
    )
    assert sqs_client_kwargs(settings) == aws_client_kwargs(
        region_name="us-east-2", app_env=app_env, endpoint_url=endpoint and f"{endpoint}1"
    )


OPERATOR_COMMANDS: dict[str, tuple[Callable[..., int], list[str]]] = {
    "billing": (billing.main, ["preflight"]),
    "telemetry_replay": (telemetry_replay.main, ["dead-letters"]),
    "telemetry_quarantine": (telemetry_quarantine.main, ["list", "--tenant", "tnt_local_001"]),
}


@pytest.mark.parametrize("command", sorted(OPERATOR_COMMANDS))
def test_operator_tools_refuse_an_invalid_worker_setting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, command: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_BASE_SECONDS", "600")
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_CAP_SECONDS", "300")
    main, argv = OPERATOR_COMMANDS[command]
    out, err = io.StringIO(), io.StringIO()

    assert main(argv, out=out, err=err) == 1
    assert json.loads(out.getvalue()) == {"error": "settings"}


class _EmptyBucket:
    def get_paginator(self, operation: str) -> Any:
        class _Paginator:
            def paginate(self, **kwargs: Any) -> list[dict[str, Any]]:
                return [{}]

        return _Paginator()


def test_operator_tools_ignore_api_only_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("ENVIRONMENT_NAME", "cloud")
    for key, value in API_ONLY_ENVIRONMENT.items():
        monkeypatch.setenv(key, value)
    out, err = io.StringIO(), io.StringIO()

    monkeypatch.setenv("TELEMETRY_ARCHIVE_BUCKET", "lp-archive")

    assert telemetry_replay.main(["dead-letters"], s3_client=_EmptyBucket(), out=out, err=err) == 0
    assert json.loads(out.getvalue().splitlines()[-1])["command"] == "dead-letters"


def test_the_provisioning_retry_base_must_not_exceed_its_cap() -> None:
    with pytest.raises(ValidationError):
        _settings(
            aws_iot_provisioning_retry_base_seconds=600,
            aws_iot_provisioning_retry_cap_seconds=300,
        )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("aws_account_id", "12345678901"),
        ("aws_account_id", "abcdefghijkl"),
        ("aws_iot_device_policy_name", "has space"),
        ("aws_iot_device_policy_name", "p" * 129),
    ],
)
def test_the_provisioning_identifiers_are_validated(name: str, value: str) -> None:
    with pytest.raises(ValidationError):
        _settings(**{name: value})
    accepted = {"aws_account_id": "123456789012", "aws_iot_device_policy_name": "lp-cloud_device"}
    assert getattr(_settings(**{name: accepted[name]}), name) == accepted[name]


@pytest.mark.parametrize("environment_name", [None, "local"], ids=["default", "explicit"])
def test_prod_refuses_the_local_environment_name(environment_name: str | None) -> None:
    overrides = {} if environment_name is None else {"environment_name": environment_name}

    with pytest.raises(ValidationError) as raised:
        _settings(app_env="prod", **overrides)

    assert "ENVIRONMENT_NAME" in str(raised.value)


def test_prod_accepts_a_named_environment_and_other_envs_keep_the_default() -> None:
    assert _settings(app_env="prod", environment_name="cloud").environment_name == "cloud"
    for app_env in ("local", "test", "staging"):
        assert _settings(app_env=app_env).environment_name == "local"


def test_operator_tools_refuse_prod_without_an_environment_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "prod")
    out, err = io.StringIO(), io.StringIO()

    assert telemetry_replay.main(["dead-letters"], out=out, err=err) == 1
    assert json.loads(out.getvalue()) == {"error": "settings"}


def test_the_dead_letter_and_archive_prefixes_must_differ() -> None:
    with pytest.raises(ValidationError):
        WorkerSettings(
            _env_file=None,
            telemetry_dead_letter_prefix="raw/",
            telemetry_archive_prefix="raw/",
        )


REFUSED_VALUE = "Zq9-never-echoed"


@pytest.mark.parametrize("command", sorted(OPERATOR_COMMANDS))
def test_operator_tools_name_the_invalid_setting_and_not_its_value(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    caplog: pytest.LogCaptureFixture,
    command: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("BILLING_ENFORCEMENT", REFUSED_VALUE)
    main, argv = OPERATOR_COMMANDS[command]
    out, err = io.StringIO(), io.StringIO()

    assert main(argv, out=out, err=err) == 1
    assert out.getvalue() == '{"error":"settings"}\n'
    assert json.loads(err.getvalue()) == {"invalid_settings": ["BILLING_ENFORCEMENT"]}
    assert REFUSED_VALUE not in out.getvalue() + err.getvalue() + caplog.text


@pytest.mark.parametrize("command", sorted(OPERATOR_COMMANDS))
def test_operator_tools_explain_a_refusal_of_combined_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, command: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_BASE_SECONDS", "600")
    monkeypatch.setenv("TELEMETRY_INGEST_RETRY_CAP_SECONDS", "300")
    main, argv = OPERATOR_COMMANDS[command]
    out, err = io.StringIO(), io.StringIO()

    assert main(argv, out=out, err=err) == 1
    assert out.getvalue() == '{"error":"settings"}\n'
    assert json.loads(err.getvalue()) == {
        "invalid_settings": [
            "TELEMETRY_INGEST_RETRY_BASE_SECONDS must not exceed TELEMETRY_INGEST_RETRY_CAP_SECONDS"
        ]
    }


REFUSED_VALUES = st.dictionaries(
    st.sampled_from(sorted(WORKER_FIELDS)), st.from_regex(r"#[0-9]{8}#", fullmatch=True)
)


@given(REFUSED_VALUES, REFUSED_VALUES, st.sets(st.from_regex(r"[A-Z_ ]{1,40}", fullmatch=True)))
def test_the_invalid_setting_names_are_the_refused_fields_and_nothing_else(
    missing: dict[str, str], rejected: dict[str, str], combined: set[str]
) -> None:
    located: list[InitErrorDetails] = [
        {"type": "missing", "loc": (name,), "input": value} for name, value in missing.items()
    ]
    located += [
        {
            "type": "value_error",
            "loc": (name,),
            "input": value,
            "ctx": {"error": ValueError(f"refused {value}")},
        }
        for name, value in rejected.items()
    ]
    model_level: list[InitErrorDetails] = [
        {"type": "value_error", "loc": (), "input": {}, "ctx": {"error": ValueError(message)}}
        for message in combined
    ]
    error = ValidationError.from_exception_data(
        "WorkerSettings", [*located, *model_level, *located, *model_level]
    )

    names = invalid_setting_names(error)

    assert names == sorted({name.upper() for name in {**missing, **rejected}} | combined)
    refused = [*missing.values(), *rejected.values()]
    assert all(value not in name for value in refused for name in names)


@dataclass(frozen=True)
class Refusal:
    supplied: dict[str, str | int]
    settings: tuple[str, ...]
    message: str
    named_by_the_rule: tuple[str, ...] = ()


MODEL_REFUSALS = {
    "validate_retry_base_within_cap": Refusal(
        supplied={
            "telemetry_ingest_retry_base_seconds": 877,
            "telemetry_ingest_retry_cap_seconds": 653,
        },
        settings=("TELEMETRY_INGEST_RETRY_BASE_SECONDS", "TELEMETRY_INGEST_RETRY_CAP_SECONDS"),
        message=(
            "TELEMETRY_INGEST_RETRY_BASE_SECONDS must not exceed TELEMETRY_INGEST_RETRY_CAP_SECONDS"
        ),
    ),
    "validate_provisioning_retry_base_within_cap": Refusal(
        supplied={
            "aws_iot_provisioning_retry_base_seconds": 859,
            "aws_iot_provisioning_retry_cap_seconds": 641,
        },
        settings=(
            "AWS_IOT_PROVISIONING_RETRY_BASE_SECONDS",
            "AWS_IOT_PROVISIONING_RETRY_CAP_SECONDS",
        ),
        message=(
            "AWS_IOT_PROVISIONING_RETRY_BASE_SECONDS must not exceed "
            "AWS_IOT_PROVISIONING_RETRY_CAP_SECONDS"
        ),
    ),
    "validate_distinct_archive_prefixes": Refusal(
        supplied={
            "telemetry_dead_letter_prefix": "zq9-never-echoed/",
            "telemetry_archive_prefix": "zq9-never-echoed/",
        },
        settings=("TELEMETRY_DEAD_LETTER_PREFIX", "TELEMETRY_ARCHIVE_PREFIX"),
        message="TELEMETRY_DEAD_LETTER_PREFIX must differ from TELEMETRY_ARCHIVE_PREFIX",
    ),
    "validate_environment_name_in_prod": Refusal(
        supplied={"app_env": "prod", "environment_name": "local"},
        settings=("ENVIRONMENT_NAME",),
        message="ENVIRONMENT_NAME must name the deployment environment in prod",
        named_by_the_rule=("prod",),
    ),
    "validate_billing_retry_base_within_cap": Refusal(
        supplied={"billing_retry_base_seconds": 883, "billing_retry_cap_seconds": 661},
        settings=("BILLING_RETRY_BASE_SECONDS", "BILLING_RETRY_CAP_SECONDS"),
        message="BILLING_RETRY_BASE_SECONDS must not exceed BILLING_RETRY_CAP_SECONDS",
    ),
}
SETTINGS_CLASSES: tuple[type[WorkerSettings], ...] = (WorkerSettings, BillingWorkerSettings)
MODEL_VALIDATORS = [
    (settings_class, validator)
    for settings_class in SETTINGS_CLASSES
    for validator in settings_class.__pydantic_decorators__.model_validators
]


def test_every_model_validator_has_a_refusal_case() -> None:
    assert {validator for _, validator in MODEL_VALIDATORS} == set(MODEL_REFUSALS)


@pytest.mark.parametrize(
    ("settings_class", "validator"),
    MODEL_VALIDATORS,
    ids=[f"{cls.__name__}-{validator}" for cls, validator in MODEL_VALIDATORS],
)
def test_a_model_validator_refusal_names_the_settings_and_no_value(
    settings_class: type[WorkerSettings], validator: str
) -> None:
    refusal = MODEL_REFUSALS[validator]

    with pytest.raises(ValidationError) as raised:
        settings_class(_env_file=None, **refusal.supplied)  # type: ignore[arg-type]

    names = invalid_setting_names(raised.value)
    assert names == [refusal.message]
    output = ", ".join(names)
    assert all(setting in output for setting in refusal.settings)
    assert all(
        str(value) not in output
        for value in refusal.supplied.values()
        if value not in refusal.named_by_the_rule
    )
