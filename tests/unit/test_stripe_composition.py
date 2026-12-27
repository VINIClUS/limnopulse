import json
import logging
from typing import Any

import pytest
from fastapi.testclient import TestClient

from limnopulse_api.adapters import stripe_composition
from limnopulse_api.adapters.stripe_composition import compose_billing
from limnopulse_api.api.v1.routers import health
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_api.services.billing import BillingOffer
from limnopulse_core.domain.billing import BillingCurrency, BillingInterval


def _price(plan: str = "farm@1", price: str = "price_1", **changes: Any) -> dict[str, Any]:
    return {
        "price_id": price,
        "plan_version_id": plan,
        "interval": "month",
        "currency": "BRL",
        **changes,
    }


CATALOG = json.dumps(
    [_price(), _price("enterprise@1", "price_2"), _price("pro@1", "p3", offered=False)]
)
COMPLETE = {
    "stripe_secret_key": "sk_test_private",
    "stripe_webhook_secrets": "whsec_private1, whsec_private2",
    "stripe_mode": "test",
    "stripe_portal_configuration_id": "bpc_1",
    "billing_price_catalog": CATALOG,
    "billing_web_base_url": "https://app.example/",
    "billing_events_queue_url": "https://queue",
}


def _settings(**changes: Any) -> Settings:
    return Settings(_env_file=None, **{"app_env": "test", **COMPLETE, **changes})


def _errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def test_a_complete_configuration_offers_only_the_plans_on_sale(
    caplog: pytest.LogCaptureFixture,
) -> None:
    composed = compose_billing(_settings())
    assert caplog.records == []
    assert composed is not None
    assert composed.gateway.offers == (
        BillingOffer("farm@1", BillingInterval.MONTH, BillingCurrency.BRL),
    )
    assert composed.gateway.web_base_url == "https://app.example"
    assert composed.events_queue_url == "https://queue"


@pytest.mark.parametrize(
    "settings",
    [Settings(_env_file=None, app_env="test"), _settings(**dict.fromkeys(COMPLETE, "  "))],
    ids=["absent", "blank"],
)
def test_no_configuration_is_off_and_warned_once(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    assert compose_billing(settings) is None
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.WARNING, "billing provider is off: it has no configuration")
    ]


def test_an_api_without_billing_warns_once_for_each_start(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with TestClient(create_app(Settings(_env_file=None, app_env="test"))) as client:
        for _ in range(2):
            client.get("/readyz")
    lines = [record.getMessage() for record in caplog.records]
    assert lines.count("billing provider is off: it has no configuration") == 1


@pytest.mark.parametrize("missing", COMPLETE)
def test_a_partial_configuration_turns_all_of_it_off(
    missing: str, caplog: pytest.LogCaptureFixture
) -> None:
    assert compose_billing(_settings(**{missing: ""})) is None
    assert _errors(caplog) == [f"billing provider is off: {missing.upper()} is missing"]


def test_every_missing_setting_is_named(caplog: pytest.LogCaptureFixture) -> None:
    given = {"billing_events_queue_url": "https://private"}
    assert compose_billing(_settings(**dict.fromkeys(COMPLETE, " ") | given)) is None
    (line,) = _errors(caplog)
    assert {name for name in COMPLETE if name.upper() in line} == set(COMPLETE) - set(given)
    assert "private" not in line


@pytest.mark.parametrize(
    "wrong",
    [
        {"stripe_mode": "private"},
        {"stripe_secret_key": "private"},
        {"stripe_secret_key": "sk_live_private"},
        {"stripe_webhook_secrets": "private"},
        {"stripe_webhook_secrets": "whsec_private1,"},
        {"stripe_webhook_secrets": "whsec_private1,whsec_private2,whsec_private3"},
        {"billing_price_catalog": "private"},
        {"billing_price_catalog": "[]"},
        {"billing_price_catalog": json.dumps([_price("enterprise@1", "private")])},
        {"billing_web_base_url": "http://private.example"},
        {"billing_web_base_url": "https://private.example/path"},
        {"billing_web_base_url": "https://private@app.example"},
        {"billing_web_base_url": "https://app.example?private"},
        {"billing_web_base_url": "https://"},
        {"billing_web_base_url": "https://private.example:abc"},
        {"billing_web_base_url": "https://private.example:99999"},
        {"billing_web_base_url": "https://private.example:0"},
        {"billing_web_base_url": "https://private host"},
        {"billing_web_base_url": "https://%zz"},
        {"billing_web_base_url": "https://."},
        {"billing_web_base_url": "https://-"},
        {"billing_web_base_url": "https://private..example"},
        {"billing_web_base_url": "https://-private.example"},
        {"billing_web_base_url": "https://private-.example"},
        {"billing_web_base_url": "https://private.example:"},
        {"billing_web_base_url": "https://[::1]"},
        {"billing_web_base_url": "https://[v1.private]"},
        {"stripe_mode": "live", "stripe_secret_key": "sk_live_private"},
    ],
)
def test_a_wrong_value_is_off_and_logged_once_without_it(
    wrong: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    assert compose_billing(_settings(**wrong)) is None
    (line,) = _errors(caplog)
    assert "private" not in line and "whsec" not in line
    named = "stripe_mode" if wrong.get("stripe_mode") == "live" else next(iter(wrong))
    assert [name for name in COMPLETE if name.upper() in line] == [named]


@pytest.mark.parametrize(
    ("address", "origin"),
    [
        ("https://app.example", "https://app.example"),
        ("https://app.example/", "https://app.example"),
        ("https://App.Example", "https://App.Example"),
        ("https://app.example:8443", "https://app.example:8443"),
        ("https://localhost:3000", "https://localhost:3000"),
    ],
)
def test_a_web_address_is_kept_as_an_origin(address: str, origin: str) -> None:
    composed = compose_billing(_settings(billing_web_base_url=address))
    assert composed is not None
    assert composed.gateway.web_base_url == origin


def test_production_accepts_only_live_keys(caplog: pytest.LogCaptureFixture) -> None:
    prod = {
        "app_env": "prod",
        "auth_mode": "cognito",
        "environment_name": "production",
        "provisioning_commands_queue_url": "https://commands",
    }
    assert compose_billing(_settings(**prod)) is None
    assert _errors(caplog) == [
        "billing provider is off: STRIPE_MODE does not belong to this environment"
    ]
    live = {"stripe_mode": "live", "stripe_secret_key": "sk_live_private"}
    assert compose_billing(_settings(**prod, **live)) is not None
    caplog.clear()
    assert compose_billing(_settings(**prod, stripe_secret_key="sk_live_private")) is None
    assert _errors(caplog) == [
        "billing provider is off: STRIPE_MODE does not belong to this environment"
    ]
    caplog.clear()
    assert compose_billing(_settings(stripe_mode="live")) is None
    assert _errors(caplog) == [
        "billing provider is off: STRIPE_MODE does not belong to this environment"
    ]
    caplog.clear()
    assert compose_billing(_settings(stripe_secret_key="sk_live_private")) is None
    assert _errors(caplog) == ["billing provider is off: STRIPE_SECRET_KEY is invalid (ValueError)"]


def test_an_sdk_with_another_version_is_off_and_not_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(Settings(_env_file=None, app_env="test"))
    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 200
        monkeypatch.setattr(health, "api_version_matches", lambda: False)
        monkeypatch.setattr(stripe_composition, "api_version_matches", lambda: False)
        assert client.get("/readyz").status_code == 503
        assert client.get("/healthz").status_code == 200
    assert compose_billing(_settings()) is None


def test_the_secrets_are_not_shown() -> None:
    settings = _settings()
    assert "private" not in repr(settings).replace(settings.billing_price_catalog, "")
