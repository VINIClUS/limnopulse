import json
from collections.abc import Iterator
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.roles import TenantRole
from tests.support.billing_api_world import (
    CHANGES,
    CHECKOUT,
    ENTITLEMENTS,
    ORDER,
    OWNER,
    PLANS,
    PORTAL,
    PREVIEW,
    SUMMARY,
    BillingWorld,
    open_world,
)

MUTATIONS = {
    "checkout": (CHECKOUT, ORDER),
    "portal": (PORTAL, None),
    "plan_change_preview": (PREVIEW, {"plan_key": "pro"}),
    "plan_change": (CHANGES, {"plan_key": "pro", "timing": "now"}),
}
STORE_DOWN = ClientError(
    {"Error": {"Code": "InternalServerError", "Message": "down"}}, "TransactWriteItems"
)
FORBIDDEN = (403, {"detail": "tenant access denied"})


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch)


@pytest.mark.parametrize("operation", MUTATIONS)
@pytest.mark.parametrize("role", list(TenantRole))
def test_only_an_owner_or_admin_acts_and_each_decision_is_audited(
    operation: str, role: TenantRole, world: BillingWorld
) -> None:
    world.subscribe()
    world.join("sub_2", role)
    path, body = MUTATIONS[operation]

    answer = world.ask("POST", path, body, user="sub_2")

    allowed = role in {TenantRole.OWNER, TenantRole.ADMIN}
    verdict = "allowed" if allowed else "denied"
    assert (answer == FORBIDDEN) is not allowed
    assert (f"billing.{operation}.{verdict}", "sub_2") in world.actions()
    if not allowed:
        assert world.provider.sent == world.provider.opened == []


@pytest.mark.parametrize("operation", MUTATIONS)
def test_the_denial_of_an_outsider_is_audited(operation: str, world: BillingWorld) -> None:
    path, body = MUTATIONS[operation]

    assert world.ask("POST", path, body, user="outsider") == FORBIDDEN
    assert world.actions() == [(f"billing.{operation}.denied", "outsider")]


def test_a_cached_membership_does_not_open_a_session(world: BillingWorld) -> None:
    world.join("sub_2", TenantRole.ADMIN)
    assert world.ask("GET", SUMMARY, user="sub_2")[0] == 200
    world.join("sub_2", TenantRole.ADMIN, status="removed")
    assert world.ask("GET", SUMMARY, user="sub_2")[0] == 200

    assert world.ask("POST", CHECKOUT, ORDER, user="sub_2") == FORBIDDEN
    assert world.actions() == [("billing.checkout.denied", "sub_2")]


def test_a_denial_stands_when_it_cannot_be_audited(world: BillingWorld) -> None:
    world.farm.dynamo.fail_next("transact_write_items", STORE_DOWN)
    assert world.ask("POST", PORTAL, user="outsider") == FORBIDDEN
    assert world.ask("POST", PORTAL, user="outsider", tenant="bad tenant") == FORBIDDEN


def test_nothing_happens_when_the_permission_cannot_be_audited(world: BillingWorld) -> None:
    world.farm.dynamo.fail_next("transact_write_items", STORE_DOWN)
    assert world.checkout()[0] == 503
    assert world.provider.customer_keys == []


@pytest.mark.parametrize("path", [SUMMARY, ENTITLEMENTS, PLANS])
@pytest.mark.parametrize("role", list(TenantRole))
def test_every_member_reads(path: str, role: TenantRole, world: BillingWorld) -> None:
    world.join("sub_2", role)
    assert world.ask("GET", path, user="sub_2")[0] == 200
    assert world.ask("GET", path, user="outsider") == FORBIDDEN


@pytest.mark.parametrize("operation", MUTATIONS)
def test_without_a_provider_the_reads_work_and_the_rest_is_503(
    operation: str, world: BillingWorld
) -> None:
    world.state.billing_gateway = None
    path, body = MUTATIONS[operation]

    assert world.ask("POST", path, body) == (503, {"detail": "billing_unavailable"})
    assert world.ask("POST", path, body, user="outsider") == FORBIDDEN
    status, summary = world.ask("GET", SUMMARY)
    assert (status, summary["self_service_available"]) == (200, False)
    assert world.ask("GET", ENTITLEMENTS)[0] == 200
    plans = world.ask("GET", PLANS)[1]["items"]
    assert [plan["offers"] for plan in plans] == [[], [], [], []]


@pytest.mark.parametrize(
    "change",
    [
        {"price_id": "price_secret"},
        {"customer_id": "cus_secret"},
        {"success_path": "https://evil.example/secret"},
        {"success_path": "//evil.example/secret"},
        {"cancel_path": "/other/secret"},
        {"plan_key": "secret"},
        {"currency": "secret"},
    ],
)
def test_the_client_cannot_choose_a_price_a_customer_or_an_address(
    change: dict[str, Any], world: BillingWorld
) -> None:
    status, answer = world.checkout(**change)

    assert status == 422
    assert "secret" not in json.dumps([error.get("input") for error in answer["detail"]])
    assert "evil" not in json.dumps(answer)
    assert world.provider.opened == []


@pytest.mark.parametrize("operation", ["checkout", "plan_change_preview", "plan_change"])
def test_the_name_of_an_unknown_field_is_not_echoed(operation: str, world: BillingWorld) -> None:
    path, body = MUTATIONS[operation]

    status, answer = world.ask("POST", path, {**body, "cus_SENTINEL": 1})

    assert status == 422
    assert [error["loc"] for error in answer["detail"]] == [["body"]]
    assert "cus_SENTINEL" not in json.dumps(answer)


@pytest.mark.parametrize(
    ("operation", "field"),
    [
        ("checkout", "plan_key"),
        ("checkout", "success_path"),
        ("plan_change_preview", "plan_key"),
        ("plan_change", "plan_key"),
    ],
)
def test_a_wrong_value_names_its_field_and_is_not_echoed(
    operation: str, field: str, world: BillingWorld
) -> None:
    path, body = MUTATIONS[operation]

    status, answer = world.ask("POST", path, {**body, field: "SENTINEL"})

    assert status == 422
    assert [error["loc"] for error in answer["detail"]] == [["body", field]]
    assert "SENTINEL" not in json.dumps(answer)


@pytest.mark.parametrize("code", list(BillingProviderErrorCode))
def test_a_provider_failure_never_shows_its_text(
    code: BillingProviderErrorCode, world: BillingWorld
) -> None:
    world.link()
    world.provider.failures["open_portal"] = [code]

    status, answer = world.ask("POST", PORTAL)

    retryable = {"connection_failed", "provider_unavailable", "rate_limited", "request_in_progress"}
    payment = {"payment_failed", "payment_needs_customer"}
    expected = 503 if code.value in retryable else 402 if code.value in payment else 409
    assert status == expected
    assert "fake provider" not in answer["detail"]


def test_the_portal_needs_a_customer_and_returns_to_our_page(world: BillingWorld) -> None:
    assert world.ask("POST", PORTAL) == (409, {"detail": "billing_customer_missing"})
    customer = world.link()
    assert world.ask("POST", PORTAL) == (201, {"url": f"https://portal.example/{customer}"})
    assert ("billing.portal.allowed", OWNER) in world.actions()
