import asyncio
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import traceback
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path

import anyio
import pytest
import stripe
from hypothesis import given
from hypothesis import strategies as st
from stripe._api_version import _ApiVersion

from limnopulse_core.adapters import stripe_billing
from limnopulse_core.adapters.stripe_billing import (
    PINNED_API_VERSION,
    CatalogPrice,
    PriceCatalog,
    StripeBillingConfig,
    StripeBillingProvider,
    StripeMode,
    api_version_matches,
    key_mode,
    parse_price_catalog,
    portal_violations,
)
from limnopulse_core.core.errors import (
    AuthError,
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    NotFoundError,
    ProviderEventRejected,
    ProviderEventRejection,
)
from limnopulse_core.domain.billing import (
    BillingCurrency,
    BillingInterval,
    InvoiceFacts,
    InvoiceState,
    SubscriptionEnd,
    SubscriptionFacts,
)
from limnopulse_core.repositories.billing import (
    BillingProvider,
    CheckoutRequest,
    CheckoutState,
    PlanChangeRequest,
    ScheduledPlan,
)
from tests.support import stripe_stub
from tests.support.billing_contract_kits import BILLING_PROVIDER_CONTRACT
from tests.support.billing_fakes import RETRYABLE_PROVIDER_ERRORS
from tests.support.billing_strategies import DAY_ZERO, day, invoice, subscription, subscriptions
from tests.support.package_imports import package_imports, package_sources
from tests.support.stripe_stub import PAGE_SIZE, Call, Document, StripeStub, StubTransport
from tests.support.stripe_world import (
    CATALOG,
    INVOICE_EVENT,
    NESTED,
    NESTED_OBJECT,
    SECRETS,
    StripeWorld,
    config,
    event_document,
    portal_document,
    price_document,
    seconds,
    signed,
    signed_text,
)

OPEN, PAID, VOID = InvoiceState.OPEN, InvoiceState.PAID, InvoiceState.VOID
PRIVATE = ("buyer@example.com", "private provider text", "sk_test_stub", *SECRETS)
FIRST = invoice(0, PAID, first=True, period_end=30, settled=0)
INSIDE = DAY_ZERO + timedelta(seconds=1)


@pytest.fixture
def world() -> StripeWorld:
    return StripeWorld()


async def _customer(world: StripeWorld, tenant: str = "tenant-1") -> str:
    return await world.provider.create_customer(tenant, idempotency_key=f"customer-{tenant}")


async def _subscribed(world: StripeWorld, *invoices: InvoiceFacts) -> tuple[str, Document]:
    customer = await _customer(world)
    facts = world.seed(customer, subscription(FIRST, *invoices))
    return customer, world.stub.objects[facts.subscription_id]


async def _only(world: StripeWorld, customer: str) -> SubscriptionFacts:
    (facts,) = (await world.provider.retrieve_evidence(customer)).subscriptions
    return facts


def _checkout(customer: str, **changes: str) -> CheckoutRequest:
    request = CheckoutRequest(
        tenant_id="tenant-1",
        provider_customer_id=customer,
        plan_version_id="farm@1",
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        success_url="https://app.example/ok",
        cancel_url="https://app.example/back",
        idempotency_key="request-1",
    )
    return replace(request, **changes)


def _change(
    customer: str, target: str = "starter@1", effective_at: datetime = day(30)
) -> PlanChangeRequest:
    return PlanChangeRequest(customer, "sub_a", target, effective_at)


@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
@pytest.mark.asyncio
async def test_the_adapter_passes_the_provider_kit(scenario, world: StripeWorld) -> None:
    assert isinstance(world.provider, BillingProvider)
    await scenario(world)


def test_the_pin_matches_the_sdk_and_a_drift_is_reported() -> None:
    assert PINNED_API_VERSION == "2026-12-16.endive"
    assert api_version_matches()
    assert not api_version_matches("2027-01-20.endive")


@pytest.mark.asyncio
async def test_every_request_sends_the_pinned_version(monkeypatch) -> None:
    monkeypatch.setattr(_ApiVersion, "CURRENT", "2027-01-20.endive")
    world = StripeWorld()
    customer, _ = await _subscribed(world)
    await world.provider.retrieve_evidence(customer)

    assert len(world.stub.calls) >= 6
    assert {call.headers["Stripe-Version"] for call in world.stub.calls} == {PINNED_API_VERSION}


def test_the_default_transport_has_a_bounded_attempt(monkeypatch) -> None:
    seen = []

    class Recorder(stripe.RequestsClient):
        def __init__(self, **options) -> None:
            seen.append(options)
            super().__init__(**options)

    monkeypatch.setattr(stripe, "RequestsClient", Recorder)
    StripeBillingProvider(config())

    ((connect, read),) = [options["timeout"] for options in seen]
    assert 0 < connect + read <= 10


@pytest.mark.parametrize(
    ("key", "mode"),
    [
        ("sk_test_1", StripeMode.TEST),
        ("rk_test_1", StripeMode.TEST),
        ("rkcs_test_1", StripeMode.TEST),
        ("sk_live_1", StripeMode.LIVE),
        ("rk_live_1", StripeMode.LIVE),
        ("pk_live_1", None),
        ("sk_live_", None),
        (" sk_live_1", None),
        ("", None),
    ],
)
def test_the_key_prefix_gives_the_mode(key: str, mode: StripeMode | None) -> None:
    assert key_mode(key) is mode


@given(st.text())
def test_key_mode_is_total(key: str) -> None:
    mode = key_mode(key)
    assert mode is None or f"_{mode.value}_" in key


@pytest.mark.parametrize(
    "changes",
    [
        {"mode": StripeMode.LIVE},
        {"secret_key": "sk_live_private"},
        {"secret_key": "private"},
        {"webhook_secrets": ("whsec_1", "whsec_2", "whsec_3")},
        {"webhook_secrets": ("private",)},
        {"webhook_secrets": ("whsec_",)},
        {"webhook_secrets": ("whsec_ ",)},
        {"webhook_secrets": ("whsec_\n",)},
        {"webhook_secrets": ("whsec_1", "whsec_private\n")},
    ],
)
def test_a_wrong_configuration_is_refused_without_an_echo(changes: dict[str, object]) -> None:
    with pytest.raises(ValueError) as caught:
        config(**changes)
    assert "private" not in str(caught.value)


def test_the_configuration_hides_its_secrets() -> None:
    assert not any(secret in repr(config()) for secret in PRIVATE)


def _price(**changes: object) -> dict[str, object]:
    return {
        "price_id": "price_1",
        "plan_version_id": "farm@1",
        "interval": "month",
        "currency": "BRL",
        **changes,
    }


def test_the_price_catalog_is_parsed_and_keeps_retired_prices() -> None:
    catalog = parse_price_catalog(json.dumps([_price(), _price(price_id="price_0", offered=False)]))

    assert catalog.offered("farm@1", BillingInterval.MONTH, BillingCurrency.BRL).price_id == (
        "price_1"
    )
    assert catalog.known("price_0").plan_version_id == "farm@1"
    with pytest.raises(NotFoundError):
        catalog.offered("farm@1", BillingInterval.YEAR, BillingCurrency.BRL)
    with pytest.raises(BillingProviderError):
        catalog.known("price_2")


@pytest.mark.parametrize(
    "document",
    [
        "{}",
        "not json",
        json.dumps([_price(extra=1)]),
        json.dumps([_price(plan_version_id="unknown@1")]),
        json.dumps([_price(currency="EUR")]),
        json.dumps([_price(), _price()]),
        json.dumps([_price(), _price(price_id="price_2")]),
    ],
)
def test_a_wrong_price_catalog_is_refused(document: str) -> None:
    with pytest.raises(ValueError):
        parse_price_catalog(document)


@given(
    st.lists(
        st.builds(
            CatalogPrice,
            price_id=st.from_regex(r"\Aprice_[a-z0-9]{1,8}\Z"),
            plan_version_id=st.sampled_from(["starter@1", "farm@1", "enterprise@7"]),
            interval=st.sampled_from(BillingInterval),
            currency=st.sampled_from(BillingCurrency),
        ),
        unique_by=(
            lambda price: price.price_id,
            lambda price: (price.plan_version_id, price.interval, price.currency),
        ),
    )
)
def test_a_price_and_its_plan_name_each_other(prices: list[CatalogPrice]) -> None:
    text = json.dumps([price.model_dump(mode="json") for price in prices])
    catalog = parse_price_catalog(text)

    assert catalog == PriceCatalog(tuple(prices))
    for price in prices:
        offered = catalog.offered(price.plan_version_id, price.interval, price.currency)
        assert offered == catalog.known(price.price_id) == price


@pytest.mark.asyncio
async def test_a_lost_response_creates_one_checkout_session(world: StripeWorld) -> None:
    customer = await _customer(world)
    world.stub.lose_responses = 1
    first = await world.provider.open_checkout(_checkout(customer))
    world.stub.lose_responses = 3
    with pytest.raises(BillingProviderError) as lost:
        await world.provider.open_checkout(_checkout(customer))
    again = await world.provider.open_checkout(_checkout(customer))

    assert lost.value.retryable
    assert first == again
    sessions = [
        item for item in world.stub.objects.values() if item["object"] == "checkout.session"
    ]
    assert len(sessions) == 1


def _fail_the_read_back(world: StripeWorld, failure: stripe.StripeError) -> None:
    def fail(call: Call) -> None:
        if call.method == "get" and call.path.startswith("/v1/checkout/sessions/"):
            raise failure

    world.stub.before = fail


@pytest.mark.parametrize(
    "failure",
    [
        *(
            pytest.param(stripe.APIError("down", http_status=status), id=str(status))
            for status in (200, 424, 500, 503)
        ),
        pytest.param(
            stripe.InvalidRequestError(
                "gone",
                "id",
                code="resource_missing",
                http_status=404,
                json_body={"error": {"code": "resource_missing"}},
            ),
            id="404",
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_session_that_cannot_be_read_back_is_found_again_with_its_key(
    world: StripeWorld, failure: stripe.StripeError
) -> None:
    customer = await _customer(world)

    _fail_the_read_back(world, failure)
    with pytest.raises(BillingProviderError) as lost:
        await world.provider.open_checkout(_checkout(customer))
    world.stub.before = None
    again = await world.provider.open_checkout(_checkout(customer))

    assert (lost.value.code, lost.value.retryable) == (
        BillingProviderErrorCode.CONNECTION_FAILED,
        True,
    )
    sessions = [name for name in world.stub.objects if name.startswith("cs_")]
    assert sessions == [again.session_id]


@pytest.mark.asyncio
async def test_refused_credentials_on_the_read_back_are_not_a_lost_connection(
    world: StripeWorld,
) -> None:
    customer = await _customer(world)

    _fail_the_read_back(world, stripe.AuthenticationError("no", http_status=401))
    with pytest.raises(BillingProviderError) as refused:
        await world.provider.open_checkout(_checkout(customer))

    assert (refused.value.code, refused.value.retryable) == (
        BillingProviderErrorCode.CREDENTIALS_REFUSED,
        False,
    )


@pytest.mark.asyncio
async def test_a_checkout_sends_the_catalog_price_and_no_personal_data(world: StripeWorld) -> None:
    customer = await _customer(world)
    await world.provider.open_checkout(
        _checkout(customer, idempotency_key="tenant-1:buyer@example.com")
    )
    call = world.stub.writes()[-1]

    assert call.params == {
        "mode": "subscription",
        "customer": customer,
        "client_reference_id": "tenant-1",
        "line_items": [{"price": "price_farm_month", "quantity": "1"}],
        "subscription_data": {"metadata": {"tenant_id": "tenant-1"}},
        "adaptive_pricing": {"enabled": "false"},
        "excluded_payment_method_types": ["pix"],
        "success_url": "https://app.example/ok",
        "cancel_url": "https://app.example/back",
    }
    key = call.headers["Idempotency-Key"]
    assert key.startswith("checkout-")
    assert len(key) <= 255
    assert "buyer" not in key


@pytest.mark.asyncio
async def test_one_caller_key_does_not_join_two_operations(world: StripeWorld) -> None:
    customer = await world.provider.create_customer("tenant-1", idempotency_key="same")
    await world.provider.open_checkout(_checkout(customer, idempotency_key="same"))

    keys = [call.headers["Idempotency-Key"] for call in world.stub.writes()]
    assert len(set(keys)) == 2


@pytest.mark.asyncio
async def test_a_checkout_key_belongs_to_one_tenant(world: StripeWorld) -> None:
    mine, theirs = await _customer(world), await _customer(world, "tenant-2")
    first = await world.provider.open_checkout(_checkout(mine))
    second = await world.provider.open_checkout(_checkout(theirs, tenant_id="tenant-2"))
    third = await world.provider.open_checkout(
        _checkout(mine, tenant_id="tenant-1r", idempotency_key="equest-1")
    )
    assert len({first.session_id, second.session_id, third.session_id}) == 3


@pytest.mark.parametrize("status", ["expired", "complete"])
@pytest.mark.asyncio
async def test_a_replayed_session_that_closed_is_not_returned_as_open(
    world: StripeWorld, status: str
) -> None:
    customer = await _customer(world)
    session = await world.provider.open_checkout(_checkout(customer))
    world.stub.objects[session.session_id].update(status=status, url=None)
    with pytest.raises(ConflictError):
        await world.provider.open_checkout(_checkout(customer))
    again = await world.provider.open_checkout(_checkout(customer, idempotency_key="request-2"))
    assert again.session_id != session.session_id


@pytest.mark.asyncio
async def test_an_unsold_plan_is_not_found_before_any_request(world: StripeWorld) -> None:
    with pytest.raises(NotFoundError):
        await world.provider.open_checkout(_checkout("cus_1", plan_version_id="trial@1"))
    assert world.stub.calls == []


@pytest.mark.asyncio
async def test_a_price_missing_at_the_provider_is_a_configuration_fault(
    world: StripeWorld,
) -> None:
    customer = await _customer(world)
    del world.stub.prices["price_farm_month"]
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.open_checkout(_checkout(customer))
    assert (caught.value.retryable, caught.value.code) == (False, "object_missing")


@pytest.mark.parametrize("url", ["https://", "//app.example", "https:app.example", ""])
@pytest.mark.asyncio
async def test_a_redirect_needs_a_host(world: StripeWorld, url: str) -> None:
    with pytest.raises(ValueError):
        await world.provider.open_checkout(_checkout("cus_1", success_url=url))


@pytest.mark.asyncio
async def test_expiring_is_repeatable_and_refuses_a_complete_session(world: StripeWorld) -> None:
    customer = await _customer(world)
    session = await world.provider.open_checkout(_checkout(customer))
    assert await world.provider.read_checkout(session.session_id) is CheckoutState.OPEN
    world.stub.failures.append(_answer(400, kind="invalid_request_error"))
    with pytest.raises(BillingProviderError):
        await world.provider.expire_checkout(session.session_id)
    await world.provider.expire_checkout(session.session_id)
    await world.provider.expire_checkout(session.session_id)
    assert await world.provider.read_checkout(session.session_id) is CheckoutState.EXPIRED

    world.stub.objects[session.session_id]["status"] = "complete"
    with pytest.raises(ConflictError):
        await world.provider.expire_checkout(session.session_id)
    assert await world.provider.read_checkout(session.session_id) is CheckoutState.COMPLETE

    with pytest.raises(BillingProviderError) as absent:
        await world.provider.read_checkout("cs_absent")
    assert (absent.value.retryable, absent.value.code) == (False, "object_missing")

    world.stub.objects[session.session_id]["status"] = "new"
    with pytest.raises(BillingProviderError):
        await world.provider.read_checkout(session.session_id)


@pytest.mark.parametrize(
    ("changes", "violation"),
    [
        ({"active": False}, "inactive"),
        ({"subscription_update": {"enabled": True}}, "subscription_update"),
        ({"subscription_pause": {"enabled": True}}, "subscription_pause"),
        ({"customer_update": {"enabled": True}}, "customer_update"),
        (
            {"subscription_cancel": {"enabled": False, "mode": "at_period_end"}},
            "subscription_cancel",
        ),
        ({"subscription_cancel": {"enabled": True, "mode": "immediately"}}, "subscription_cancel"),
        ({"subscription_cancel": {"enabled": True, "mode": "later"}}, "subscription_cancel"),
    ],
)
@pytest.mark.asyncio
async def test_a_portal_that_allows_more_than_the_policy_is_refused(
    world: StripeWorld, changes: Document, violation: str
) -> None:
    customer = await _customer(world)
    assert await world.provider.open_portal(customer, return_url="https://app.example")
    document = portal_document(**changes)
    world.stub.add(document)
    before = len(world.stub.writes())

    configuration = stripe.billing_portal.Configuration.construct_from(document, "k")
    assert portal_violations(configuration) == (violation,)
    with pytest.raises(BillingProviderError, match=violation) as caught:
        await world.provider.open_portal(customer, return_url="https://app.example")
    assert not caught.value.retryable
    assert len(world.stub.writes()) == before


@pytest.mark.asyncio
async def test_a_portal_without_the_pause_feature_is_accepted(world: StripeWorld) -> None:
    customer = await _customer(world)
    document = portal_document()
    del document["features"]["subscription_pause"]
    world.stub.add(document)
    assert await world.provider.open_portal(customer, return_url="https://app.example")

    del document["features"]["subscription_update"]
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.open_portal(customer, return_url="https://app.example")
    assert (caught.value.retryable, caught.value.code) == (False, "invalid_facts")


@pytest.mark.asyncio
async def test_a_portal_session_names_the_checked_configuration(world: StripeWorld) -> None:
    customer = await _customer(world)
    await world.provider.open_portal(customer, return_url="https://app.example")

    assert [call.path for call in world.stub.calls[-2:]] == [
        "/v1/billing_portal/configurations/bpc_1",
        "/v1/billing_portal/sessions",
    ]
    assert world.stub.calls[-1].params["configuration"] == "bpc_1"
    await world.provider.open_portal(customer, return_url="https://app.example")
    first, second = (call.headers["Idempotency-Key"] for call in world.stub.writes()[-2:])
    assert first != second
    with pytest.raises(NotFoundError):
        await world.provider.open_portal("cus_absent", return_url="https://app.example")


@pytest.mark.asyncio
async def test_a_missing_portal_configuration_is_a_permanent_error() -> None:
    world = StripeWorld(config=config(portal_configuration_id=None))
    with pytest.raises(BillingProviderError):
        await world.provider.open_portal("cus_1", return_url="https://app.example")
    absent = StripeWorld(config=config(portal_configuration_id="bpc_absent"))
    with pytest.raises(BillingProviderError):
        await absent.provider.open_portal("cus_1", return_url="https://app.example")


@given(st.data())
def test_the_evidence_gives_back_every_seeded_fact(data: st.DataObject) -> None:
    asyncio.run(_seeded_facts_come_back(data))


async def _seeded_facts_come_back(data: st.DataObject) -> None:
    world = StripeWorld()
    mine, theirs = await _customer(world), await _customer(world, "tenant-2")
    names = data.draw(st.lists(st.sampled_from(["sub_a", "sub_b", "sub_c"]), unique=True))
    seeded = [world.seed(mine, data.draw(subscriptions(name, 60))) for name in names]
    other = world.seed(theirs, data.draw(subscriptions("sub_other", 60)))
    world.at = day(61)

    seen = await world.provider.retrieve_evidence(mine)
    expected = sorted(seeded, key=lambda facts: (facts.created_at, facts.subscription_id))
    assert seen.subscriptions == tuple(expected)
    assert seen.retrieved_at == day(61)
    assert (await world.provider.retrieve_evidence(theirs)).subscriptions == (other,)


@pytest.mark.asyncio
async def test_the_retrieval_instant_is_before_the_first_request(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)

    def advance(call: Call) -> None:
        world.at += timedelta(minutes=1)

    world.stub.before = advance
    seen = await world.provider.retrieve_evidence(customer)
    assert seen.retrieved_at == DAY_ZERO
    assert world.at > DAY_ZERO


@pytest.mark.asyncio
async def test_long_payment_and_line_lists_are_read_to_the_end(world: StripeWorld) -> None:
    open_invoice = invoice(1, period_end=60)
    customer, _ = await _subscribed(world, open_invoice)
    stored = world.stub.objects[open_invoice.invoice_id]
    (first,) = stored["payments"]
    world.stub.objects["pi_late"] = {
        **world.stub.objects[first["payment"]["payment_intent"]],
        "id": "pi_late",
        "status": "processing",
    }
    stored["payments"] = [
        {**first, "id": "inpay_1", "status": "canceled"},
        {**first, "id": "inpay_2", "status": "canceled"},
        {
            **first,
            "id": "inpay_3",
            "payment": {"type": "payment_intent", "payment_intent": "pi_late"},
        },
    ]
    stored["attempted"] = True

    seen = (await _only(world, customer)).invoices[1]
    assert (seen.settling, seen.attempt_failed, seen.period_end) == (True, False, day(60))


@pytest.mark.parametrize(
    ("parent", "end"),
    [
        ({"type": "invoice_item_details", "invoice_item_details": {"proration": False}}, 60),
        ({"type": "invoice_item_details", "invoice_item_details": {"proration": True}}, 365),
        ({"type": "subscription_item_details", "subscription_item_details": {}}, 365),
        (None, 60),
    ],
)
@pytest.mark.asyncio
async def test_a_one_off_line_does_not_extend_the_paid_service(
    world: StripeWorld, parent: Document | None, end: int
) -> None:
    renewal = invoice(1, PAID, period_end=60, settled=30)
    customer, _ = await _subscribed(world, renewal)
    lines = world.stub.objects[renewal.invoice_id]["lines"]
    period = {"start": seconds(day(30)), "end": seconds(day(365))}
    lines.append({**lines[0], "id": "il_extra", "parent": parent, "period": period})
    assert (await _only(world, customer)).invoices[1].period_end == day(end)


def _intent_change(world: StripeWorld, facts: InvoiceFacts, **changes: object) -> None:
    world.stub.objects[f"pi_{facts.invoice_id}"].update(changes)
    world.stub.objects[facts.invoice_id]["attempted"] = True


VOUCHER = {"type": "boleto_display_details"}


@pytest.mark.parametrize(
    ("status", "action", "settling", "failed"),
    [
        ("processing", None, True, False),
        ("succeeded", None, True, False),
        ("requires_payment_method", None, False, True),
        ("requires_action", {"type": "use_stripe_sdk"}, False, True),
        ("requires_action", None, False, True),
        ("requires_action", VOUCHER, False, False),
        ("requires_action", {"type": "pix_display_qr_code"}, False, False),
    ],
)
@pytest.mark.asyncio
async def test_an_attempted_open_invoice_follows_its_payment(
    world: StripeWorld, status: str, action: Document | None, settling: bool, failed: bool
) -> None:
    renewal = invoice(1, period_end=60)
    customer, _ = await _subscribed(world, renewal)
    _intent_change(world, renewal, status=status, next_action=action)

    seen = (await _only(world, customer)).invoices[1]
    assert (seen.settling, seen.attempt_failed) == (settling, failed)


@pytest.mark.asyncio
async def test_an_invoice_without_an_attempt_is_neither_settling_nor_failed(
    world: StripeWorld,
) -> None:
    customer, _ = await _subscribed(world, invoice(1, period_end=60))
    seen = (await _only(world, customer)).invoices[1]
    assert (seen.settling, seen.attempt_failed) == (False, False)


@pytest.mark.parametrize("state", [PAID, VOID])
@pytest.mark.asyncio
async def test_a_failed_attempt_is_remembered_after_the_settlement(
    world: StripeWorld, state: InvoiceState
) -> None:
    renewal = invoice(1, state, period_end=60, settled=40)
    customer, _ = await _subscribed(world, renewal)
    assert not (await _only(world, customer)).invoices[1].attempt_failed
    world.stub.objects[renewal.invoice_id]["attempt_count"] = 2
    assert (await _only(world, customer)).invoices[1].attempt_failed


@pytest.mark.asyncio
async def test_an_error_kept_on_the_payment_is_a_failed_attempt(world: StripeWorld) -> None:
    renewal = invoice(1, period_end=60)
    customer, _ = await _subscribed(world, renewal)
    _intent_change(world, renewal, status="processing", last_payment_error={"code": "x"})
    seen = (await _only(world, customer)).invoices[1]
    assert (seen.settling, seen.attempt_failed) == (True, True)


@pytest.mark.asyncio
async def test_a_payment_absent_from_the_customer_list_is_retrieved(world: StripeWorld) -> None:
    renewal = invoice(1, period_end=60)
    customer, _ = await _subscribed(world, renewal)
    _intent_change(world, renewal, status="processing", customer=None)
    assert (await _only(world, customer)).invoices[1].settling


@pytest.mark.asyncio
async def test_drafts_and_invoices_of_no_subscription_are_left_out(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world, invoice(1, period_end=60), invoice(2, period_end=90))
    world.stub.objects["in_sub_a_1"]["status"] = "draft"
    world.stub.objects["in_sub_a_2"]["parent"] = None
    assert (await _only(world, customer)).invoices == (FIRST,)


@pytest.mark.parametrize("status", ["trialing", "active", "past_due", "unpaid", "paused"])
@pytest.mark.asyncio
async def test_a_live_status_has_no_end(world: StripeWorld, status: str) -> None:
    customer, stored = await _subscribed(world)
    stored["status"] = status
    assert (await _only(world, customer)).live


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        ("cancellation_requested", SubscriptionEnd.CUSTOMER),
        ("payment_failed", SubscriptionEnd.NON_PAYMENT),
        ("payment_disputed", SubscriptionEnd.OTHER),
        ("canceled_by_retention_policy", SubscriptionEnd.OTHER),
        (None, SubscriptionEnd.OTHER),
    ],
)
@pytest.mark.asyncio
async def test_the_end_reason_follows_the_cancellation(
    world: StripeWorld, reason: str | None, expected: SubscriptionEnd
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(
        status="canceled", ended_at=seconds(day(3)), cancellation_details={"reason": reason}
    )
    seen = await _only(world, customer)
    assert (seen.ended_at, seen.end_reason) == (day(3), expected)


@pytest.mark.parametrize("ended_at", [None, seconds(day(1))])
@pytest.mark.asyncio
async def test_a_subscription_that_never_started_does_not_block_the_evidence(
    world: StripeWorld, ended_at: int | None
) -> None:
    customer, _ = await _subscribed(world)
    healthy = await _only(world, customer)
    world.seed(
        customer,
        subscription(
            invoice(0, VOID, first=True, period_end=30, settled=1, subscription="sub_b"),
            name="sub_b",
        ),
    )
    stored = world.stub.objects["sub_b"]
    stored.update(status="incomplete_expired", ended_at=ended_at, canceled_at=ended_at)
    stored["items"]["data"][0]["price"] = {**world.stub.prices["price_farm_month"], "id": "old"}
    world.stub.objects["in_sub_b_0"]["status_transitions"] = {"paid_at": None, "voided_at": None}

    assert await _only(world, customer) == healthy
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(
            replace(_change(customer), provider_subscription_id="sub_b")
        )


async def _expired_beside_a_healthy_one(world: StripeWorld) -> tuple[str, SubscriptionFacts]:
    customer, _ = await _subscribed(world)
    healthy = await _only(world, customer)
    first = invoice(0, VOID, first=True, period_end=30, settled=1, subscription="sub_b")
    world.seed(customer, subscription(first, name="sub_b"))
    world.stub.objects["sub_b"]["status"] = "incomplete_expired"
    return customer, healthy


@pytest.mark.parametrize(
    ("name", "changes"),
    [
        ("in_sub_b_0", {"status": "paid"}),
        ("in_sub_b_0", {"payments": "paid"}),
        ("pi_in_sub_b_0", {"status": "succeeded"}),
        ("pi_in_sub_b_0", {"status": "succeeded", "customer": None}),
        ("ch_b", {"status": "succeeded"}),
    ],
)
@pytest.mark.asyncio
async def test_a_payment_on_an_expired_subscription_is_never_hidden(
    world: StripeWorld, name: str, changes: Document
) -> None:
    customer, healthy = await _expired_beside_a_healthy_one(world)
    world.stub.add(
        {
            "id": "ch_b",
            "object": "charge",
            "customer": customer,
            "payment_intent": "pi_in_sub_b_0",
            "status": "failed",
        }
    )
    assert await _only(world, customer) == healthy
    stored = world.stub.objects[name]
    if "payments" in changes:
        stored["payments"][0]["status"] = changes["payments"]
    else:
        stored.update(changes)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert (caught.value.retryable, caught.value.code) == (
        False,
        "payment_on_expired_subscription",
    )


async def _refuses_the_expired_payment(
    world: StripeWorld, customer: str
) -> pytest.ExceptionInfo[BillingProviderError]:
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert (caught.value.retryable, caught.value.code) == (
        False,
        "payment_on_expired_subscription",
    )
    return caught


def _charge_without_an_intent(world: StripeWorld, customer: str) -> Document:
    world.stub.objects["in_sub_b_0"]["payments"] = [
        {
            "id": "inpay_ch_b",
            "object": "invoice_payment",
            "status": "canceled",
            "payment": {"type": "charge", "charge": "ch_b"},
        }
    ]
    return world.stub.add(
        {
            "id": "ch_b",
            "object": "charge",
            "customer": customer,
            "payment_intent": None,
            "status": "succeeded",
            "metadata": {},
        }
    )


def _second_payment(world: StripeWorld, customer: str) -> Document:
    world.stub.objects["in_sub_b_0"]["payments"].append(
        {
            "id": "inpay_b_2",
            "object": "invoice_payment",
            "status": "paid",
            "payment": {"type": "payment_intent", "payment_intent": "pi_b_2"},
        }
    )
    return world.stub.add(
        {
            "id": "pi_b_2",
            "object": "payment_intent",
            "customer": customer,
            "status": "succeeded",
            "next_action": None,
            "last_payment_error": None,
            "metadata": {},
        }
    )


@pytest.mark.asyncio
async def test_a_charge_without_an_intent_on_an_expired_subscription_is_never_hidden(
    world: StripeWorld,
) -> None:
    customer, _ = await _expired_beside_a_healthy_one(world)
    _charge_without_an_intent(world, customer)
    await _refuses_the_expired_payment(world, customer)


@pytest.mark.asyncio
async def test_a_payment_on_a_later_page_of_an_expired_subscription_is_never_hidden(
    world: StripeWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    customer, _ = await _expired_beside_a_healthy_one(world)
    _second_payment(world, customer)
    monkeypatch.setattr(stripe_stub, "PAGE_SIZE", 1)
    await _refuses_the_expired_payment(world, customer)


@pytest.mark.asyncio
async def test_an_invoice_of_an_expired_subscription_belongs_to_the_mode(
    world: StripeWorld,
) -> None:
    customer, _ = await _expired_beside_a_healthy_one(world)
    world.stub.objects["in_sub_b_0"]["livemode"] = True
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert caught.value.code == "mode_mismatch"


@pytest.mark.asyncio
async def test_a_paid_one_off_invoice_does_not_stop_the_evidence(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    healthy = await _only(world, customer)
    one_off = deepcopy(world.stub.objects["in_sub_a_0"])
    world.stub.add({**one_off, "id": "in_one_off", "parent": None})
    assert await _only(world, customer) == healthy


SETTLED = {"billing_settled": "refunded to buyer@example.com"}


def _paid_in_place(world: StripeWorld, customer: str) -> str:
    world.stub.objects["in_sub_b_0"]["status"] = "paid"
    world.stub.objects["in_sub_b_0"]["payments"][0]["status"] = "paid"
    world.stub.objects["pi_in_sub_b_0"]["status"] = "succeeded"
    return "pi_in_sub_b_0"


def _paid_after_the_void(world: StripeWorld, customer: str) -> str:
    world.stub.objects["pi_in_sub_b_0"]["status"] = "succeeded"
    return "pi_in_sub_b_0"


def _paid_by_an_unlisted_intent(world: StripeWorld, customer: str) -> str:
    world.stub.objects["pi_in_sub_b_0"].update(status="succeeded", customer=None)
    return "pi_in_sub_b_0"


def _paid_by_a_charge(world: StripeWorld, customer: str) -> str:
    _charge_without_an_intent(world, customer)
    return "ch_b"


def _paid_by_an_unlisted_charge(world: StripeWorld, customer: str) -> str:
    _charge_without_an_intent(world, customer)["customer"] = None
    world.stub.objects["in_sub_b_0"]["payments"][0]["status"] = "paid"
    return "ch_b"


def _paid_outside_the_provider(world: StripeWorld, customer: str) -> str:
    world.stub.objects["in_sub_b_0"].update(status="paid", payments=[])
    return "in_sub_b_0"


def _paid_by_a_payment_record(world: StripeWorld, customer: str) -> str:
    world.stub.objects["in_sub_b_0"].update(status="paid")
    world.stub.objects["in_sub_b_0"]["payments"][0].update(
        status="paid", payment={"type": "payment_record", "payment_record": "pr_b"}
    )
    return "in_sub_b_0"


EXPIRED_PAYMENTS = (
    _paid_in_place,
    _paid_after_the_void,
    _paid_by_an_unlisted_intent,
    _paid_by_a_charge,
    _paid_by_an_unlisted_charge,
    _paid_outside_the_provider,
    _paid_by_a_payment_record,
)


@pytest.mark.parametrize("pay", EXPIRED_PAYMENTS, ids=lambda item: item.__name__)
@pytest.mark.asyncio
async def test_an_operator_settles_a_payment_on_an_expired_subscription(
    world: StripeWorld, pay: Callable[[StripeWorld, str], str]
) -> None:
    customer, healthy = await _expired_beside_a_healthy_one(world)
    paid = world.stub.objects[pay(world, customer)]
    await _refuses_the_expired_payment(world, customer)
    for metadata in ({"billing_settled": " "}, {"settled": "yes"}):
        paid["metadata"] = metadata
        await _refuses_the_expired_payment(world, customer)
    paid["metadata"] = SETTLED
    assert await _only(world, customer) == healthy


@given(
    pay=st.sampled_from(EXPIRED_PAYMENTS),
    other=st.dictionaries(
        st.text(min_size=1, max_size=40).filter(lambda key: key != "billing_settled"),
        st.text(max_size=20),
        max_size=3,
    ),
    mark=st.none() | st.sampled_from(["", " ", "\t\n"]) | st.text(max_size=20),
)
def test_only_a_mark_that_is_not_blank_settles_a_payment(
    pay: Callable[[StripeWorld, str], str], other: dict[str, str], mark: str | None
) -> None:
    async def read() -> bool:
        world = StripeWorld()
        customer, healthy = await _expired_beside_a_healthy_one(world)
        paid = world.stub.objects[pay(world, customer)]
        paid["metadata"] = other if mark is None else {**other, "billing_settled": mark}
        try:
            return await _only(world, customer) == healthy
        except BillingProviderError as error:
            assert error.code is BillingProviderErrorCode.PAYMENT_ON_EXPIRED_SUBSCRIPTION
            return False

    assert asyncio.run(read()) is bool(mark and mark.strip())


@pytest.mark.parametrize("marked", ["pi_in_sub_b_0", "pi_b_2", "in_sub_b_0"])
@pytest.mark.asyncio
async def test_an_unsettled_payment_beside_a_settled_one_is_never_hidden(
    world: StripeWorld, marked: str, caplog: pytest.LogCaptureFixture
) -> None:
    customer, healthy = await _expired_beside_a_healthy_one(world)
    _paid_in_place(world, customer)
    _second_payment(world, customer)
    world.stub.objects[marked]["metadata"] = SETTLED
    with caplog.at_level(logging.DEBUG):
        caught = await _refuses_the_expired_payment(world, customer)
    seen = caplog.text + "".join(traceback.format_exception(caught.value))
    assert not any(text in seen for text in SETTLED.values())
    for name in ("pi_in_sub_b_0", "pi_b_2"):
        world.stub.objects[name]["metadata"] = SETTLED
    assert await _only(world, customer) == healthy


@pytest.mark.asyncio
async def test_a_settled_mark_changes_nothing_on_a_subscription_in_service(
    world: StripeWorld,
) -> None:
    customer, _ = await _subscribed(world)
    healthy = await _only(world, customer)
    for name in ("in_sub_a_0", "pi_in_sub_a_0"):
        world.stub.objects[name]["metadata"] = SETTLED
    assert await _only(world, customer) == healthy


@pytest.mark.parametrize("status", ["processing", "requires_action", "canceled"])
@pytest.mark.asyncio
async def test_a_payment_that_was_not_taken_leaves_the_expired_subscription_out(
    world: StripeWorld, status: str
) -> None:
    customer, healthy = await _expired_beside_a_healthy_one(world)
    world.stub.objects["pi_in_sub_b_0"]["status"] = status
    assert await _only(world, customer) == healthy


@pytest.mark.parametrize(
    ("name", "changes"),
    [
        ("in_sub_a_0", {"attempt_count": None}),
        ("in_sub_a_0", {"created": None}),
        ("sub_a", {"created": None}),
        ("sub_a", {"created": 10**18}),
        ("sub_a", {"created": 10**30}),
    ],
)
@pytest.mark.asyncio
async def test_a_shape_outside_the_schema_has_a_closed_code(
    world: StripeWorld, name: str, changes: Document
) -> None:
    customer, _ = await _subscribed(world, invoice(1, period_end=60))
    world.stub.objects[name].update(changes)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert (caught.value.retryable, caught.value.code) == (False, "invalid_facts")
    assert caught.value.__context__ is None


@pytest.mark.asyncio
async def test_a_deleted_customer_is_never_empty_evidence(world: StripeWorld) -> None:
    customer = await _customer(world)
    assert (await world.provider.retrieve_evidence(customer)).subscriptions == ()
    world.stub.objects[customer] = {"id": customer, "object": "customer", "deleted": True}
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert (caught.value.retryable, caught.value.code) == (False, "customer_deleted")


@pytest.mark.parametrize(
    ("target", "changes", "code"),
    [
        ("sub_a", {"status": "frozen"}, "unknown_subscription_status"),
        ("sub_a", {"status": "canceled"}, "missing_end_instant"),
        (
            "sub_a",
            {"status": "canceled", "ended_at": 1, "cancellation_details": {"reason": "new"}},
            "unknown_end_reason",
        ),
        ("sub_a", {"livemode": True}, "mode_mismatch"),
        ("sub_a", {"currency": "usd"}, "price_catalog_mismatch"),
        ("in_sub_a_0", {"status": "lost"}, "unknown_invoice_status"),
        ("in_sub_a_0", {"status": None}, "unknown_invoice_status"),
        ("in_sub_a_0", {"livemode": True}, "mode_mismatch"),
        (
            "in_sub_a_0",
            {"status_transitions": {"paid_at": None, "voided_at": None}},
            "missing_settlement_instant",
        ),
    ],
)
@pytest.mark.asyncio
async def test_an_unknown_answer_is_an_error_and_never_a_default(
    world: StripeWorld, target: str, changes: Document, code: str
) -> None:
    customer, _ = await _subscribed(world)
    world.stub.objects[target].update(changes)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert (caught.value.retryable, caught.value.code) == (False, code)


@pytest.mark.parametrize(
    ("change", "code"),
    [
        (lambda items: items["data"].append(items["data"][0]), "unexpected_subscription_items"),
        (lambda items: items["data"].clear(), "unexpected_subscription_items"),
        (lambda items: items.update(has_more=True), "unexpected_subscription_items"),
        (
            lambda items: items["data"][0].update(price={**items["data"][0]["price"], "id": "p"}),
            "unknown_price",
        ),
        (
            lambda items: items["data"][0]["price"]["recurring"].update(interval_count=3),
            "price_catalog_mismatch",
        ),
    ],
)
@pytest.mark.asyncio
async def test_an_item_outside_the_catalog_is_an_error(world: StripeWorld, change, code) -> None:
    customer, stored = await _subscribed(world)
    change(stored["items"])
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert caught.value.code == code


@pytest.mark.asyncio
async def test_facts_outside_the_contract_do_not_echo_the_answer(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world, invoice(1, period_end=60))
    world.stub.objects["in_sub_a_1"]["billing_reason"] = "subscription_create"
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence(customer)
    assert caught.value.code == "invalid_facts"
    assert caught.value.__context__ is None


@pytest.mark.asyncio
async def test_an_upgrade_bills_the_previewed_proration(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    world.at = day(10)
    change = _change(customer, "pro@1", day(10))
    preview = await world.provider.preview_plan_change(change)
    previewed = world.stub.calls[-1].params["subscription_details"]
    assert preview.amount_due_minor == 4_500
    assert stored["items"]["data"][0]["price"]["id"] == "price_farm_month"

    await world.provider.schedule_plan_change(change, idempotency_key="c1")
    await world.provider.schedule_plan_change(change, idempotency_key="c1")
    sent = world.stub.writes()[-1].params
    assert sent == {
        "items": [{"id": "si_sub_a", "price": "price_pro_month", "quantity": "1"}],
        "payment_behavior": "error_if_incomplete",
        "proration_behavior": "always_invoice",
        "proration_date": str(seconds(day(10))),
    }
    assert previewed == {
        name: sent[name] for name in ("items", "proration_behavior", "proration_date")
    }
    assert (await _only(world, customer)).plan_version_id == "pro@1"
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(
            replace(change, target_plan_version_id="starter@1"), idempotency_key="c1"
        )


@pytest.mark.asyncio
async def test_a_plan_change_keeps_the_quantity(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    stored["items"]["data"][0]["quantity"] = 3
    upgrade = _change(customer, "pro@1", INSIDE)
    await world.provider.preview_plan_change(upgrade)
    (previewed,) = world.stub.calls[-1].params["subscription_details"]["items"]
    await world.provider.schedule_plan_change(upgrade, idempotency_key="c1")
    assert (previewed["quantity"], stored["items"]["data"][0]["quantity"]) == ("3", 3)

    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c2")
    phases = world.stub.writes()[-1].params["phases"]
    assert {phase["items"][0]["quantity"] for phase in phases} == {"3"}


@pytest.mark.parametrize(("stored_quantity", "sent"), [(0, "0"), (None, "1")])
@pytest.mark.asyncio
async def test_only_an_absent_quantity_becomes_one(
    world: StripeWorld, stored_quantity: int | None, sent: str
) -> None:
    customer, stored = await _subscribed(world)
    upgrade = _change(customer, "pro@1", INSIDE)
    item = stored["items"]["data"][0]
    item["quantity"] = stored_quantity
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    phases = world.stub.writes()[-1].params["phases"]
    assert {phase["items"][0]["quantity"] for phase in phases} == {sent}
    await world.provider.schedule_plan_change(_change(customer, "farm@1"), idempotency_key="c2")

    item["quantity"] = stored_quantity
    await world.provider.preview_plan_change(upgrade)
    (previewed,) = world.stub.calls[-1].params["subscription_details"]["items"]
    await world.provider.schedule_plan_change(upgrade, idempotency_key="c3")
    (charged,) = world.stub.writes()[-1].params["items"]
    assert (previewed["quantity"], charged["quantity"]) == (sent, sent)


@pytest.mark.parametrize("target", ["starter@1", "pro@1", "farm@1"])
@pytest.mark.asyncio
async def test_a_schedule_that_ends_the_subscription_takes_no_plan_change(
    world: StripeWorld, target: str
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]
    schedule["end_behavior"] = "cancel"
    before = len(world.stub.writes())
    for effective_at in (day(30), INSIDE):
        change = _change(customer, target, effective_at)
        with pytest.raises(ConflictError):
            await world.provider.preview_plan_change(change)
        with pytest.raises(ConflictError):
            await world.provider.schedule_plan_change(change, idempotency_key="c2")
    assert len(world.stub.writes()) == before
    assert (schedule["status"], schedule["end_behavior"]) == ("active", "cancel")


@pytest.mark.parametrize("attached", [False, True])
@pytest.mark.asyncio
async def test_a_paid_upgrade_is_not_reverted_by_an_earlier_downgrade(
    world: StripeWorld, attached: bool
) -> None:
    customer, stored = await _subscribed(world)
    if attached:
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    item = stored["items"]["data"][0]

    def upgrade_lands(call: Call) -> None:
        if not call.path.startswith("/v1/subscription_schedules"):
            return
        item["price"] = world.stub.prices["price_pro_month"]
        if attached:
            running = world.stub.objects[stored["schedule"]]["phases"][0]
            running["items"][0]["price"] = "price_pro_month"

    world.stub.before = upgrade_lands
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c2")
    assert item["price"]["id"] == "price_pro_month"


@pytest.mark.asyncio
async def test_a_replayed_downgrade_that_was_removed_is_not_confirmed(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    world.stub.before = lambda call: setattr(
        world.stub, "lose_responses", int(call.path.startswith("/v1/subscription_schedules/"))
    )
    with pytest.raises(BillingProviderError) as lost:
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    assert lost.value.retryable
    world.stub.before, world.stub.lose_responses = None, 0
    assert await world.scheduled_plan_change("sub_a") == _change(customer)
    await world.provider.schedule_plan_change(_change(customer, "farm@1"), idempotency_key="c2")
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    assert await world.scheduled_plan_change("sub_a") is None


@pytest.mark.asyncio
async def test_an_upgrade_key_belongs_to_one_target(world: StripeWorld) -> None:
    customer = await _customer(world)
    world.seed(customer, subscription(FIRST, plan="starter@1"))
    change = _change(customer, "farm@1", INSIDE)
    await world.provider.schedule_plan_change(change, idempotency_key="c1")
    with pytest.raises(ConflictError, match="idempotency key"):
        await world.provider.schedule_plan_change(
            replace(change, target_plan_version_id="pro@1"), idempotency_key="c1"
        )
    assert (await _only(world, customer)).plan_version_id == "farm@1"


@pytest.mark.asyncio
async def test_a_cheaper_plan_never_starts_inside_the_period(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    before = len(world.stub.writes())
    change = _change(customer, "starter@1", INSIDE)
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(change)
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(change, idempotency_key="c1")
    assert len(world.stub.writes()) == before


@pytest.mark.parametrize("state", [OPEN, InvoiceState.UNCOLLECTIBLE])
@pytest.mark.asyncio
async def test_a_dearer_plan_waits_until_the_subscription_owes_nothing(
    world: StripeWorld, state: InvoiceState
) -> None:
    customer, _ = await _subscribed(
        world,
        invoice(1, state, period_end=30),
        invoice(2, PAID, period_end=30, settled=0),
        invoice(3, PAID, period_end=30, settled=0),
    )
    upgrade = _change(customer, "pro@1", INSIDE)
    before = len(world.stub.writes())
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(upgrade)
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(upgrade, idempotency_key="c1")
    assert len(world.stub.writes()) == before

    for target in ("pro@1", "starter@1"):
        await world.provider.preview_plan_change(_change(customer, target))
        await world.provider.schedule_plan_change(_change(customer, target), idempotency_key=target)
        assert await world.scheduled_plan_change("sub_a") == _change(customer, target)
    await world.provider.schedule_plan_change(_change(customer, "farm@1"), idempotency_key="keep")
    assert await world.scheduled_plan_change("sub_a") is None

    world.stub.objects["in_sub_a_1"]["status"] = "void"
    await world.provider.schedule_plan_change(upgrade, idempotency_key="c1")
    assert world.stub.writes()[-1].path == "/v1/subscriptions/sub_a"


@pytest.mark.asyncio
async def test_a_debt_of_another_subscription_does_not_stop_an_upgrade(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    world.seed(
        customer,
        subscription(
            invoice(0, OPEN, first=True, period_end=30, subscription="sub_b"), name="sub_b"
        ),
    )
    await world.provider.schedule_plan_change(
        _change(customer, "pro@1", INSIDE), idempotency_key="c1"
    )


@pytest.mark.asyncio
async def test_a_retry_of_an_applied_upgrade_ignores_a_later_debt(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world, invoice(1, period_end=30))
    world.stub.objects["in_sub_a_1"]["status"] = "void"
    upgrade = _change(customer, "pro@1", INSIDE)
    await world.provider.schedule_plan_change(upgrade, idempotency_key="c1")
    world.stub.objects["in_sub_a_1"]["status"] = "open"
    await world.provider.schedule_plan_change(upgrade, idempotency_key="c1")


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        ({"livemode": True}, "mode_mismatch"),
        ({"currency": "usd"}, "price_catalog_mismatch"),
        ({"recurring": None}, "price_catalog_mismatch"),
        ({"unit_amount": None}, "price_without_amount"),
    ],
)
@pytest.mark.asyncio
async def test_an_upgrade_price_must_match_the_catalog(
    world: StripeWorld, changes: Document, code: str
) -> None:
    customer, _ = await _subscribed(world)
    world.stub.prices["price_pro_month"].update(changes)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.preview_plan_change(_change(customer, "pro@1", INSIDE))
    assert caught.value.code == code


@pytest.mark.asyncio
async def test_a_partly_paid_invoice_is_not_settling(world: StripeWorld) -> None:
    renewal = invoice(1, period_end=60)
    customer, _ = await _subscribed(world, renewal)
    _intent_change(world, renewal, status="succeeded")
    world.stub.objects[renewal.invoice_id]["payments"][0]["status"] = "paid"
    seen = (await _only(world, customer)).invoices[1]
    assert (seen.settling, seen.attempt_failed) == (False, True)


@pytest.mark.parametrize(
    ("decline", "code"),
    [
        (("card_declined", "insufficient_funds"), "payment_failed"),
        (("card_declined", "authentication_required"), "payment_needs_customer"),
        (("authentication_required", None), "payment_needs_customer"),
        (("invoice_payment_intent_requires_action", None), "payment_needs_customer"),
        (("a_new_code", None), "payment_failed"),
    ],
)
@pytest.mark.asyncio
async def test_a_declined_upgrade_changes_nothing(
    world: StripeWorld, decline: tuple[str, str | None], code: str
) -> None:
    customer, _ = await _subscribed(world)
    before = await _only(world, customer)
    world.stub.decline = decline
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.schedule_plan_change(
            _change(customer, "pro@1", INSIDE), idempotency_key="c1"
        )
    assert (caught.value.retryable, caught.value.code) == (False, code)
    assert await _only(world, customer) == before


@pytest.mark.asyncio
async def test_a_downgrade_keeps_the_running_phase(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    preview = await world.provider.preview_plan_change(_change(customer))
    assert preview.amount_due_minor == 1_000
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")

    kept = {"metadata": {"tenant_id": "tenant-1"}, "default_payment_method": "pm_1"}
    assert world.stub.writes()[-1].params == {
        "end_behavior": "release",
        "proration_behavior": "none",
        "phases": [
            {
                **kept,
                "items": [{"price": "price_farm_month", "quantity": "1"}],
                "start_date": str(seconds(DAY_ZERO)),
                "end_date": str(seconds(day(30))),
            },
            {
                **kept,
                "items": [{"price": "price_starter_month", "quantity": "1"}],
                "proration_behavior": "none",
                "duration": {"interval": "month", "interval_count": "1"},
            },
        ],
    }
    assert (await _only(world, customer)).plan_version_id == "farm@1"


@pytest.mark.asyncio
async def test_a_downgrade_keeps_the_discounts_and_taxes_of_the_phase(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    name = world.stub.objects["sub_a"]["schedule"]
    world.stub.objects[name]["phases"][0].update(
        discounts=[
            {"discount": "di_1", "coupon": None, "promotion_code": None},
            {"discount": None, "coupon": None, "promotion_code": "promo_1"},
            {"discount": None, "coupon": "co_1", "promotion_code": None},
        ],
        default_tax_rates=[{"id": "txr_1", "object": "tax_rate"}],
        automatic_tax={"enabled": True},
        collection_method="charge_automatically",
    )
    await world.provider.schedule_plan_change(_change(customer, "pro@1"), idempotency_key="c2")

    for phase in world.stub.writes()[-1].params["phases"]:
        assert phase["discounts"] == [
            {"discount": "di_1"},
            {"promotion_code": "promo_1"},
            {"coupon": "co_1"},
        ]
        assert phase["default_tax_rates"] == ["txr_1"]
        assert phase["automatic_tax"] == {"enabled": "true"}
        assert phase["collection_method"] == "charge_automatically"


@pytest.mark.asyncio
async def test_a_downgrade_keeps_the_settings_of_the_item(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[world.stub.objects["sub_a"]["schedule"]]
    schedule["phases"][0]["items"][0].update(
        tax_rates=[{"id": "txr_item", "object": "tax_rate"}],
        discounts=[{"discount": "di_item", "coupon": None, "promotion_code": None}],
        metadata={"note": "kept"},
    )
    await world.provider.schedule_plan_change(_change(customer, "pro@1"), idempotency_key="c2")

    for phase, price in zip(
        world.stub.writes()[-1].params["phases"],
        ("price_farm_month", "price_pro_month"),
        strict=True,
    ):
        assert phase["items"] == [
            {
                "price": price,
                "quantity": "1",
                "tax_rates": ["txr_item"],
                "discounts": [{"discount": "di_item"}],
                "metadata": {"note": "kept"},
            }
        ]


@pytest.mark.parametrize(("status", "kept"), [("trialing", True), ("active", False)])
@pytest.mark.asyncio
async def test_a_downgrade_keeps_only_a_running_trial(
    world: StripeWorld, status: str, kept: bool
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(status=status, trial_end=seconds(day(14)))
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")

    current, target = world.stub.writes()[-1].params["phases"]
    assert current.get("trial_end") == (str(seconds(day(14))) if kept else None)
    assert "trial_end" not in target


@pytest.mark.parametrize("losses", [1, 3, 4])
@pytest.mark.asyncio
async def test_a_downgrade_survives_a_lost_response(world: StripeWorld, losses: int) -> None:
    customer, _ = await _subscribed(world)
    change = _change(customer)
    world.stub.lose_responses = losses
    if losses >= 3:
        with pytest.raises(BillingProviderError):
            await world.provider.schedule_plan_change(change, idempotency_key="c1")
    await world.provider.schedule_plan_change(change, idempotency_key="c1")

    schedules = [
        item for item in world.stub.objects.values() if item["object"] == "subscription_schedule"
    ]
    assert len(schedules) == 1
    assert await world.scheduled_plan_change("sub_a") == change


@pytest.mark.asyncio
async def test_a_retry_accepts_a_schedule_that_already_holds_the_change(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    world.stub.objects[stored["schedule"]]["phases"][0]["automatic_tax"] = {"enabled": False}

    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(_change(customer, "pro@1"), idempotency_key="c1")


@pytest.mark.asyncio
async def test_a_reused_key_for_another_date_is_not_taken_for_a_retry(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    stored["items"]["data"][0]["current_period_end"] = seconds(day(60))
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(
            _change(customer, effective_at=day(60)), idempotency_key="c1"
        )
    assert await world.scheduled_plan_change("sub_a") == _change(customer)


@pytest.mark.asyncio
async def test_a_new_choice_replaces_or_removes_the_scheduled_one(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    await world.provider.schedule_plan_change(_change(customer, "pro@1"), idempotency_key="c2")
    assert await world.scheduled_plan_change("sub_a") == _change(customer, "pro@1")
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(
            _change(customer, "pro@1", INSIDE), idempotency_key="c3"
        )

    keep = _change(customer, "farm@1")
    await world.provider.schedule_plan_change(keep, idempotency_key="c4")
    await world.provider.schedule_plan_change(keep, idempotency_key="c4")
    assert stored["schedule"] is None
    assert await world.scheduled_plan_change("sub_a") is None


@pytest.mark.parametrize(
    "changes",
    [
        {"cancel_at": seconds(day(20))},
        {"cancel_at": seconds(day(30)), "cancel_at_period_end": True},
        {"cancel_at_period_end": True},
        {"cancel_at": seconds(day(20)), "cancel_at_period_end": True},
    ],
)
@pytest.mark.asyncio
async def test_the_plan_state_reports_a_cancellation_that_is_set(
    world: StripeWorld, changes: Document
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(changes)
    state = await world.provider.read_plan_state(customer, "sub_a")
    expected = day(20) if changes.get("cancel_at") == seconds(day(20)) else day(30)
    assert (state.ends_at, state.period_end) == (expected, day(30))


@pytest.mark.asyncio
async def test_the_plan_state_reports_a_schedule_that_ends_in_a_cancellation(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    world.stub.objects[stored["schedule"]]["end_behavior"] = "cancel"
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert (state.ends_at, state.scheduled) == (day(60), ScheduledPlan("starter@1", day(30)))
    world.cross_the_boundary("sub_a")
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert (state.ends_at, state.scheduled) == (day(60), None)
    world.cross_the_boundary("sub_a")
    with pytest.raises(NotFoundError):
        await world.provider.read_plan_state(customer, "sub_a")


@given(
    cancel_at=st.none() | st.integers(1, 59),
    at_period_end=st.booleans(),
    schedule_cancels=st.none() | st.booleans(),
)
def test_the_end_of_the_plan_state_is_the_first_cancellation_that_is_set(
    cancel_at: int | None, at_period_end: bool, schedule_cancels: bool | None
) -> None:
    async def read() -> datetime | None:
        world = StripeWorld()
        customer, stored = await _subscribed(world)
        if schedule_cancels is not None:
            await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
            behavior = "cancel" if schedule_cancels else "release"
            world.stub.objects[stored["schedule"]]["end_behavior"] = behavior
        explicit = None if cancel_at is None else seconds(day(cancel_at))
        stored.update(cancel_at=explicit, cancel_at_period_end=at_period_end)
        return (await world.provider.read_plan_state(customer, "sub_a")).ends_at

    ends_at = asyncio.run(read())
    cancellations = [
        end
        for is_set, end in (
            (cancel_at is not None, day(cancel_at or 0)),
            (at_period_end, day(30)),
            (schedule_cancels, day(60)),
        )
        if is_set
    ]
    assert ends_at == next(iter(cancellations), None)


@pytest.mark.asyncio
async def test_the_plan_state_of_three_phases_has_the_next_plan_and_the_last_end(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]
    third = deepcopy(schedule["phases"][1])
    third.update(start_date=seconds(day(60)), end_date=seconds(day(90)))
    third["items"][0]["price"] = "price_pro_month"
    schedule["phases"].append(third)
    schedule["end_behavior"] = "cancel"
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert (state.ends_at, state.scheduled) == (day(90), ScheduledPlan("starter@1", day(30)))


@pytest.mark.parametrize(
    ("interval", "currency"),
    [(BillingInterval.YEAR, BillingCurrency.BRL), (BillingInterval.MONTH, BillingCurrency.USD)],
)
@pytest.mark.asyncio
async def test_the_plan_state_names_the_interval_and_currency_of_the_price(
    interval: BillingInterval, currency: BillingCurrency
) -> None:
    price = CatalogPrice(
        price_id="price_other", plan_version_id="farm@1", interval=interval, currency=currency
    )
    kept = tuple(
        item
        for item in CATALOG.prices
        if (item.plan_version_id, item.interval, item.currency) != ("farm@1", interval, currency)
    )
    world = StripeWorld(config=config(prices=PriceCatalog((*kept, price))))
    customer, stored = await _subscribed(world)
    stored["items"]["data"][0]["price"] = price_document(price)
    stored["currency"] = currency.value.lower()
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert (state.interval, state.currency) == (interval, currency)


@pytest.mark.asyncio
async def test_a_subscription_with_an_open_first_payment_has_a_plan_state(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(status="incomplete")
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert state.plan_version_id == "farm@1"


@pytest.mark.asyncio
async def test_a_next_phase_with_another_price_of_the_same_plan_is_a_scheduled_plan(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]
    schedule["phases"][1]["items"][0]["price"] = "price_farm_year"
    state = await world.provider.read_plan_state(customer, "sub_a")
    assert state.scheduled == ScheduledPlan("farm@1", day(30))


async def _with_many_pages(world: StripeWorld) -> str:
    customer = await _customer(world)
    for name in ("sub_a", "sub_b", "sub_c"):
        paid = [
            invoice(
                number,
                PAID,
                first=number == 0,
                period_end=30 * (number + 1),
                settled=30 * number,
                failed=True,
                subscription=name,
            )
            for number in range(2)
        ]
        world.seed(customer, subscription(*paid, name=name))
    listed = world.stub.objects["in_sub_a_0"]["payments"]
    listed.extend({**listed[0], "id": f"inpay_more_{number}"} for number in range(PAGE_SIZE))
    alone = world.stub.objects["in_sub_b_0"]
    alone["payments"] = [
        {
            **listed[0],
            "id": f"inpay_{name}",
            "status": "open",
            "payment": {"type": "payment_intent", "payment_intent": name},
        }
        for name in ("pi_alone_0", "pi_alone_1")
    ]
    for name in ("pi_alone_0", "pi_alone_1"):
        world.stub.add(
            {
                "id": name,
                "object": "payment_intent",
                "status": "canceled",
                "next_action": None,
                "last_payment_error": None,
                "metadata": {},
            }
        )
    world.seed(
        customer,
        subscription(
            invoice(0, PAID, first=True, period_end=30, settled=0, subscription="sub_d"),
            name="sub_d",
        ),
    )
    world.stub.objects["sub_d"]["status"] = "incomplete_expired"
    world.stub.objects["in_sub_d_0"]["payments"] = [
        {**listed[0], "id": f"inpay_{name}", "payment": {"type": "charge", "charge": name}}
        for name in ("ch_alone_0", "ch_alone_1")
    ]
    for name in ("ch_alone_0", "ch_alone_1"):
        world.stub.add(
            {
                "id": name,
                "object": "charge",
                "status": "succeeded",
                "metadata": {"billing_settled": "yes"},
            }
        )
    world.stub.calls.clear()
    return customer


def _finish_signal(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    finished = threading.Event()
    guarded = stripe_billing._guarded

    def signalling(operation: str, call: Callable[[], object]) -> object:
        try:
            return guarded(operation, call)
        finally:
            finished.set()

    monkeypatch.setattr(stripe_billing, "_guarded", signalling)
    return finished


async def _until(event: threading.Event) -> None:
    async with asyncio.timeout(30):
        while not event.is_set():
            await asyncio.sleep(0.001)


async def _abandoned_after(
    requests: int, *, by_scope: bool, monkeypatch: pytest.MonkeyPatch
) -> list[str]:
    world = StripeWorld()
    customer = await _with_many_pages(world)
    reached, resumed = threading.Event(), threading.Event()

    def hold_after(sent: int) -> None:
        if sent == requests:
            reached.set()
            assert resumed.wait(30)

    def held_clock() -> datetime:
        hold_after(0)
        return world.now()

    world.stub.before = lambda _: hold_after(len(world.stub.calls))
    provider = StripeBillingProvider(
        world.config, clock=held_clock, http_client=StubTransport(world.stub)
    )
    with monkeypatch.context() as patched:
        finished = _finish_signal(patched)
        if by_scope:
            with anyio.CancelScope() as scope:
                async with anyio.create_task_group() as group:
                    group.start_soon(provider.retrieve_evidence, customer)
                    await _until(reached)
                    scope.cancel()
        else:
            waiting = asyncio.create_task(provider.retrieve_evidence(customer))
            await _until(reached)
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
        held = not finished.is_set()
        resumed.set()
        await _until(finished)
    assert held
    return [call.path for call in world.stub.calls]


@pytest.mark.parametrize("by_scope", [False, True])
@pytest.mark.asyncio
async def test_an_abandoned_retrieval_sends_no_further_request(
    by_scope: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = StripeWorld()
    customer = await _with_many_pages(world)
    await world.provider.retrieve_evidence(customer)
    paths = [call.path for call in world.stub.calls]
    assert max(paths.count(path) for path in paths) > 1
    for requests in range(len(paths) + 1):
        seen = await _abandoned_after(requests, by_scope=by_scope, monkeypatch=monkeypatch)
        assert seen == paths[:requests]


@pytest.mark.parametrize(
    "operation",
    [
        lambda provider, customer: provider.schedule_plan_change(
            _change(customer), idempotency_key="c1"
        ),
        lambda provider, customer: provider.preview_plan_change(_change(customer)),
        lambda provider, customer: provider.read_plan_state(customer, "sub_a"),
    ],
    ids=["schedule_plan_change", "preview_plan_change", "read_plan_state"],
)
@pytest.mark.asyncio
async def test_any_other_operation_finishes_before_its_cancel_scope_is_left(
    operation: Callable[[StripeBillingProvider, str], Awaitable[object]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    untouched, world = StripeWorld(), StripeWorld()
    expected_customer, _ = await _subscribed(untouched)
    customer, _ = await _subscribed(world)
    await operation(untouched.provider, expected_customer)
    finished = _finish_signal(monkeypatch)
    reached, resumed = threading.Event(), threading.Event()

    def hold(_: Call) -> None:
        reached.set()
        assert resumed.wait(30)

    async def run() -> None:
        await operation(world.provider, customer)

    world.stub.before = hold
    with anyio.CancelScope() as scope:
        async with anyio.create_task_group() as group:
            group.start_soon(run)
            await _until(reached)
            threading.Timer(0.1, resumed.set).start()
            scope.cancel()
    completed = finished.is_set()
    resumed.set()
    await _until(finished)
    assert completed
    assert [(call.method, call.path) for call in world.stub.calls] == [
        (call.method, call.path) for call in untouched.stub.calls
    ]


@pytest.mark.asyncio
async def test_the_plan_state_is_one_read(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    calls = len(world.stub.calls)
    await world.provider.read_plan_state(customer, "sub_a")
    assert [(call.method, call.path) for call in world.stub.calls[calls:]] == [
        ("get", "/v1/subscriptions/sub_a")
    ]


@pytest.mark.asyncio
async def test_a_next_phase_with_the_same_price_is_no_scheduled_plan(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]
    schedule["phases"][1]["items"][0]["price"] = "price_farm_month"
    assert (await world.provider.read_plan_state(customer, "sub_a")).scheduled is None


@pytest.mark.parametrize(
    ("break_it", "code"),
    [
        (lambda schedule: schedule.update(current_phase=None), "invalid_facts"),
        (
            lambda schedule: schedule.update(current_phase={"start_date": 1, "end_date": 2}),
            "invalid_facts",
        ),
        (
            lambda schedule: schedule["phases"][1]["items"][0].update(price="price_other"),
            "unknown_price",
        ),
        (
            lambda schedule: schedule["phases"][1]["items"].append(
                schedule["phases"][1]["items"][0]
            ),
            "unexpected_subscription_items",
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_schedule_outside_the_contract_is_never_read_as_nothing_scheduled(
    world: StripeWorld, break_it: Callable[[Document], None], code: str
) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    break_it(world.stub.objects[stored["schedule"]])
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.read_plan_state(customer, "sub_a")
    assert (caught.value.retryable, caught.value.code) == (False, code)


@pytest.mark.parametrize(
    ("changes", "code"),
    [({"livemode": True}, "mode_mismatch"), ({"status": "frozen"}, "unknown_subscription_status")],
)
@pytest.mark.asyncio
async def test_the_plan_state_refuses_an_unknown_answer(
    world: StripeWorld, changes: Document, code: str
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(changes)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.read_plan_state(customer, "sub_a")
    assert (caught.value.retryable, caught.value.code) == (False, code)


@pytest.mark.parametrize("status", ["incomplete_expired", "canceled"])
@pytest.mark.asyncio
async def test_an_ended_subscription_has_no_plan_state(world: StripeWorld, status: str) -> None:
    customer, stored = await _subscribed(world)
    stored.update(status=status, ended_at=seconds(day(1)))
    with pytest.raises(NotFoundError):
        await world.provider.read_plan_state(customer, "sub_a")


@pytest.mark.asyncio
async def test_a_change_that_takes_effect_before_it_is_read_back_is_confirmed(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)
    updated: list[Call] = []

    def cross_the_boundary(call: Call) -> None:
        if "/v1/subscription_schedules/" not in call.path:
            return
        if call.method == "post":
            updated.append(call)
        elif updated:
            world.cross_the_boundary("sub_a")

    world.stub.before = cross_the_boundary
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    world.stub.before = None
    assert (await _only(world, customer)).plan_version_id == "starter@1"


@pytest.mark.asyncio
async def test_a_kept_plan_is_not_confirmed_when_the_change_took_effect_first(
    world: StripeWorld,
) -> None:
    customer, _ = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")

    def cross_the_boundary(call: Call) -> None:
        if call.path.endswith("/release"):
            world.cross_the_boundary("sub_a")

    world.stub.before = cross_the_boundary
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(
            _change(customer, "farm@1"), idempotency_key="keep"
        )
    world.stub.before = None
    assert (await _only(world, customer)).plan_version_id == "starter@1"


@pytest.mark.asyncio
async def test_a_lost_downgrade_is_confirmed_after_the_boundary_without_a_write(
    world: StripeWorld,
) -> None:
    customer, stored = await _subscribed(world)

    def lose_the_update(call: Call) -> None:
        updates = call.method == "post" and "/v1/subscription_schedules/" in call.path
        world.stub.lose_responses = int(updates)

    world.stub.before = lose_the_update
    with pytest.raises(BillingProviderError):
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    world.stub.before, world.stub.lose_responses = None, 0
    world.cross_the_boundary("sub_a")
    writes = len(world.stub.writes())

    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    assert len(world.stub.writes()) == writes
    assert world.stub.objects[stored["schedule"]]["status"] == "active"


@pytest.mark.parametrize("scheduled", [False, True])
@pytest.mark.parametrize("target", ["farm@1", "pro@1"])
@pytest.mark.asyncio
async def test_a_request_for_a_passed_boundary_writes_nothing(
    world: StripeWorld, target: str, scheduled: bool
) -> None:
    customer, _ = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    world.cross_the_boundary("sub_a")
    if scheduled:
        later = _change(customer, "pro@1", day(60))
        await world.provider.schedule_plan_change(later, idempotency_key="c2")
    writes = len(world.stub.writes())
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(_change(customer, target))
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(_change(customer, target), idempotency_key="c3")
    assert len(world.stub.writes()) == writes


@pytest.mark.asyncio
async def test_a_schedule_update_in_progress_stays_retryable(
    world: StripeWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    customer, _ = await _subscribed(world)

    def busy(*_: object, **__: object) -> None:
        raise stripe.IdempotencyError("busy", http_status=409, code="idempotency_key_in_use")

    monkeypatch.setattr(world.provider._stripe.v1.subscription_schedules, "update", busy)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    assert (caught.value.retryable, caught.value.code) == (True, "request_in_progress")


@pytest.mark.asyncio
async def test_an_upgrade_leaves_a_schedule_that_has_nothing_to_come(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]
    last = schedule["phases"][1]
    schedule["current_phase"] = {"start_date": last["start_date"], "end_date": last["end_date"]}
    world.at = day(31)
    stored["items"]["data"][0].update(
        price=world.stub.prices["price_starter_month"],
        current_period_start=last["start_date"],
        current_period_end=last["end_date"],
    )

    await world.provider.schedule_plan_change(
        _change(customer, "farm@1", day(31)), idempotency_key="c2"
    )
    assert schedule["status"] == "released"
    release, update = (call.headers["Idempotency-Key"] for call in world.stub.writes()[-2:])
    digest = sha256(b"c2").hexdigest()
    assert (release, update) == (f"release-{digest}", f"plan-change-{digest}")
    assert (await _only(world, customer)).plan_version_id == "farm@1"


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "canceled", "ended_at": 1},
        {"status": "incomplete"},
        {"cancel_at": seconds(day(30))},
        {"cancel_at_period_end": True},
    ],
)
@pytest.mark.asyncio
async def test_an_ending_subscription_takes_no_plan_change(
    world: StripeWorld, changes: Document
) -> None:
    customer, stored = await _subscribed(world)
    stored.update(changes)
    before = len(world.stub.writes())
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(_change(customer))
    with pytest.raises(ConflictError):
        await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    assert len(world.stub.writes()) == before


@pytest.mark.parametrize("effective_at", [day(-1), day(5), day(29), day(31)])
@pytest.mark.asyncio
async def test_a_plan_change_outside_the_rules_is_a_conflict(
    world: StripeWorld, effective_at: datetime
) -> None:
    customer, _ = await _subscribed(world)
    with pytest.raises(ConflictError):
        await world.provider.preview_plan_change(_change(customer, effective_at=effective_at))


@pytest.mark.asyncio
async def test_a_plan_change_belongs_to_the_customer(world: StripeWorld) -> None:
    await _subscribed(world)
    other = await _customer(world, "tenant-2")
    with pytest.raises(NotFoundError):
        await world.provider.preview_plan_change(_change(other))
    with pytest.raises(NotFoundError):
        await world.provider.schedule_plan_change(_change(other), idempotency_key="c1")
    with pytest.raises(ValueError):
        await world.provider.preview_plan_change(_change(other, effective_at=datetime(2027, 1, 31)))


@pytest.mark.asyncio
async def test_an_object_of_the_other_mode_is_refused(world: StripeWorld) -> None:
    customer = await _customer(world)
    world.stub.livemode = True
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.open_checkout(_checkout(customer))
    assert caught.value.code == "mode_mismatch"
    with pytest.raises(BillingProviderError):
        await _customer(world, "tenant-2")


@pytest.mark.asyncio
async def test_every_object_read_belongs_to_the_mode(world: StripeWorld) -> None:
    customer, _ = await _subscribed(world)
    session = (await world.provider.open_checkout(_checkout(customer))).session_id
    provider = world.provider

    def portal():
        return provider.open_portal(customer, return_url="https://app.example")

    def preview():
        return provider.preview_plan_change(_change(customer))

    def schedule():
        return provider.schedule_plan_change(_change(customer), idempotency_key="c1")

    reads = {
        "bpc_1": portal,
        session: lambda: provider.read_checkout(session),
        "sub_a": schedule,
        customer: lambda: provider.retrieve_evidence(customer),
    }
    for name, read in reads.items():
        world.stub.objects[name]["livemode"] = True
        with pytest.raises(BillingProviderError) as caught:
            await read()
        assert caught.value.code == "mode_mismatch", name
        world.stub.objects[name]["livemode"] = False
    world.stub.livemode = True
    for create in (portal, preview):
        with pytest.raises(BillingProviderError) as caught:
            await create()
        assert caught.value.code == "mode_mismatch", create.__name__


CALLER_KEYS = st.tuples(st.text(max_size=12), st.text(max_size=12))


async def _checkout_key(tenant: str, key: str) -> str:
    world = StripeWorld()
    world.stub.add({"id": "cus_1", "object": "customer"})
    await world.provider.open_checkout(_checkout("cus_1", tenant_id=tenant, idempotency_key=key))
    return world.stub.writes()[-1].headers["Idempotency-Key"]


@given(CALLER_KEYS, CALLER_KEYS)
def test_a_checkout_key_is_one_to_one_with_the_tenant_and_the_caller_key(
    first: tuple[str, str], second: tuple[str, str]
) -> None:
    seen, other = asyncio.run(_checkout_key(*first)), asyncio.run(_checkout_key(*second))
    assert (seen == other) == (first == second)
    assert re.fullmatch(r"checkout-[0-9a-f]{64}", seen)


async def _plan_change_keys(key: str) -> list[str]:
    world = StripeWorld()
    customer = await world.provider.create_customer("tenant-1", idempotency_key=key)
    world.seed(customer, subscription(FIRST))
    await world.provider.schedule_plan_change(_change(customer), idempotency_key=key)
    return [call.headers["Idempotency-Key"] for call in world.stub.writes()]


@given(st.text(max_size=12), st.text(max_size=12))
def test_one_caller_key_gives_a_stable_key_for_each_purpose(first: str, second: str) -> None:
    seen, other = asyncio.run(_plan_change_keys(first)), asyncio.run(_plan_change_keys(second))
    assert len(set(seen)) == len(seen) == 3
    assert (seen == other) == (first == second)
    assert set(seen).isdisjoint(other) or first == second


@pytest.mark.asyncio
async def test_a_caller_key_never_leaves_as_written(world: StripeWorld) -> None:
    raw = "tenant-1:buyer@example.com"
    customer = await world.provider.create_customer("tenant-1", idempotency_key=raw)
    world.seed(customer, subscription(FIRST))
    changes = (
        _change(customer),
        _change(customer, "farm@1"),
        _change(customer, "pro@1", INSIDE),
    )
    for number, change in enumerate(changes):
        await world.provider.schedule_plan_change(change, idempotency_key=f"{raw}-{number}")

    keys = [call.headers["Idempotency-Key"] for call in world.stub.writes()]
    assert len(keys) >= 4
    assert not any("buyer" in key or raw in key for key in keys)


@pytest.mark.asyncio
async def test_a_provider_call_leaves_the_event_loop_free(world: StripeWorld) -> None:
    seen = []
    world.stub.before = lambda call: seen.append(threading.get_ident())
    await _customer(world)
    assert seen
    assert threading.get_ident() not in seen


def _answer(status: int, code: str | None = None, kind: str = "api_error"):
    body = {"error": {"type": kind, "code": code, "message": PRIVATE[0], "param": PRIVATE[1]}}
    return lambda: (json.dumps(body), status, {"stripe-should-retry": "false"})


def _broken():
    raise stripe.APIConnectionError(PRIVATE[1])


@pytest.mark.parametrize(
    ("failure", "retryable", "code"),
    [
        (_broken, True, "connection_failed"),
        (_answer(409, "idempotency_key_in_use", "idempotency_error"), True, "request_in_progress"),
        (_answer(429, "rate_limit"), True, "rate_limited"),
        (_answer(424), True, "provider_unavailable"),
        (_answer(500), True, "provider_unavailable"),
        (lambda: ('{"id": "cus_1", ', 200, {}), True, "provider_unavailable"),
        (lambda: ("<html>buyer@example.com</html>", 200, {}), True, "provider_unavailable"),
        (lambda: ("", 200, {}), True, "provider_unavailable"),
        (lambda: ("<html>moved</html>", 302, {}), False, "request_refused"),
        (_answer(503), True, "provider_unavailable"),
        (_answer(400, "parameter_invalid_empty"), False, "request_refused"),
        (_answer(400, "Not A Code buyer@example.com"), False, "request_refused"),
        (_answer(401), False, "credentials_refused"),
        (_answer(402, "card_declined", "card_error"), False, "payment_failed"),
        (_answer(403), False, "credentials_refused"),
    ],
)
@pytest.mark.asyncio
async def test_a_provider_failure_is_classified_without_its_payload(
    world: StripeWorld, caplog, failure, retryable: bool, code: str
) -> None:
    caplog.set_level(logging.DEBUG)
    world.stub.failures.append(failure)
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.retrieve_evidence("cus_1")

    assert caught.value.retryable is retryable
    assert caught.value.code == code
    assert retryable == (code in RETRYABLE_PROVIDER_ERRORS)
    assert isinstance(caught.value.code, BillingProviderErrorCode)
    assert caught.value.__context__ is None
    shown = f"{caught.value!r} {caplog.text}"
    assert not any(secret in shown for secret in PRIVATE)


@pytest.mark.asyncio
async def test_a_missing_object_is_not_found_without_the_provider_text(world: StripeWorld) -> None:
    with pytest.raises(NotFoundError) as caught:
        await world.provider.retrieve_evidence("cus_absent")
    assert not any(secret in str(caught.value) for secret in PRIVATE)
    assert caught.value.__context__ is None


def _shown(error: BaseException) -> str:
    return "".join(traceback.format_exception(error))


@pytest.mark.parametrize("changes", [{"livemode": True}, {"status": "new"}])
@pytest.mark.asyncio
async def test_a_refused_expire_does_not_carry_the_provider_error(
    world: StripeWorld, changes: Document
) -> None:
    customer = await _customer(world)
    session = await world.provider.open_checkout(_checkout(customer))
    world.stub.objects[session.session_id].update(changes)
    world.stub.failures.append(_answer(400, kind="invalid_request_error"))
    with pytest.raises(BillingProviderError) as caught:
        await world.provider.expire_checkout(session.session_id)
    assert caught.value.__context__ is None
    assert not any(secret in _shown(caught.value) for secret in PRIVATE)


@pytest.mark.asyncio
async def test_a_reused_schedule_key_does_not_carry_the_provider_error(world: StripeWorld) -> None:
    customer, stored = await _subscribed(world)
    await world.provider.schedule_plan_change(_change(customer), idempotency_key="c1")
    schedule = world.stub.objects[stored["schedule"]]

    def stop(call: Call) -> None:
        if call.method == "post":
            schedule["current_phase"] = None

    world.stub.before = stop
    with pytest.raises(ConflictError, match="not running") as caught:
        await world.provider.schedule_plan_change(_change(customer, "pro@1"), idempotency_key="c1")
    assert caught.value.__context__ is None
    assert not any(secret in _shown(caught.value) for secret in PRIVATE)


SDK_LOG_PROBE = """
import asyncio
import stripe
from tests.support.billing_strategies import subscription
from tests.support.stripe_world import StripeWorld

async def main():
    stripe.log = "debug"
    world = StripeWorld()
    customer = await world.provider.create_customer("tenant-1", idempotency_key="k")
    world.stub.objects[customer]["email"] = "buyer@example.com"
    world.seed(customer, subscription())
    evidence = await world.provider.retrieve_evidence(customer)
    print(len(evidence.subscriptions))

asyncio.run(main())
"""


@pytest.mark.parametrize("level", ["debug", "info"])
def test_the_sdk_log_variable_prints_nothing(level: str) -> None:
    done = subprocess.run(
        [sys.executable, "-c", SDK_LOG_PROBE],
        env={**os.environ, "STRIPE_LOG": level, "PYTHONPATH": os.pathsep.join(sys.path)},
        cwd=Path(__file__).parents[2],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert done.stdout == "1\n"
    assert not any(text in done.stderr for text in ("buyer", "cus_", "message=", "api.stripe.com"))


@pytest.mark.asyncio
async def test_nothing_of_a_successful_call_is_logged(world: StripeWorld, caplog) -> None:
    logging.getLogger("stripe").setLevel(logging.DEBUG)
    fresh = StripeWorld()
    caplog.set_level(logging.DEBUG)
    customer, _ = await _subscribed(fresh)
    await fresh.provider.retrieve_evidence(customer)
    assert customer not in caplog.text


@pytest.mark.asyncio
async def test_a_failure_is_retried_a_bounded_number_of_times(world: StripeWorld) -> None:
    def unavailable() -> tuple[str, int, dict[str, str]]:
        return json.dumps({"error": {"type": "api_error"}}), 503, {}

    world.stub.failures = [unavailable, unavailable]
    assert await _customer(world)
    keys = {call.headers["Idempotency-Key"] for call in world.stub.calls}
    assert (len(world.stub.calls), len(keys)) == (3, 1)
    world.stub.failures = [unavailable] * 5
    with pytest.raises(BillingProviderError):
        await world.provider.retrieve_evidence("cus_1")
    assert len(world.stub.failures) == 2


@pytest.mark.parametrize("secret", SECRETS)
def test_an_event_signed_with_either_secret_is_accepted(world: StripeWorld, secret: str) -> None:
    assert world.provider.verify_event(*signed(INVOICE_EVENT, secret)) == world.event


@pytest.mark.parametrize(
    ("payload", "signature"),
    [
        signed(INVOICE_EVENT, "whsec_other"),
        signed(INVOICE_EVENT, age=301),
        (signed(INVOICE_EVENT)[0], ""),
        (signed(INVOICE_EVENT)[0], "t=1,v1=é"),
        (signed(INVOICE_EVENT)[0], f"{signed(INVOICE_EVENT)[1].split(',')[0]},v1=é"),
        (b"\xff\xfe", signed(INVOICE_EVENT)[1]),
    ],
)
def test_an_event_without_a_fresh_signature_is_refused(
    world: StripeWorld, payload: bytes, signature: str
) -> None:
    with pytest.raises(AuthError) as caught:
        world.provider.verify_event(payload, signature)
    assert caught.value.__context__ is None


def test_no_event_is_accepted_without_a_secret() -> None:
    world = StripeWorld(config=config(webhook_secrets=()))
    with pytest.raises(AuthError):
        world.provider.verify_event(*signed(INVOICE_EVENT))


@pytest.mark.parametrize("payload", [NESTED, NESTED_OBJECT], ids=["array", "object"])
def test_a_signed_body_nested_too_deeply_is_malformed(payload: str, world: StripeWorld) -> None:
    with pytest.raises(ProviderEventRejected) as rejected:
        world.provider.verify_event(*signed_text(payload))
    assert (rejected.value.reason, rejected.value.event_id) == (
        ProviderEventRejection.MALFORMED,
        None,
    )


@given(st.binary(max_size=64), st.text(max_size=64))
def test_an_unsigned_payload_is_never_accepted(payload: bytes, signature: str) -> None:
    with pytest.raises(AuthError):
        StripeWorld().provider.verify_event(payload, signature)


@pytest.mark.parametrize(
    ("changes", "reason", "event_id"),
    [
        ({"livemode": True}, ProviderEventRejection.MODE_MISMATCH, "evt_1"),
        (
            {"livemode": True, "api_version": "2025-01-01.other"},
            ProviderEventRejection.MODE_MISMATCH,
            "evt_1",
        ),
        ({"api_version": "2025-01-01.other"}, ProviderEventRejection.VERSION_MISMATCH, "evt_1"),
        ({"api_version": None, "data": {}}, ProviderEventRejection.VERSION_MISMATCH, "evt_1"),
        ({"object": "v2.core.event"}, ProviderEventRejection.MALFORMED, None),
        ({"livemode": "false"}, ProviderEventRejection.MALFORMED, None),
        ({"data": {"object": None}}, ProviderEventRejection.MALFORMED, "evt_1"),
        (
            {"data": {"object": {"object": "invoice", "customer": "buyer@example.com"}}},
            ProviderEventRejection.MALFORMED,
            "evt_1",
        ),
    ],
)
def test_a_signed_event_outside_the_contract_has_a_typed_outcome(
    world: StripeWorld, changes: Document, reason: ProviderEventRejection, event_id: str | None
) -> None:
    with pytest.raises(ProviderEventRejected) as caught:
        world.provider.verify_event(*signed({**INVOICE_EVENT, **changes}))
    assert (caught.value.reason, caught.value.event_id) == (reason, event_id)
    assert "buyer" not in str(caught.value)
    assert caught.value.__context__ is None


@pytest.mark.parametrize(
    ("data", "customer", "subscription_id"),
    [
        ({"object": "customer", "id": "cus_1"}, "cus_1", None),
        ({"object": "subscription", "id": "sub_1", "customer": "cus_1"}, "cus_1", "sub_1"),
        (
            {"object": "checkout.session", "customer": "cus_1", "subscription": "sub_1"},
            "cus_1",
            "sub_1",
        ),
        ({"object": "checkout.session", "customer": None, "subscription": None}, None, None),
        ({"object": "invoice", "customer": {"id": "cus_1"}, "parent": None}, "cus_1", None),
        (
            {"object": "invoice", "customer": "cus_1", "parent": {"subscription_details": None}},
            "cus_1",
            None,
        ),
    ],
)
def test_an_event_gives_only_its_identifiers(
    world: StripeWorld, data: Document, customer: str | None, subscription_id: str | None
) -> None:
    seen = world.provider.verify_event(*signed(event_document(data)))
    assert (seen.provider_customer_id, seen.provider_subscription_id) == (
        customer,
        subscription_id,
    )


def _sdk_importers(source: Path) -> set[str]:
    return {
        found.importer
        for found in package_imports(source)
        if found.target is not None and found.target.split(".")[0] == "stripe"
    }


def test_one_adapter_imports_the_sdk(tmp_path: Path) -> None:
    sources = package_sources()
    importers = set().union(*(_sdk_importers(source) for source in sources.values()))
    assert importers == {"limnopulse_core.adapters.stripe_billing"}

    scratch = tmp_path / "limnopulse_core"
    shutil.copytree(sources["limnopulse_core"] / "adapters", scratch / "adapters")
    (scratch / "planted.py").write_text("from stripe import Customer\n", encoding="utf-8")
    assert any("planted" in name for name in _sdk_importers(scratch))


def test_the_stub_and_the_catalog_name_the_same_prices() -> None:
    world = StripeWorld()
    assert isinstance(world.stub, StripeStub)
    assert set(world.stub.prices) == {price.price_id for price in CATALOG.prices}
    assert isinstance(world.config, StripeBillingConfig)
    assert StubTransport(world.stub).stub is world.stub


@pytest.mark.asyncio
async def test_a_yearly_downgrade_lasts_one_year(world: StripeWorld) -> None:
    customer = await _customer(world)
    paid = invoice(0, InvoiceState.PAID, first=True, period_end=365, settled=0)
    yearly = subscription(paid).model_copy(
        update={"interval": BillingInterval.YEAR, "plan_version_id": "pro@1"}
    )
    name = world.seed(customer, yearly).subscription_id

    await world.provider.schedule_plan_change(
        PlanChangeRequest(customer, name, "farm@1", day(365)), idempotency_key="y1"
    )

    assert world.stub.writes()[-1].params["phases"][1]["duration"] == {
        "interval": "year",
        "interval_count": "1",
    }
