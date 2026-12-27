import json
import os
from collections.abc import Mapping
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

import pytest
import stripe

from limnopulse_core.adapters.stripe_billing import StripeBillingProvider
from limnopulse_core.repositories.billing import CheckoutState, PlanChangeRequest
from tests.support.billing_contract_kits import BILLING_PROVIDER_CONTRACT
from tests.support.billing_strategies import DAY_ZERO, day, invoice
from tests.support.stripe_stub import API_VERSION, StripeStub, StubTransport, route_of
from tests.support.stripe_world import StripeWorld, config

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_STRIPE_MOCK") != "1",
    reason="set RUN_STRIPE_MOCK=1 with stripe/stripe-mock:v0.208.0 on 127.0.0.1:12111",
)
MOCK = os.environ.get("STRIPE_MOCK_URL", "http://127.0.0.1:12111")
NOT_REACHED_BY_THE_KIT = {
    ("get", "/v1/invoice_payments"),
    ("get", "/v1/payment_intents/([^/]+)"),
    ("get", "/v1/invoices/([^/]+)/lines"),
    ("post", "/v1/subscriptions/([^/]+)"),
    ("post", "/v1/subscription_schedules/([^/]+)/release"),
}


class LocalTransport(stripe.RequestsClient):
    def __init__(self) -> None:
        super().__init__(timeout=5)

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None,
        post_data: Any = None,
        **_: Any,
    ) -> tuple[Any, int, Mapping[str, str]]:
        assert (headers or {})["Stripe-Version"] == API_VERSION
        parts = urlsplit(url)
        query = f"?{parts.query}" if parts.query else ""
        return super().request(method, f"{MOCK}{parts.path}{query}", headers, post_data)


class MirrorTransport(StubTransport):
    def __init__(self, stub: StripeStub) -> None:
        super().__init__(stub)
        self.local = LocalTransport()
        self.accepted: set[tuple[str, str]] = set()

    def request(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None,
        post_data: Any = None,
        **_: Any,
    ) -> tuple[str, int, Mapping[str, str]]:
        body, status, _answer = self.local.request(method, url, headers, post_data)
        assert status == 200, (method, urlsplit(url).path, body)
        self.accepted.add(route_of(method, urlsplit(url).path))
        return super().request(method, url, headers, post_data)


def _mirrored() -> tuple[StripeWorld, MirrorTransport]:
    world = StripeWorld()
    transport = MirrorTransport(world.stub)
    world.provider = StripeBillingProvider(world.config, clock=world.now, http_client=transport)
    return world, transport


@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
@pytest.mark.asyncio
async def test_the_specification_accepts_every_request_of_the_kit(scenario) -> None:
    world, _ = _mirrored()
    await scenario(world)


@pytest.mark.asyncio
async def test_the_specification_accepts_the_other_requests() -> None:
    world, transport = _mirrored()
    customer = await world.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await world.seed_paid_subscription(customer)
    renewal = invoice(2, period_end=60)
    stored = world.seed_invoice(
        customer, seeded.subscription_id, renewal, created=int(DAY_ZERO.timestamp()) + 9
    )
    stored["payments"] = stored["payments"] * 3
    stored["payments"] = [
        {**item, "id": f"inpay_{number}"} for number, item in enumerate(stored["payments"])
    ]
    world.stub.objects[f"pi_{renewal.invoice_id}"]["customer"] = None
    await world.provider.retrieve_evidence(customer)

    period_end = day(60)
    world.stub.objects[seeded.subscription_id]["items"]["data"][0]["current_period_end"] = int(
        period_end.timestamp()
    )
    down = PlanChangeRequest(customer, seeded.subscription_id, "starter@1", period_end)
    keep = PlanChangeRequest(customer, seeded.subscription_id, "farm@1", period_end)
    up = PlanChangeRequest(customer, seeded.subscription_id, "pro@1", day(1))
    world.at = day(1) + timedelta(minutes=5)
    await world.provider.schedule_plan_change(down, idempotency_key="c1")
    await world.provider.schedule_plan_change(keep, idempotency_key="c2")
    stored["status"] = "void"
    await world.provider.preview_plan_change(up)
    await world.provider.schedule_plan_change(up, idempotency_key="c3")

    assert transport.accepted >= NOT_REACHED_BY_THE_KIT


@pytest.mark.asyncio
async def test_the_answers_of_the_mock_are_read() -> None:
    provider = StripeBillingProvider(config(), http_client=LocalTransport())

    assert (await provider.create_customer("tenant-1", idempotency_key="k1")).startswith("cus_")
    assert await provider.read_checkout("cs_1") is CheckoutState.OPEN
    await provider.expire_checkout("cs_1")


def test_the_mock_refuses_an_unknown_parameter() -> None:
    transport = LocalTransport()
    client = stripe.StripeClient("sk_test_stub", stripe_version=API_VERSION, http_client=transport)
    with pytest.raises(stripe.InvalidRequestError):
        client.v1.customers.create({"unknown_parameter": "1"})


READ_FIELDS = {
    "customers/cus_1": ("id", "livemode"),
    "prices/price_1": (
        "id",
        "livemode",
        "currency",
        "unit_amount",
        "recurring.interval",
        "recurring.interval_count",
    ),
    "subscriptions?customer=cus_1&status=all": tuple(
        f"data.0.{name}"
        for name in (
            "id",
            "livemode",
            "customer",
            "status",
            "created",
            "currency",
            "cancel_at",
            "cancel_at_period_end",
            "canceled_at",
            "ended_at",
            "cancellation_details.reason",
            "schedule",
            "items.has_more",
            "items.data.0.id",
            "items.data.0.quantity",
            "items.data.0.current_period_start",
            "items.data.0.current_period_end",
            "items.data.0.price.id",
            "items.data.0.price.unit_amount",
            "items.data.0.price.recurring.interval_count",
        )
    ),
    "invoices?customer=cus_1&expand[]=data.payments": tuple(
        f"data.0.{name}"
        for name in (
            "id",
            "livemode",
            "created",
            "status",
            "billing_reason",
            "attempted",
            "attempt_count",
            "due_date",
            "period_end",
            "status_transitions.paid_at",
            "status_transitions.voided_at",
            "parent.subscription_details.subscription",
            "lines.has_more",
            "lines.data.0.period.end",
            "lines.data.0.parent.type",
            "lines.data.0.parent.invoice_item_details",
            "payments.has_more",
            "payments.data.0.status",
            "payments.data.0.payment.type",
            "metadata",
        )
    ),
    "invoices/in_1/lines": ("has_more", "data.0.period.end", "data.0.parent.type"),
    "invoice_payments?invoice=in_1": ("data.0.status", "data.0.payment.type"),
    "payment_intents?customer=cus_1": (
        "data.0.id",
        "data.0.status",
        "data.0.last_payment_error",
        "data.0.next_action.type",
        "data.0.metadata",
    ),
    "payment_intents/pi_1": ("id", "status", "metadata"),
    "charges?customer=cus_1": (
        "data.0.id",
        "data.0.status",
        "data.0.payment_intent",
        "data.0.metadata",
    ),
    "charges/ch_1": ("id", "metadata"),
    "billing_portal/configurations/bpc_1": (
        "livemode",
        "active",
        "features.customer_update.enabled",
        "features.subscription_update.enabled",
        "features.subscription_cancel.enabled",
        "features.subscription_cancel.mode",
    ),
    "subscriptions/sub_1?expand[]=schedule": (
        "schedule.current_phase.start_date",
        "schedule.end_behavior",
        "schedule.phases.0.start_date",
        "schedule.phases.0.end_date",
        "schedule.phases.0.items.0.price",
    ),
    "subscription_schedules/sub_sched_1": (
        "id",
        "current_phase.start_date",
        "end_behavior",
        "phases.0.start_date",
        "phases.0.items.0.price",
        "phases.0.metadata",
        "phases.0.default_payment_method",
        "phases.0.collection_method",
        "phases.0.default_tax_rates",
        "phases.0.discounts",
        "phases.0.trial_end",
        "phases.0.items.0.metadata",
        "phases.0.items.0.tax_rates",
        "phases.0.items.0.discounts",
    ),
}


def _has(document: Any, path: str) -> bool:
    for name in path.split("."):
        if isinstance(document, list):
            if len(document) <= int(name):
                return False
            document = document[int(name)]
        elif isinstance(document, dict) and name in document:
            document = document[name]
        else:
            return False
    return True


def _fetched(method: str, path: str, form: str | None = None) -> Any:
    headers = {"Authorization": "Bearer sk_test_stub", "Stripe-Version": API_VERSION}
    if form is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    body, status, _ = LocalTransport().request(method, f"{MOCK}/v1/{path}", headers, form)
    assert status == 200, body
    return json.loads(body)


@pytest.mark.parametrize("path", sorted(READ_FIELDS))
def test_the_specification_has_every_field_that_the_adapter_reads(path: str) -> None:
    document = _fetched("get", path)
    assert [name for name in READ_FIELDS[path] if not _has(document, name)] == []


def test_the_specification_has_the_fields_of_a_preview_and_a_portal_session() -> None:
    preview = _fetched("post", "invoices/create_preview", "customer=cus_1")
    portal = _fetched("post", "billing_portal/sessions", "customer=cus_1")
    assert all(_has(preview, name) for name in ("livemode", "currency", "amount_due"))
    assert all(_has(portal, name) for name in ("livemode", "url"))
