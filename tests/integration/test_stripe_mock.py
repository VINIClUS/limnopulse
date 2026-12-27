import os
from collections.abc import Mapping
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

import pytest
import stripe

from limnopulse_core.adapters.stripe_billing import CheckoutState, StripeBillingProvider
from limnopulse_core.repositories.billing import PlanChangeRequest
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
    world.provider = StripeBillingProvider(
        world.config, clock=lambda: world.now, http_client=transport
    )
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
    world.now = day(1) + timedelta(minutes=5)
    await world.provider.schedule_plan_change(down, idempotency_key="c1")
    await world.provider.schedule_plan_change(keep, idempotency_key="c2")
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
