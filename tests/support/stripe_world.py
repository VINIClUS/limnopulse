import json
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from time import time
from typing import Any

import stripe

from limnopulse_core.adapters.stripe_billing import (
    CatalogPrice,
    PriceCatalog,
    StripeBillingConfig,
    StripeBillingProvider,
    StripeMode,
)
from limnopulse_core.domain.billing import (
    BillingCurrency,
    BillingInterval,
    InvoiceFacts,
    InvoiceState,
    SubscriptionEnd,
    SubscriptionFacts,
)
from limnopulse_core.repositories.billing import PlanChangeRequest, ProviderEvent
from tests.support.billing_contract_kits import PlacedSubscription
from tests.support.billing_fakes import PERIODS, never_started
from tests.support.billing_strategies import DAY_ZERO, invoice, subscription
from tests.support.stripe_stub import API_VERSION, Document, StripeStub, StubTransport

PLANS = {"starter@1": 1_000, "farm@1": 3_000, "pro@1": 9_000}
SECRETS = ("whsec_new", "whsec_old")
PORTAL = "bpc_1"
CATALOG = PriceCatalog(
    tuple(
        CatalogPrice(
            price_id=f"price_{plan.partition('@')[0]}_{interval.value}",
            plan_version_id=plan,
            interval=interval,
            currency=BillingCurrency.BRL,
        )
        for plan in PLANS
        for interval in BillingInterval
    )
)
STATUS = {
    InvoiceState.OPEN: "open",
    InvoiceState.PAID: "paid",
    InvoiceState.VOID: "void",
    InvoiceState.UNCOLLECTIBLE: "uncollectible",
}
END_REASONS = {
    SubscriptionEnd.CUSTOMER: "cancellation_requested",
    SubscriptionEnd.NON_PAYMENT: "payment_failed",
    SubscriptionEnd.OTHER: "payment_disputed",
}


def seconds(at: datetime) -> int:
    return int(at.timestamp())


def config(**changes: Any) -> StripeBillingConfig:
    base = StripeBillingConfig(
        mode=StripeMode.TEST,
        secret_key="sk_test_stub",
        prices=CATALOG,
        webhook_secrets=SECRETS,
        portal_configuration_id=PORTAL,
    )
    return replace(base, **changes)


def price_document(price: CatalogPrice) -> Document:
    return {
        "id": price.price_id,
        "object": "price",
        "currency": price.currency.value.lower(),
        "unit_amount": PLANS[price.plan_version_id],
        "recurring": {"interval": price.interval.value, "interval_count": 1},
    }


def portal_document(**changes: Any) -> Document:
    features = {
        "customer_update": {"enabled": False, "allowed_updates": []},
        "invoice_history": {"enabled": True},
        "payment_method_update": {"enabled": True},
        "subscription_cancel": {"enabled": True, "mode": "at_period_end"},
        "subscription_pause": {"enabled": False},
        "subscription_update": {"enabled": False},
    }
    return {
        "id": PORTAL,
        "object": "billing_portal.configuration",
        "active": changes.pop("active", True),
        "features": {**features, **changes},
    }


def event_document(data: Any, **changes: Any) -> Document:
    return {
        "id": "evt_1",
        "object": "event",
        "type": "invoice.paid",
        "livemode": False,
        "created": seconds(DAY_ZERO),
        "api_version": API_VERSION,
        "data": {"object": data},
        **changes,
    }


DEEP = 100_000
NESTED = "[" * DEEP + "]" * DEEP
NESTED_OBJECT = json.dumps(event_document("deep")).replace(
    '"deep"', '{"":' * 50_000 + "1" + "}" * 50_000
)


def signed(document: Document, secret: str = SECRETS[0], *, age: int = 0) -> tuple[bytes, str]:
    return signed_text(json.dumps(document), secret, age=age)


def signed_text(payload: str, secret: str = SECRETS[0], *, age: int = 0) -> tuple[bytes, str]:
    header = stripe.WebhookSignature.generate_signature_header(
        payload, secret, timestamp=int(time()) - age
    )
    return payload.encode(), header


INVOICE_EVENT = event_document(
    {
        "id": "in_1",
        "object": "invoice",
        "customer": "cus_1",
        "customer_email": "buyer@example.com",
        "parent": {"subscription_details": {"subscription": "sub_1"}},
    }
)


@dataclass
class StripeWorld:
    config: StripeBillingConfig = field(default_factory=config)
    at: datetime = DAY_ZERO
    placements: int = 0

    def __post_init__(self) -> None:
        self.stub = StripeStub(now=seconds(self.at))
        self.stub.prices = {price.price_id: price_document(price) for price in CATALOG.prices}
        self.stub.add(portal_document())
        self.provider = self._provider(self.config)
        self.signed_payload, self.signature = signed(INVOICE_EVENT)
        self.event = ProviderEvent(
            event_id="evt_1",
            event_type="invoice.paid",
            livemode=False,
            created_at=DAY_ZERO,
            provider_customer_id="cus_1",
            provider_subscription_id="sub_1",
        )

    def _provider(self, configured: StripeBillingConfig) -> StripeBillingProvider:
        return StripeBillingProvider(
            configured, clock=self.now, http_client=StubTransport(self.stub)
        )

    def now(self) -> datetime:
        return self.at

    async def pass_time(self) -> None:
        self.at += timedelta(minutes=1)

    async def put_subscription(
        self, provider_customer_id: str, wanted: SubscriptionFacts
    ) -> PlacedSubscription:
        self.placements += 1
        return self._place(provider_customer_id, f"sub_p{self.placements}", wanted)

    async def change_subscription(
        self, placed: PlacedSubscription, wanted: SubscriptionFacts
    ) -> PlacedSubscription:
        customer = self.stub.objects[placed.subscription_id]["customer"]
        return self._place(customer, placed.subscription_id, wanted)

    def _place(self, customer: str, name: str, wanted: SubscriptionFacts) -> PlacedSubscription:
        invoices = tuple(
            item.model_copy(update={"invoice_id": f"in_{name}_{number}"})
            for number, item in enumerate(wanted.invoices)
        )
        facts = wanted.model_copy(update={"subscription_id": name, "invoices": invoices})
        placed = self.seed(customer, facts)
        if never_started(facts):
            self.stub.objects[name].update(
                status="incomplete_expired", ended_at=None, canceled_at=None
            )
        elif facts.live and facts.first_paid_at is None:
            self.stub.objects[name]["status"] = "incomplete"
        return PlacedSubscription(
            name, placed.price_id, tuple(item.invoice_id for item in invoices)
        )

    async def portal_customer(self, portal_url: str) -> str:
        return portal_url.removeprefix("https://portal.example/")

    def sign_event(self, event: ProviderEvent) -> tuple[bytes, str]:
        if event.livemode:
            live = replace(self.config, mode=StripeMode.LIVE, secret_key="sk_live_stub")
            self.provider = self._provider(live)
        return signed(
            {
                **INVOICE_EVENT,
                "id": event.event_id,
                "type": event.event_type,
                "livemode": event.livemode,
                "created": seconds(event.created_at),
            }
        )

    async def start_period(self, provider_subscription_id: str, start: datetime) -> None:
        item = self.stub.objects[provider_subscription_id]["items"]["data"][0]
        item["current_period_start"] = int(start.timestamp())

    async def cancel_at_period_end(self, provider_subscription_id: str) -> None:
        stored = self.stub.objects[provider_subscription_id]
        end = stored["items"]["data"][0]["current_period_end"]
        stored.update(cancel_at_period_end=True, cancel_at=end)

    async def start_next_period(self, provider_subscription_id: str) -> None:
        self.cross_the_boundary(provider_subscription_id)

    def cross_the_boundary(self, name: str) -> None:
        stored = self.stub.objects[name]
        item = stored["items"]["data"][0]
        start = item["current_period_end"]
        self.at = datetime.fromtimestamp(start, UTC)
        schedule = self.stub.objects.get(stored["schedule"] or "")
        phases = [] if schedule is None else schedule["phases"]
        entered = next((phase for phase in phases if phase["start_date"] == start), None)
        canceled = schedule is not None and schedule["end_behavior"] == "cancel"
        if stored["cancel_at_period_end"] or (canceled and entered is None):
            stored.update(
                status="canceled",
                ended_at=start,
                canceled_at=start,
                cancellation_details={"reason": "cancellation_requested"},
            )
            return
        end = start + int(PERIODS[CATALOG.known(item["price"]["id"]).interval].total_seconds())
        if schedule is not None:
            if entered is None:
                self.stub.release_schedule({}, schedule["id"])
            else:
                end = entered["end_date"]
                schedule["current_phase"] = {"start_date": start, "end_date": end}
                item["price"] = self.stub.prices[entered["items"][0]["price"]]
        item.update(current_period_start=start, current_period_end=end)
        settled, period_end = ((at - seconds(DAY_ZERO)) / 86_400 for at in (start, end))
        renewal = invoice(
            start, InvoiceState.PAID, period_end=period_end, settled=settled, subscription=name
        )
        self.seed_invoice(stored["customer"], name, renewal, created=start)

    async def seed_paid_subscription(self, provider_customer_id: str) -> SubscriptionFacts:
        paid = InvoiceState.PAID
        start = (self.at.replace(microsecond=0) - DAY_ZERO) / timedelta(days=1)
        facts = subscription(
            invoice(0, paid, first=True, period_end=start + 0.5, settled=start),
            invoice(1, paid, period_end=start + 30, settled=start + 0.5),
            created=start,
        )
        return self.seed(provider_customer_id, facts)

    async def checkout_is_expired(self, session_id: str) -> bool:
        return bool(self.stub.objects[session_id]["status"] == "expired")

    async def complete_checkout(self, session_id: str) -> None:
        self.stub.objects[session_id].update(status="complete", url=None)

    async def scheduled_plan_change(
        self, provider_subscription_id: str
    ) -> PlanChangeRequest | None:
        stored = self.stub.objects[provider_subscription_id]
        schedule = self.stub.objects.get(stored["schedule"] or "")
        if schedule is None or len(schedule["phases"]) < 2:
            return None
        _, upcoming = schedule["phases"]
        price = CATALOG.known(upcoming["items"][0]["price"])
        return PlanChangeRequest(
            provider_customer_id=stored["customer"],
            provider_subscription_id=provider_subscription_id,
            target_plan_version_id=price.plan_version_id,
            effective_at=datetime.fromtimestamp(upcoming["start_date"], UTC),
        )

    def seed(self, customer: str, facts: SubscriptionFacts) -> SubscriptionFacts:
        price = CATALOG.offered(facts.plan_version_id, facts.interval, facts.currency)
        facts = facts.model_copy(update={"price_id": price.price_id})
        ends = [seconds(item.period_end) for item in facts.invoices]
        ended = None if facts.ended_at is None else seconds(facts.ended_at)
        reason = None if facts.end_reason is None else END_REASONS[facts.end_reason]
        start = seconds(facts.created_at)
        self.stub.add(
            {
                "id": facts.subscription_id,
                "object": "subscription",
                "customer": customer,
                "status": "active" if ended is None else "canceled",
                "created": start,
                "currency": facts.currency.value.lower(),
                "cancel_at": None,
                "cancel_at_period_end": False,
                "canceled_at": ended,
                "ended_at": ended,
                "cancellation_details": {"reason": reason},
                "schedule": None,
                "metadata": {"tenant_id": "tenant-1"},
                "default_payment_method": "pm_1",
                "items": {
                    "object": "list",
                    "has_more": False,
                    "data": [
                        {
                            "id": f"si_{facts.subscription_id}",
                            "object": "subscription_item",
                            "quantity": 1,
                            "price": self.stub.prices[price.price_id],
                            "current_period_start": start,
                            "current_period_end": max(ends, default=start + 1),
                        }
                    ],
                },
            }
        )
        for number, item in enumerate(facts.invoices):
            self.seed_invoice(customer, facts.subscription_id, item, created=start + number)
        return facts

    def seed_invoice(
        self, customer: str, owner: str, facts: InvoiceFacts, *, created: int
    ) -> Document:
        settled = None if facts.settled_at is None else seconds(facts.settled_at)
        payment = f"pi_{facts.invoice_id}"
        due = facts.due_at
        if facts.attempt_failed:
            self.stub.add(
                {
                    "id": f"ch_{facts.invoice_id}",
                    "object": "charge",
                    "customer": customer,
                    "payment_intent": payment,
                    "status": "failed",
                }
            )
        self.stub.add(
            {
                "id": payment,
                "object": "payment_intent",
                "customer": customer,
                "status": _intent_status(facts),
                "next_action": None,
                "last_payment_error": None,
                "metadata": {},
            }
        )
        return self.stub.add(
            {
                "id": facts.invoice_id,
                "object": "invoice",
                "metadata": {},
                "customer": customer,
                "created": created,
                "status": STATUS[facts.state],
                "billing_reason": (
                    "subscription_create" if facts.is_first else "subscription_cycle"
                ),
                "attempted": (
                    facts.attempt_failed or facts.settling or facts.state is InvoiceState.PAID
                ),
                "attempt_count": 1,
                "due_date": None if due is None else seconds(due),
                "period_end": created,
                "status_transitions": {
                    "paid_at": settled if facts.state is InvoiceState.PAID else None,
                    "voided_at": settled if facts.state is InvoiceState.VOID else None,
                },
                "parent": {"subscription_details": {"subscription": owner}},
                "lines": _lines(facts, created),
                "payments": [_payment(facts, payment)],
            }
        )


def _intent_status(facts: InvoiceFacts) -> str:
    if facts.settling:
        return "processing"
    if facts.state is InvoiceState.PAID:
        return "succeeded"
    return "canceled" if facts.state is InvoiceState.VOID else "requires_payment_method"


def _payment(facts: InvoiceFacts, intent: str) -> Document:
    return {
        "id": f"inpay_{facts.invoice_id}",
        "object": "invoice_payment",
        "status": {InvoiceState.PAID: "paid", InvoiceState.VOID: "canceled"}.get(
            facts.state, "open"
        ),
        "payment": {"type": "payment_intent", "payment_intent": intent},
    }


def _lines(facts: InvoiceFacts, created: int) -> list[Document]:
    last = seconds(facts.period_end)
    ends = (min(created, last), min(created, last), last)
    return [
        {
            "id": f"il_{facts.invoice_id}_{number}",
            "object": "line_item",
            "parent": {
                "type": "subscription_item_details",
                "subscription_item_details": {"proration": False},
                "invoice_item_details": None,
            },
            "period": {"start": created, "end": end},
        }
        for number, end in enumerate(ends)
    ]
