import json
import logging
import re
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import uuid4

import stripe
from anyio import to_thread
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, TypeAdapter
from stripe.params import (
    InvoiceCreatePreviewParamsSubscriptionDetails,
    SubscriptionScheduleUpdateParamsPhase,
    SubscriptionScheduleUpdateParamsPhaseDiscount,
    SubscriptionScheduleUpdateParamsPhaseItem,
)

from limnopulse_core.core.errors import (
    AuthError,
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    LimnopulseError,
    NotFoundError,
    ProviderEventRejected,
    ProviderEventRejection,
)
from limnopulse_core.domain.billing import (
    EVENT_TYPE_PATTERN,
    SETTLED_INVOICE_STATES,
    BillingCurrency,
    BillingInterval,
    InvoiceFacts,
    InvoiceState,
    ProviderEvidence,
    ProviderObjectId,
    SubscriptionEnd,
    SubscriptionFacts,
)
from limnopulse_core.domain.plans import PlanVersionId
from limnopulse_core.domain.v2_common import require_utc
from limnopulse_core.repositories.billing import (
    CheckoutRequest,
    CheckoutState,
    OpenCheckout,
    PlanChangePreview,
    PlanChangeRequest,
    PlanState,
    ProviderEvent,
    ScheduledPlan,
)

PINNED_API_VERSION = "2026-12-16.endive"
CONNECT_TIMEOUT_SECONDS = 3.0
READ_TIMEOUT_SECONDS = 7.0
MAX_NETWORK_RETRIES = 2
SIGNATURE_TOLERANCE_SECONDS = 300
MAX_WEBHOOK_SECRETS = 2
PAGE_LIMIT = 100
CLOCK_SKEW = timedelta(minutes=1)
_SETTLED_MARK = "billing_settled"
_SUCCESS = range(200, 300)
_CONFLICT = 409
_FAILED_DEPENDENCY = 424
_SERVER_ERROR = 500
_KEY_PATTERN = re.compile(r"(?:sk|rk|rkcs)_(test|live)_[A-Za-z0-9_]+")
_WEBHOOK_SECRET_PATTERN = re.compile(r"whsec_\S+")
_OWED_STATUSES: tuple[Literal["open", "uncollectible"], ...] = ("open", "uncollectible")
_LIVE_STATUSES = frozenset({"incomplete", "trialing", "active", "past_due", "unpaid", "paused"})
_IN_FLIGHT = frozenset({"processing", "succeeded"})
_VOUCHERS = frozenset({"boleto_display_details", "pix_display_qr_code"})
_NEEDS_CUSTOMER = frozenset(
    {
        "authentication_not_handled",
        "authentication_required",
        "invoice_payment_intent_requires_action",
    }
)
_INVOICE_STATES: Mapping[str | None, InvoiceState] = {
    "open": InvoiceState.OPEN,
    "paid": InvoiceState.PAID,
    "void": InvoiceState.VOID,
    "uncollectible": InvoiceState.UNCOLLECTIBLE,
}
_END_REASONS: Mapping[str | None, SubscriptionEnd] = {
    None: SubscriptionEnd.OTHER,
    "canceled_by_retention_policy": SubscriptionEnd.OTHER,
    "cancellation_requested": SubscriptionEnd.CUSTOMER,
    "payment_disputed": SubscriptionEnd.OTHER,
    "payment_failed": SubscriptionEnd.NON_PAYMENT,
}


class StripeMode(StrEnum):
    TEST = "test"
    LIVE = "live"


class CatalogPrice(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    price_id: ProviderObjectId
    plan_version_id: PlanVersionId
    interval: BillingInterval
    currency: BillingCurrency
    offered: StrictBool = True


@dataclass(frozen=True)
class PriceCatalog:
    prices: tuple[CatalogPrice, ...]

    def __post_init__(self) -> None:
        offered = [
            (price.plan_version_id, price.interval, price.currency)
            for price in self.prices
            if price.offered
        ]
        if len({price.price_id for price in self.prices}) != len(self.prices):
            raise ValueError("a price is listed once")
        if len(set(offered)) != len(offered):
            raise ValueError("one price is offered for a plan, an interval and a currency")

    def offered(
        self, plan_version_id: str, interval: BillingInterval, currency: BillingCurrency
    ) -> CatalogPrice:
        for price in self.prices:
            if price.offered and (price.plan_version_id, price.interval, price.currency) == (
                plan_version_id,
                interval,
                currency,
            ):
                return price
        raise NotFoundError("the PlanVersion has no price for this interval and currency")

    def known(self, price_id: str) -> CatalogPrice:
        for price in self.prices:
            if price.price_id == price_id:
                return price
        raise _unexpected(BillingProviderErrorCode.UNKNOWN_PRICE)


_PRICES = TypeAdapter(tuple[CatalogPrice, ...])


def parse_price_catalog(document: str) -> PriceCatalog:
    return PriceCatalog(_PRICES.validate_json(document))


def key_mode(secret_key: str) -> StripeMode | None:
    match = _KEY_PATTERN.fullmatch(secret_key)
    return None if match is None else StripeMode(match.group(1))


def api_version_matches(sdk_version: str = stripe.api_version) -> bool:
    return sdk_version == PINNED_API_VERSION


@dataclass(frozen=True)
class StripeBillingConfig:
    mode: StripeMode
    secret_key: str = field(repr=False)
    prices: PriceCatalog
    webhook_secrets: tuple[str, ...] = field(default=(), repr=False)
    portal_configuration_id: str | None = None

    def __post_init__(self) -> None:
        if key_mode(self.secret_key) is not self.mode:
            raise ValueError("the secret key does not belong to the configured mode")
        if len(self.webhook_secrets) > MAX_WEBHOOK_SECRETS or not all(
            _WEBHOOK_SECRET_PATTERN.fullmatch(secret) for secret in self.webhook_secrets
        ):
            raise ValueError("one or two webhook signing secrets are accepted")


class _EventEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)

    id: ProviderObjectId
    object: Literal["event"]
    type: str = Field(pattern=EVENT_TYPE_PATTERN, max_length=128)
    livemode: StrictBool
    created: StrictInt = Field(ge=0, le=253_402_300_799)
    api_version: str | None
    data: dict[str, Any]


class _EventIdentifiers(BaseModel):
    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    customer_id: ProviderObjectId | None
    subscription_id: ProviderObjectId | None


@dataclass(frozen=True)
class _Payments:
    intents: Mapping[str, stripe.PaymentIntent]
    charges: Mapping[str, stripe.Charge]
    failed: frozenset[str]
    succeeded: frozenset[str]


@dataclass(frozen=True)
class _PlanChange:
    subscription: stripe.Subscription
    item: stripe.SubscriptionItem
    current: CatalogPrice
    target: CatalogPrice
    effective_at: int
    immediate: bool
    schedule: stripe.SubscriptionSchedule | None

    @property
    def quantity(self) -> int:
        return 1 if self.item.quantity is None else self.item.quantity


def _utc_now() -> datetime:
    return datetime.now(UTC)


class StripeBillingProvider:
    def __init__(
        self,
        config: StripeBillingConfig,
        *,
        clock: Callable[[], datetime] = _utc_now,
        http_client: stripe.HTTPClient | None = None,
    ) -> None:
        logging.getLogger("stripe").setLevel(logging.WARNING)
        stripe.log = None
        setattr(stripe._util, "STRIPE_LOG", None)  # noqa: B010
        self._config = config
        self._clock = clock
        self._stripe = stripe.StripeClient(
            config.secret_key,
            stripe_version=PINNED_API_VERSION,
            max_network_retries=MAX_NETWORK_RETRIES,
            http_client=http_client
            or stripe.RequestsClient(timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS)),
        )

    async def create_customer(self, tenant_id: str, *, idempotency_key: str) -> str:
        def call() -> str:
            customer = self._stripe.v1.customers.create(
                {"metadata": {"tenant_id": tenant_id}},
                {"idempotency_key": _derived_key("customer", idempotency_key)},
            )
            self._require_mode(customer.livemode)
            return customer.id

        return await _run("create_customer", call)

    async def open_checkout(self, request: CheckoutRequest) -> OpenCheckout:
        _require_https(request.success_url)
        _require_https(request.cancel_url)
        price = self._config.prices.offered(
            request.plan_version_id, request.interval, request.currency
        )

        def call() -> OpenCheckout:
            session = self._stripe.v1.checkout.sessions.create(
                {
                    "mode": "subscription",
                    "customer": request.provider_customer_id,
                    "client_reference_id": request.tenant_id,
                    "line_items": [{"price": price.price_id, "quantity": 1}],
                    "subscription_data": {"metadata": {"tenant_id": request.tenant_id}},
                    "adaptive_pricing": {"enabled": False},
                    "excluded_payment_method_types": ["pix"],
                    "success_url": request.success_url,
                    "cancel_url": request.cancel_url,
                },
                {
                    "idempotency_key": _derived_key(
                        "checkout", json.dumps([request.tenant_id, request.idempotency_key])
                    )
                },
            )
            try:
                session, state = self._checkout_session(session.id)
            except stripe.StripeError as error:
                code, _ = _failure(error, error.http_status or 0)
                if code not in (
                    BillingProviderErrorCode.PROVIDER_UNAVAILABLE,
                    BillingProviderErrorCode.OBJECT_MISSING,
                ):
                    raise
                raise BillingProviderError(
                    "the created checkout session could not be read back",
                    retryable=True,
                    code=BillingProviderErrorCode.CONNECTION_FAILED,
                ) from None
            if state is not CheckoutState.OPEN:
                raise ConflictError("the checkout session is no longer open")
            if session.url is None:
                raise _unexpected(BillingProviderErrorCode.MISSING_CHECKOUT_URL)
            return OpenCheckout(
                session_id=session.id,
                tenant_id=request.tenant_id,
                plan_version_id=request.plan_version_id,
                interval=request.interval,
                currency=request.currency,
                url=session.url,
                expires_at=_instant(session.expires_at),
            )

        return await _run("open_checkout", call)

    async def read_checkout(self, session_id: str) -> CheckoutState:
        try:
            return await _run("read_checkout", lambda: self._checkout_state(session_id))
        except NotFoundError:
            missing = _unexpected(BillingProviderErrorCode.OBJECT_MISSING)
        raise missing

    async def expire_checkout(self, session_id: str) -> None:
        def call() -> None:
            state = CheckoutState.EXPIRED
            try:
                self._stripe.v1.checkout.sessions.expire(
                    session_id, {}, {"idempotency_key": _single_use_key("expire")}
                )
            except stripe.InvalidRequestError as error:
                if error.code == "resource_missing":
                    raise
                state = self._checkout_state(session_id)
                if state is CheckoutState.OPEN:
                    raise
            if state is CheckoutState.COMPLETE:
                raise ConflictError("the checkout session is complete")

        await _run("expire_checkout", call)

    async def open_portal(self, provider_customer_id: str, *, return_url: str) -> str:
        _require_https(return_url)
        configuration_id = self._config.portal_configuration_id
        if configuration_id is None:
            raise _unexpected(BillingProviderErrorCode.PORTAL_NOT_CONFIGURED)

        def call() -> str:
            configuration = self._stripe.v1.billing_portal.configurations.retrieve(configuration_id)
            self._require_mode(configuration.livemode)
            if violations := portal_violations(configuration):
                raise BillingProviderError(
                    f"the portal configuration is refused: {', '.join(violations)}",
                    retryable=False,
                    code=BillingProviderErrorCode.PORTAL_CONFIGURATION_REFUSED,
                )
            session = self._stripe.v1.billing_portal.sessions.create(
                {
                    "customer": provider_customer_id,
                    "configuration": configuration_id,
                    "return_url": return_url,
                },
                {"idempotency_key": _single_use_key("portal")},
            )
            self._require_mode(session.livemode)
            return session.url

        return await _run("open_portal", call)

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        abandoned = threading.Event()

        def wanted() -> None:
            if abandoned.is_set():
                raise _unavailable()

        try:
            return await _run(
                "retrieve_evidence",
                lambda: self._evidence(provider_customer_id, wanted),
                abandon_on_cancel=True,
            )
        finally:
            abandoned.set()

    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> PlanState:
        return await _run(
            "read_plan_state",
            lambda: self._plan_state(provider_customer_id, provider_subscription_id),
        )

    async def preview_plan_change(self, request: PlanChangeRequest) -> PlanChangePreview:
        require_utc(request.effective_at, "effective_at")

        def call() -> PlanChangePreview:
            planned = self._plan_change(request)
            details: InvoiceCreatePreviewParamsSubscriptionDetails = {
                "items": [
                    {
                        "id": planned.item.id,
                        "price": planned.target.price_id,
                        "quantity": planned.quantity,
                    }
                ],
                "proration_behavior": "none",
            }
            if planned.immediate:
                details["proration_behavior"] = "always_invoice"
                details["proration_date"] = planned.effective_at
            invoice = self._stripe.v1.invoices.create_preview(
                {
                    "customer": request.provider_customer_id,
                    "subscription": request.provider_subscription_id,
                    "subscription_details": details,
                }
            )
            self._require_mode(invoice.livemode)
            if invoice.currency.upper() != planned.current.currency.value:
                raise _unexpected(BillingProviderErrorCode.CURRENCY_MISMATCH)
            return PlanChangePreview(
                currency=planned.current.currency,
                amount_due_minor=max(invoice.amount_due, 0),
                effective_at=request.effective_at,
            )

        return await _run("preview_plan_change", call)

    async def schedule_plan_change(
        self, request: PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        require_utc(request.effective_at, "effective_at")

        def call() -> None:
            planned = self._plan_change(request)
            if planned.immediate:
                self._upgrade_now(planned, idempotency_key)
            elif planned.target.price_id == planned.current.price_id:
                self._keep_plan(planned, idempotency_key)
            else:
                self._change_at_period_end(planned, idempotency_key)

        await _run("schedule_plan_change", call)

    def verify_event(self, payload: bytes, signature: str) -> ProviderEvent:
        if not any(
            _signed_by(payload, signature, secret) for secret in self._config.webhook_secrets
        ):
            raise AuthError("the event signature is not valid")
        envelope = _parsed(lambda: _EventEnvelope.model_validate(json.loads(payload.decode())))
        if envelope is None:
            raise ProviderEventRejected(ProviderEventRejection.MALFORMED)
        if envelope.livemode is not self._livemode:
            raise ProviderEventRejected(ProviderEventRejection.MODE_MISMATCH, event_id=envelope.id)
        if envelope.api_version != PINNED_API_VERSION:
            raise ProviderEventRejected(
                ProviderEventRejection.VERSION_MISMATCH, event_id=envelope.id
            )
        named = _parsed(lambda: _identifiers(envelope.data.get("object")))
        if named is None:
            raise ProviderEventRejected(ProviderEventRejection.MALFORMED, event_id=envelope.id)
        return ProviderEvent(
            event_id=envelope.id,
            event_type=envelope.type,
            livemode=envelope.livemode,
            created_at=_instant(envelope.created),
            provider_customer_id=named.customer_id,
            provider_subscription_id=named.subscription_id,
        )

    @property
    def _livemode(self) -> bool:
        return self._config.mode is StripeMode.LIVE

    def _require_mode(self, livemode: bool) -> None:
        if livemode is not self._livemode:
            raise _unexpected(BillingProviderErrorCode.MODE_MISMATCH)

    def _checkout_state(self, session_id: str) -> CheckoutState:
        return self._checkout_session(session_id)[1]

    def _checkout_session(self, session_id: str) -> tuple[stripe.checkout.Session, CheckoutState]:
        session = self._stripe.v1.checkout.sessions.retrieve(session_id)
        self._require_mode(session.livemode)
        if session.status not in tuple(CheckoutState):
            raise _unexpected(BillingProviderErrorCode.UNKNOWN_CHECKOUT_STATUS)
        return session, CheckoutState(session.status)

    def _evidence(self, customer_id: str, wanted: Callable[[], None]) -> ProviderEvidence:
        retrieved_at = self._clock()
        wanted()
        customer = self._stripe.v1.customers.retrieve(customer_id)
        if getattr(customer, "deleted", None):
            raise _unexpected(BillingProviderErrorCode.CUSTOMER_DELETED)
        self._require_mode(customer.livemode)
        wanted()
        listed = {
            subscription.id: subscription
            for subscription in _while_wanted(
                self._stripe.v1.subscriptions.list(
                    {"customer": customer_id, "status": "all", "limit": PAGE_LIMIT}
                ).auto_paging_iter(),
                wanted,
            )
        }
        subscriptions = {
            name: subscription
            for name, subscription in listed.items()
            if subscription.status != "incomplete_expired"
        }
        wanted()
        invoices = {
            invoice.id: invoice
            for invoice in _while_wanted(
                self._stripe.v1.invoices.list(
                    {"customer": customer_id, "limit": PAGE_LIMIT, "expand": ["data.payments"]}
                ).auto_paging_iter(),
                wanted,
            )
            if invoice.status != "draft"
        }
        payments = (
            self._payments(customer_id, wanted)
            if invoices
            else _Payments({}, {}, frozenset(), frozenset())
        )
        facts: dict[str, list[tuple[int, InvoiceFacts]]] = {name: [] for name in subscriptions}
        for invoice in invoices.values():
            wanted()
            owner = _invoice_subscription(invoice)
            if owner in facts:
                self._require_mode(invoice.livemode)
                facts[owner].append(
                    (invoice.created, self._invoice_facts(invoice, payments, wanted))
                )
            elif owner in listed:
                self._require_mode(invoice.livemode)
                if self._has_unsettled_payment(invoice, payments, wanted):
                    raise _unexpected(BillingProviderErrorCode.PAYMENT_ON_EXPIRED_SUBSCRIPTION)
        return ProviderEvidence(
            provider_customer_id=customer_id,
            retrieved_at=retrieved_at,
            subscriptions=tuple(
                self._subscription_facts(subscription, facts[subscription.id])
                for subscription in sorted(
                    subscriptions.values(), key=lambda item: (item.created, item.id)
                )
            ),
        )

    def _payments(self, customer_id: str, wanted: Callable[[], None]) -> _Payments:
        wanted()
        intents = {
            intent.id: intent
            for intent in _while_wanted(
                self._stripe.v1.payment_intents.list(
                    {"customer": customer_id, "limit": PAGE_LIMIT}
                ).auto_paging_iter(),
                wanted,
            )
        }
        charges: dict[str, stripe.Charge] = {}
        charged: dict[str, set[str]] = {"failed": set(), "succeeded": set()}
        wanted()
        for charge in _while_wanted(
            self._stripe.v1.charges.list(
                {"customer": customer_id, "limit": PAGE_LIMIT}
            ).auto_paging_iter(),
            wanted,
        ):
            charges[charge.id] = charge
            if charge.status in charged:
                charged[charge.status].add(_identifier(charge.payment_intent) or charge.id)
        return _Payments(
            intents, charges, frozenset(charged["failed"]), frozenset(charged["succeeded"])
        )

    def _subscription_facts(
        self, subscription: stripe.Subscription, invoices: Iterable[tuple[int, InvoiceFacts]]
    ) -> SubscriptionFacts:
        self._require_mode(subscription.livemode)
        _, price = self._priced_item(subscription)
        ended_at, end_reason = _subscription_end(subscription)
        ordered = sorted(invoices, key=lambda pair: (pair[0], pair[1].invoice_id))
        return SubscriptionFacts(
            subscription_id=subscription.id,
            price_id=price.price_id,
            plan_version_id=price.plan_version_id,
            interval=price.interval,
            currency=price.currency,
            created_at=_instant(subscription.created),
            ended_at=ended_at,
            end_reason=end_reason,
            invoices=tuple(invoice for _, invoice in ordered),
        )

    def _priced_item(
        self, subscription: stripe.Subscription
    ) -> tuple[stripe.SubscriptionItem, CatalogPrice]:
        items = subscription["items"]
        if items.has_more or len(items.data) != 1:
            raise _unexpected(BillingProviderErrorCode.UNEXPECTED_SUBSCRIPTION_ITEMS)
        item: stripe.SubscriptionItem = items.data[0]
        price = self._config.prices.known(item.price.id)
        _require_catalog_price(item.price, price, subscription.currency)
        return item, price

    def _require_no_downgrade(self, item: stripe.SubscriptionItem, target: CatalogPrice) -> None:
        stored = self._stripe.v1.prices.retrieve(target.price_id)
        self._require_mode(stored.livemode)
        _require_catalog_price(stored, target, stored.currency)
        if stored.unit_amount is None or item.price.unit_amount is None:
            raise _unexpected(BillingProviderErrorCode.PRICE_WITHOUT_AMOUNT)
        if stored.unit_amount < item.price.unit_amount:
            raise ConflictError("a cheaper plan starts at the end of the period")

    def _require_nothing_owed(self, request: PlanChangeRequest) -> None:
        for status in _OWED_STATUSES:
            owed = self._stripe.v1.invoices.list(
                {
                    "customer": request.provider_customer_id,
                    "subscription": request.provider_subscription_id,
                    "status": status,
                    "limit": 1,
                }
            )
            if owed.data:
                raise ConflictError("a dearer plan waits until the subscription owes nothing")

    def _invoice_facts(
        self, invoice: stripe.Invoice, payments: _Payments, wanted: Callable[[], None]
    ) -> InvoiceFacts:
        state = _INVOICE_STATES.get(invoice.status)
        if state is None:
            raise _unexpected(BillingProviderErrorCode.UNKNOWN_INVOICE_STATUS)
        settled_at = {
            InvoiceState.PAID: invoice.status_transitions.paid_at,
            InvoiceState.VOID: invoice.status_transitions.voided_at,
        }.get(state)
        if state in SETTLED_INVOICE_STATES and settled_at is None:
            raise _unexpected(BillingProviderErrorCode.MISSING_SETTLEMENT_INSTANT)
        active, names = self._invoice_payments(invoice, wanted)
        intents = [self._intent(name, payments, wanted) for name in active]
        in_flight = any(intent.status in _IN_FLIGHT for intent in intents)
        waiting = any(
            intent.status == "requires_action"
            and intent.next_action is not None
            and intent.next_action.type in _VOUCHERS
            for intent in intents
        )
        refused = (
            state not in SETTLED_INVOICE_STATES
            and invoice.attempted
            and not in_flight
            and not waiting
        )
        return InvoiceFacts(
            invoice_id=invoice.id,
            state=state,
            is_first=invoice.billing_reason == "subscription_create",
            attempt_failed=(
                refused
                or invoice.attempt_count > 1
                or not payments.failed.isdisjoint(names)
                or any(intent.last_payment_error is not None for intent in intents)
            ),
            settling=state is InvoiceState.OPEN and in_flight,
            period_end=_instant(self._service_period_end(invoice, wanted)),
            due_at=None if invoice.due_date is None else _instant(invoice.due_date),
            settled_at=None if settled_at is None else _instant(settled_at),
        )

    def _intent(
        self, name: str, payments: _Payments, wanted: Callable[[], None]
    ) -> stripe.PaymentIntent:
        if found := payments.intents.get(name):
            return found
        wanted()
        return self._stripe.v1.payment_intents.retrieve(name)

    def _has_unsettled_payment(
        self, invoice: stripe.Invoice, payments: _Payments, wanted: Callable[[], None]
    ) -> bool:
        any_taken = False
        for item in self._payment_items(invoice, wanted):
            name = _identifier(getattr(item.payment, "payment_intent", None))
            charge = _identifier(getattr(item.payment, "charge", None))
            taken = item.status == "paid" or not payments.succeeded.isdisjoint((name, charge))
            intent = None if name is None else self._intent(name, payments, wanted)
            if not (taken or (intent is not None and intent.status == "succeeded")):
                continue
            marked = intent or (
                invoice if charge is None else self._charge(charge, payments, wanted)
            )
            if not _is_settled(marked):
                return True
            any_taken = True
        return invoice.status == "paid" and not any_taken and not _is_settled(invoice)

    def _charge(self, name: str, payments: _Payments, wanted: Callable[[], None]) -> stripe.Charge:
        if found := payments.charges.get(name):
            return found
        wanted()
        return self._stripe.v1.charges.retrieve(name)

    def _payment_items(
        self, invoice: stripe.Invoice, wanted: Callable[[], None]
    ) -> Iterable[stripe.InvoicePayment]:
        listed = invoice.payments
        if listed is None:
            raise _unexpected(BillingProviderErrorCode.MISSING_INVOICE_PAYMENTS)
        if not listed.has_more:
            return listed.data
        wanted()
        return _while_wanted(
            self._stripe.v1.invoice_payments.list(
                {"invoice": invoice.id, "limit": PAGE_LIMIT}
            ).auto_paging_iter(),
            wanted,
        )

    def _invoice_payments(
        self, invoice: stripe.Invoice, wanted: Callable[[], None]
    ) -> tuple[list[str], set[str]]:
        active: list[str] = []
        names: set[str] = set()
        for item in self._payment_items(invoice, wanted):
            intent = _identifier(getattr(item.payment, "payment_intent", None))
            charge = _identifier(getattr(item.payment, "charge", None))
            names.update(name for name in (intent, charge) if name is not None)
            if intent is not None and item.status == "open":
                active.append(intent)
        return active, names

    def _service_period_end(self, invoice: stripe.Invoice, wanted: Callable[[], None]) -> int:
        lines: Iterable[stripe.InvoiceLineItem] = invoice.lines.data
        if invoice.lines.has_more:
            wanted()
            lines = _while_wanted(
                self._stripe.v1.invoices.line_items.list(
                    invoice.id, {"limit": PAGE_LIMIT}
                ).auto_paging_iter(),
                wanted,
            )
        ends = (line.period.end for line in lines if _bills_the_subscription(line))
        return max(ends, default=invoice.period_end)

    def _plan_state(self, customer_id: str, subscription_id: str) -> PlanState:
        subscription = self._stripe.v1.subscriptions.retrieve(
            subscription_id, {"expand": ["schedule"]}
        )
        self._require_mode(subscription.livemode)
        if _identifier(subscription.customer) != customer_id:
            raise NotFoundError("the provider customer has no such subscription")
        if (
            subscription.status == "incomplete_expired"
            or _subscription_end(subscription)[0] is not None
        ):
            raise NotFoundError("the subscription has ended")
        schedule = subscription.schedule
        if isinstance(schedule, str):
            raise _unexpected(BillingProviderErrorCode.INVALID_FACTS)
        item, price = self._priced_item(subscription)
        ends_at = _cancellation(subscription, schedule, item)
        return PlanState(
            plan_version_id=price.plan_version_id,
            interval=price.interval,
            currency=price.currency,
            period_end=_instant(item.current_period_end),
            ends_at=None if ends_at is None else _instant(ends_at),
            scheduled=None if schedule is None else self._scheduled_plan(schedule, price),
        )

    def _scheduled_plan(
        self, schedule: stripe.SubscriptionSchedule, current: CatalogPrice
    ) -> ScheduledPlan | None:
        try:
            upcoming = _next_phase(schedule)
        except ConflictError:
            raise _unexpected(BillingProviderErrorCode.INVALID_FACTS) from None
        if upcoming is None:
            return None
        price_id = _phase_price(upcoming)
        if price_id is None:
            raise _unexpected(BillingProviderErrorCode.UNEXPECTED_SUBSCRIPTION_ITEMS)
        if price_id == current.price_id:
            return None
        plan_version_id = self._config.prices.known(price_id).plan_version_id
        return ScheduledPlan(plan_version_id, _instant(upcoming.start_date))

    def _plan_change(self, request: PlanChangeRequest) -> _PlanChange:
        subscription = self._stripe.v1.subscriptions.retrieve(request.provider_subscription_id)
        self._require_mode(subscription.livemode)
        if _identifier(subscription.customer) != request.provider_customer_id:
            raise NotFoundError("the provider customer has no such subscription")
        if (
            subscription.status in ("incomplete", "incomplete_expired")
            or _subscription_end(subscription)[0] is not None
        ):
            raise ConflictError("the subscription is not in service")
        if subscription.cancel_at is not None or subscription.cancel_at_period_end:
            raise ConflictError("the subscription is set to end")
        name = _identifier(subscription.schedule)
        schedule = None if name is None else self._stripe.v1.subscription_schedules.retrieve(name)
        if schedule is not None and schedule.end_behavior == "cancel":
            raise ConflictError("the subscription is set to end")
        item, current = self._priced_item(subscription)
        target = (
            current
            if request.target_plan_version_id == current.plan_version_id
            else self._config.prices.offered(
                request.target_plan_version_id, current.interval, current.currency
            )
        )
        effective_at = int(request.effective_at.timestamp())
        at_period_end = effective_at == item.current_period_end
        started = item.current_period_start <= effective_at < item.current_period_end
        if not at_period_end and not (
            started and request.effective_at <= self._clock() + CLOCK_SKEW
        ):
            raise ConflictError("the billing period does not match the plan change")
        if effective_at == item.current_period_start and (
            target.price_id != current.price_id
            or (schedule is not None and _next_phase(schedule) is not None)
        ):
            raise ConflictError("the boundary of the plan change has passed")
        if not at_period_end and target.price_id != current.price_id:
            self._require_no_downgrade(item, target)
            self._require_nothing_owed(request)
        return _PlanChange(
            subscription, item, current, target, effective_at, not at_period_end, schedule
        )

    def _upgrade_now(self, planned: _PlanChange, key: str) -> None:
        schedule = planned.schedule
        if schedule is not None and _next_phase(schedule) is not None:
            raise ConflictError("another plan change is scheduled")
        if planned.target.price_id == planned.current.price_id:
            return
        if schedule is not None:
            self._stripe.v1.subscription_schedules.release(
                schedule.id, {}, {"idempotency_key": _derived_key("release", key)}
            )
        self._stripe.v1.subscriptions.update(
            planned.subscription.id,
            {
                "items": [
                    {
                        "id": planned.item.id,
                        "price": planned.target.price_id,
                        "quantity": planned.quantity,
                    }
                ],
                "payment_behavior": "error_if_incomplete",
                "proration_behavior": "always_invoice",
                "proration_date": planned.effective_at,
            },
            {"idempotency_key": _derived_key("plan-change", key)},
        )

    def _keep_plan(self, planned: _PlanChange, key: str) -> None:
        schedule = planned.schedule
        if schedule is not None:
            self._stripe.v1.subscription_schedules.release(
                schedule.id, {}, {"idempotency_key": _derived_key("plan-change", key)}
            )
            released = self._stripe.v1.subscriptions.retrieve(planned.subscription.id)
            _, price = self._priced_item(released)
            if price.price_id != planned.current.price_id:
                raise ConflictError("the scheduled plan change has already taken effect")

    def _change_at_period_end(self, planned: _PlanChange, key: str) -> None:
        schedule = planned.schedule
        if schedule is None:
            schedule = self._stripe.v1.subscription_schedules.create(
                {"from_subscription": planned.subscription.id},
                {"idempotency_key": _derived_key("schedule", key)},
            )
        refused: stripe.IdempotencyError | None = None
        try:
            self._stripe.v1.subscription_schedules.update(
                schedule.id,
                {
                    "end_behavior": "release",
                    "proration_behavior": "none",
                    "phases": _phases(schedule, planned),
                },
                {"idempotency_key": _derived_key("plan-change", key)},
            )
        except stripe.IdempotencyError as error:
            refused = error
        stored = self._stripe.v1.subscription_schedules.retrieve(schedule.id)
        running = _current_phase(stored)
        upcoming = running if running.start_date == planned.effective_at else _next_phase(stored)
        if upcoming is None or (upcoming.start_date, _phase_price(upcoming)) != (
            planned.effective_at,
            planned.target.price_id,
        ):
            raise refused or ConflictError("the scheduled plan change is not in effect")


def _is_settled(marked: stripe.PaymentIntent | stripe.Charge | stripe.Invoice) -> bool:
    metadata: Any = marked.metadata
    return metadata is not None and bool(metadata.to_dict().get(_SETTLED_MARK, "").strip())


def portal_violations(configuration: stripe.billing_portal.Configuration) -> tuple[str, ...]:
    features = configuration.features
    cancel = features.subscription_cancel
    pause = getattr(features, "subscription_pause", None)
    checks = {
        "inactive": not configuration.active,
        "subscription_update": features.subscription_update.enabled,
        "subscription_pause": pause is not None and pause.enabled,
        "customer_update": features.customer_update.enabled,
        "subscription_cancel": not cancel.enabled or cancel.mode != "at_period_end",
    }
    return tuple(name for name, violated in checks.items() if violated)


async def _run[T](operation: str, call: Callable[[], T], *, abandon_on_cancel: bool = False) -> T:
    return await to_thread.run_sync(_guarded, operation, call, abandon_on_cancel=abandon_on_cancel)


def _while_wanted[T](items: Iterable[T], wanted: Callable[[], None]) -> Iterator[T]:
    for item in items:
        yield item
        wanted()


def _guarded[T](operation: str, call: Callable[[], T]) -> T:
    failure: LimnopulseError
    try:
        return call()
    except LimnopulseError as error:
        failure = error
    except stripe.StripeError as error:
        failure = _classified(operation, error)
    except (ValueError, AttributeError, KeyError, TypeError):
        failure = BillingProviderError(
            f"{operation} returned facts outside the contract",
            retryable=False,
            code=BillingProviderErrorCode.INVALID_FACTS,
        )
    failure.__context__ = None
    raise failure


def _classified(operation: str, error: stripe.StripeError) -> LimnopulseError:
    status = error.http_status or 0
    if isinstance(error, stripe.IdempotencyError) and status != _CONFLICT:
        return ConflictError("the idempotency key belongs to another request")
    code, retryable = _failure(error, status)
    param = str(getattr(error, "param", None) or "")
    if (
        code is BillingProviderErrorCode.OBJECT_MISSING
        and "price" not in param
        and param != "configuration"
    ):
        return NotFoundError(f"{operation} found no such provider object")
    return BillingProviderError(
        f"{operation} failed with {code.value} and HTTP status {status}",
        retryable=retryable,
        code=code,
    )


def _failure(error: stripe.StripeError, status: int) -> tuple[BillingProviderErrorCode, bool]:
    if isinstance(error, stripe.APIConnectionError):
        return BillingProviderErrorCode.CONNECTION_FAILED, True
    if isinstance(error, stripe.RateLimitError):
        return BillingProviderErrorCode.RATE_LIMITED, True
    if status == _CONFLICT:
        return BillingProviderErrorCode.REQUEST_IN_PROGRESS, True
    if status == _FAILED_DEPENDENCY:
        return BillingProviderErrorCode.PROVIDER_UNAVAILABLE, True
    if status in _SUCCESS or status >= _SERVER_ERROR:
        return BillingProviderErrorCode.PROVIDER_UNAVAILABLE, True
    if isinstance(error, (stripe.AuthenticationError, stripe.PermissionError)):
        return BillingProviderErrorCode.CREDENTIALS_REFUSED, False
    body = error.json_body if isinstance(error.json_body, Mapping) else {}
    detail = body.get("error")
    named = detail if isinstance(detail, Mapping) else {}
    if named.get("code") in _NEEDS_CUSTOMER or named.get("decline_code") in _NEEDS_CUSTOMER:
        return BillingProviderErrorCode.PAYMENT_NEEDS_CUSTOMER, False
    if isinstance(error, stripe.CardError):
        return BillingProviderErrorCode.PAYMENT_FAILED, False
    if named.get("code") == "resource_missing":
        return BillingProviderErrorCode.OBJECT_MISSING, False
    return BillingProviderErrorCode.REQUEST_REFUSED, False


def _unexpected(code: BillingProviderErrorCode) -> BillingProviderError:
    return BillingProviderError(
        f"the provider answer was refused: {code.value}", retryable=False, code=code
    )


def _unavailable() -> BillingProviderError:
    return BillingProviderError(
        "the retrieval was abandoned",
        retryable=True,
        code=BillingProviderErrorCode.PROVIDER_UNAVAILABLE,
    )


def _derived_key(purpose: str, key: str) -> str:
    return f"{purpose}-{sha256(key.encode()).hexdigest()}"


def _single_use_key(purpose: str) -> str:
    return f"{purpose}-{uuid4()}"


def _instant(timestamp: int) -> datetime:
    try:
        return datetime.fromtimestamp(timestamp, UTC)
    except (OverflowError, OSError):
        raise ValueError("a timestamp is out of range") from None


def _require_https(url: str) -> None:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError("a redirect uses https")


def _identifier(value: object) -> str | None:
    if value is None or isinstance(value, str):
        return value
    found = value.get("id") if isinstance(value, Mapping) else getattr(value, "id", None)
    return found if isinstance(found, str) else None


def _require_catalog_price(stored: stripe.Price, price: CatalogPrice, currency: str) -> None:
    recurring = stored.recurring
    if (
        recurring is None
        or (recurring.interval, recurring.interval_count) != (price.interval.value, 1)
        or currency.upper() != price.currency.value
    ):
        raise _unexpected(BillingProviderErrorCode.PRICE_CATALOG_MISMATCH)


def _invoice_subscription(invoice: stripe.Invoice) -> str | None:
    details = None if invoice.parent is None else invoice.parent.subscription_details
    return None if details is None else _identifier(details.subscription)


def _bills_the_subscription(line: stripe.InvoiceLineItem) -> bool:
    parent = line.parent
    if parent is None:
        return False
    if parent.type == "subscription_item_details":
        return True
    details = parent.invoice_item_details
    return details is not None and details.proration


def _subscription_end(
    subscription: stripe.Subscription,
) -> tuple[datetime | None, SubscriptionEnd | None]:
    if subscription.status in _LIVE_STATUSES:
        return None, None
    if subscription.status != "canceled":
        raise _unexpected(BillingProviderErrorCode.UNKNOWN_SUBSCRIPTION_STATUS)
    ended_at = subscription.ended_at or subscription.canceled_at
    if ended_at is None:
        raise _unexpected(BillingProviderErrorCode.MISSING_END_INSTANT)
    details = subscription.cancellation_details
    reason = None if details is None else details.reason
    if reason not in _END_REASONS:
        raise _unexpected(BillingProviderErrorCode.UNKNOWN_END_REASON)
    return _instant(ended_at), _END_REASONS[reason]


def _cancellation(
    subscription: stripe.Subscription,
    schedule: stripe.SubscriptionSchedule | None,
    item: stripe.SubscriptionItem,
) -> int | None:
    if subscription.cancel_at is not None:
        return subscription.cancel_at
    if subscription.cancel_at_period_end:
        return item.current_period_end
    if schedule is not None and schedule.end_behavior == "cancel":
        return schedule.phases[-1].end_date
    return None


def _current_phase(schedule: stripe.SubscriptionSchedule) -> stripe.SubscriptionSchedule.Phase:
    window = schedule.current_phase
    for phase in schedule.phases:
        if window is not None and phase.start_date == window.start_date:
            return phase
    raise ConflictError("the subscription schedule is not running")


def _next_phase(
    schedule: stripe.SubscriptionSchedule,
) -> stripe.SubscriptionSchedule.Phase | None:
    current = _current_phase(schedule)
    return next((phase for phase in schedule.phases if phase.start_date > current.start_date), None)


def _phase_price(phase: stripe.SubscriptionSchedule.Phase) -> str | None:
    items: Sequence[Any] = phase["items"]
    return _identifier(items[0].price) if len(items) == 1 else None


def _phases(
    schedule: stripe.SubscriptionSchedule, planned: _PlanChange
) -> list[SubscriptionScheduleUpdateParamsPhase]:
    phase = _current_phase(schedule)
    if _phase_price(phase) != planned.current.price_id:
        raise ConflictError("the running phase does not have the current price")
    current = _carried(phase, planned.current.price_id, planned.quantity)
    current["start_date"] = phase.start_date
    current["end_date"] = planned.effective_at
    if planned.subscription.status == "trialing" and phase.trial_end is not None:
        current["trial_end"] = phase.trial_end
    target = _carried(phase, planned.target.price_id, planned.quantity)
    target["proration_behavior"] = "none"
    target["duration"] = {"interval": planned.current.interval.value, "interval_count": 1}
    return [current, target]


def _carried(
    phase: stripe.SubscriptionSchedule.Phase, price_id: str, quantity: int
) -> SubscriptionScheduleUpdateParamsPhase:
    kept: SubscriptionScheduleUpdateParamsPhase = {
        "items": [_carried_item(phase, price_id, quantity)]
    }
    if phase.metadata:
        kept["metadata"] = phase.metadata.to_dict()
    if (method := _identifier(phase.default_payment_method)) is not None:
        kept["default_payment_method"] = method
    if phase.collection_method is not None:
        kept["collection_method"] = phase.collection_method
    if (tax := getattr(phase, "automatic_tax", None)) is not None:
        kept["automatic_tax"] = {"enabled": tax.enabled}
    if phase.default_tax_rates:
        kept["default_tax_rates"] = [rate.id for rate in phase.default_tax_rates]
    if phase.discounts:
        kept["discounts"] = [_discount(discount) for discount in phase.discounts]
    return kept


def _carried_item(
    phase: stripe.SubscriptionSchedule.Phase, price_id: str, quantity: int
) -> SubscriptionScheduleUpdateParamsPhaseItem:
    item: stripe.SubscriptionSchedule.Phase.Item = phase["items"][0]
    kept: SubscriptionScheduleUpdateParamsPhaseItem = {"price": price_id, "quantity": quantity}
    if item.metadata:
        kept["metadata"] = item.metadata.to_dict()
    if item.tax_rates:
        kept["tax_rates"] = [rate.id for rate in item.tax_rates]
    if item.discounts:
        kept["discounts"] = [_discount(discount) for discount in item.discounts]
    return kept


def _discount(
    discount: stripe.SubscriptionSchedule.Phase.Discount
    | stripe.SubscriptionSchedule.Phase.Item.Discount,
) -> SubscriptionScheduleUpdateParamsPhaseDiscount:
    if (applied := _identifier(discount.discount)) is not None:
        return {"discount": applied}
    if (code := _identifier(discount.promotion_code)) is not None:
        return {"promotion_code": code}
    return {"coupon": _identifier(discount.coupon) or ""}


def _signed_by(payload: bytes, signature: str, secret: str) -> bool:
    try:
        stripe.WebhookSignature.verify_header(
            payload, signature, secret, SIGNATURE_TOLERANCE_SECONDS
        )
    except (stripe.SignatureVerificationError, TypeError, ValueError):
        return False
    return True


def _parsed[T](parse: Callable[[], T]) -> T | None:
    try:
        return parse()
    except (RecursionError, ValueError):
        return None


def _identifiers(document: object) -> _EventIdentifiers:
    if not isinstance(document, dict):
        raise ValueError("an event carries an object")
    kind = document.get("object")
    customer = document if kind == "customer" else document.get("customer")
    return _EventIdentifiers(
        customer_id=_identifier(customer),
        subscription_id=_identifier(_event_subscription(kind, document)),
    )


def _event_subscription(kind: object, document: Mapping[str, Any]) -> object:
    if kind == "subscription":
        return document
    if kind != "invoice":
        return document.get("subscription")
    parent = document.get("parent")
    details = parent.get("subscription_details") if isinstance(parent, dict) else None
    return details.get("subscription") if isinstance(details, dict) else None
