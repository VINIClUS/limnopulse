import asyncio
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from urllib.parse import urlsplit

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
    BillingAccount,
    BillingCurrency,
    BillingInterval,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    InvoiceFacts,
    InvoiceState,
    ProviderEventStatus,
    ProviderEvidence,
    SubscriptionEnd,
    SubscriptionFacts,
    UsageCounter,
    change_usage,
    new_usage_counters,
    recount_usage,
)
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.plans import (
    EnterprisePlanVersion,
    PlanVersion,
    catalog_plan_version,
)
from limnopulse_core.domain.sms_budget import (
    SMS_RESERVATION_TRANSITIONS,
    SmsBudgetPeriod,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservation,
    SmsReservationState,
    align_sms_budget_period,
    new_sms_budget_period,
    reserve_sms,
    start_provider_call,
)
from limnopulse_core.domain.v2_common import QuotaDimension, require_utc
from limnopulse_core.repositories.billing import (
    CheckoutRequest,
    CheckoutState,
    OpenCheckout,
    PlanChangePreview,
    PlanChangeRequest,
    PlanState,
    ProviderEvent,
    ScheduledPlan,
    TenantPage,
)
from tests.support.billing_strategies import DAY_ZERO


def _audit_key(audit: BillingAuditEvent) -> tuple[str, datetime, str]:
    return audit.tenant_id, audit.occurred_at, audit.event_id


@dataclass
class InMemoryBillingStore:
    accounts: dict[str, BillingAccount] = field(default_factory=dict)
    snapshots: dict[str, EntitlementSnapshot] = field(default_factory=dict)
    counters: dict[tuple[str, QuotaDimension], UsageCounter] = field(default_factory=dict)
    receipts: dict[tuple[str, str], ExternalProviderEventReceipt] = field(default_factory=dict)
    customers: dict[tuple[str, str], str] = field(default_factory=dict)
    plans: dict[str, PlanVersion] = field(default_factory=dict)
    checkouts: dict[str, OpenCheckout] = field(default_factory=dict)
    sms_periods: dict[tuple[str, str], SmsBudgetPeriod] = field(default_factory=dict)
    sms_reservations: dict[tuple[str, str, str], SmsReservation] = field(default_factory=dict)
    audits: dict[tuple[str, datetime, str], BillingAuditEvent] = field(default_factory=dict)

    async def get_entitlement_snapshot(
        self, tenant_id: str, *, consistent: bool = False
    ) -> EntitlementSnapshot | None:
        return self.snapshots.get(tenant_id)

    async def get_billing_account(self, tenant_id: str) -> BillingAccount | None:
        return self.accounts.get(tenant_id)

    async def create_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        self._require_new_account(account)
        self._require_pair(account, snapshot)
        self._require_audit(account.tenant_id, audit)
        await asyncio.sleep(0)
        if account.tenant_id in self.accounts:
            raise ConflictError("the tenant already has a billing account")
        self._require_new_event(audit)
        self.accounts[account.tenant_id] = account
        self.snapshots[account.tenant_id] = snapshot
        self._record(audit)

    async def save_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount:
        self._require_pair(account, snapshot)
        self._require_audit(account.tenant_id, audit)
        await asyncio.sleep(0)
        self._require_same_customer(
            self._require_version(account.tenant_id, expected_version), account
        )
        self._require_new_snapshot_version(snapshot)
        self._require_new_event(audit)
        saved = account.model_copy(update={"version": expected_version + 1})
        self.accounts[account.tenant_id] = saved
        self.snapshots[account.tenant_id] = snapshot
        self._record(audit)
        return saved

    async def audit_events(self, tenant_id: str) -> tuple[BillingAuditEvent, ...]:
        return tuple(event for event in self.audits.values() if event.tenant_id == tenant_id)

    async def get_usage_counter(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> UsageCounter | None:
        return self.counters.get((tenant_id, dimension))

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> UsageCounter:
        self._require_audit(tenant_id, audit)
        await asyncio.sleep(0)
        key = (tenant_id, dimension)
        recounted = recount_usage(
            self.counters.get(key), tenant_id, dimension, read_version=read_version, counted=counted
        )
        self._require_new_event(audit)
        self.counters[key] = recounted
        self._record(audit)
        return self.counters[key]

    def seed_new_tenant(self, tenant_id: str) -> None:
        for counter in new_usage_counters(tenant_id):
            self.counters[(tenant_id, counter.dimension)] = counter

    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        await asyncio.sleep(0)
        key = (tenant_id, dimension)
        self.counters[key] = change_usage(self.counters.get(key), tenant_id, dimension, net)

    async def record_event_receipt(self, receipt: ExternalProviderEventReceipt) -> bool:
        await asyncio.sleep(0)
        key = (receipt.provider, receipt.event_id)
        if key in self.receipts:
            return False
        self.receipts[key] = receipt
        return True

    async def settle_event_receipt(self, receipt: ExternalProviderEventReceipt) -> None:
        await asyncio.sleep(0)
        key = (receipt.provider, receipt.event_id)
        stored = self.receipts.get(key)
        if stored is None:
            raise NotFoundError("the provider event has no receipt")
        if stored.status is ProviderEventStatus.PROCESSED and receipt != stored:
            raise ConflictError("a processed receipt is final")
        self.receipts[key] = receipt

    async def get_event_receipt(
        self, provider: str, event_id: str
    ) -> ExternalProviderEventReceipt | None:
        return self.receipts.get((provider, event_id))

    async def link_provider_customer(
        self,
        tenant_id: str,
        provider: str,
        provider_customer_id: str,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount:
        self._require_audit(tenant_id, audit)
        await asyncio.sleep(0)
        account = self._require_version(tenant_id, expected_version)
        key = (provider, provider_customer_id)
        if account.provider_customer_id is not None:
            raise ConflictError("the tenant already has a linked provider customer")
        linked = BillingAccount.model_validate(
            {
                **dict(account),
                "provider_customer_id": provider_customer_id,
                "version": expected_version + 1,
            }
        )
        if key in self.customers:
            raise ConflictError("the provider customer is already linked")
        self._require_new_event(audit)
        self.customers[key] = tenant_id
        self.accounts[tenant_id] = linked
        self._record(audit)
        return self.accounts[tenant_id]

    async def find_customer_tenant(self, provider: str, provider_customer_id: str) -> str | None:
        return self.customers.get((provider, provider_customer_id))

    async def list_billed_tenants(self, *, cursor: str | None, limit: int) -> TenantPage:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        remaining = [item for item in sorted(self.accounts) if cursor is None or item > cursor]
        page = tuple(remaining[:limit])
        return TenantPage(page, page[-1] if len(remaining) > limit else None)

    async def create_enterprise_plan_version(self, plan: EnterprisePlanVersion) -> None:
        await asyncio.sleep(0)
        if plan.plan_version_id in self.plans:
            raise ConflictError("a PlanVersion is written once")
        self.plans[plan.plan_version_id] = plan

    async def get_plan_version(self, plan_version_id: str) -> PlanVersion | None:
        return catalog_plan_version(plan_version_id) or self.plans.get(plan_version_id)

    async def get_open_checkout(self, tenant_id: str) -> OpenCheckout | None:
        return self.checkouts.get(tenant_id)

    async def replace_open_checkout(
        self, checkout: OpenCheckout, *, expected_session_id: str | None
    ) -> None:
        await asyncio.sleep(0)
        current = self.checkouts.get(checkout.tenant_id)
        if (None if current is None else current.session_id) != expected_session_id:
            raise ConflictError("another checkout session is open")
        self.checkouts[checkout.tenant_id] = checkout

    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        await asyncio.sleep(0)
        existing = await self.get_sms_ledger(tenant_id, period, reservation_id)
        if existing is not None:
            return existing
        self._require_snapshot(tenant_id, entitlements)
        stored = await self.get_sms_budget_period(tenant_id, period)
        current = (
            new_sms_budget_period(period, entitlements)
            if stored is None
            else self._aligned(stored, entitlements)
        )
        result = reserve_sms(current, reservation_id, request, entitlements, at)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        elif stored is not None:
            self.sms_periods[(tenant_id, period)] = current
        return result

    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        await asyncio.sleep(0)
        await self._require_ledger(expected)
        self._require_snapshot(expected.reservation.tenant_id, entitlements)
        result = start_provider_call(expected, entitlements, at)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        return result

    async def get_sms_budget_period(self, tenant_id: str, period: str) -> SmsBudgetPeriod | None:
        return self.sms_periods.get((tenant_id, period))

    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None:
        budget = self.sms_periods.get((tenant_id, period))
        reservation = self.sms_reservations.get((tenant_id, period, reservation_id))
        if budget is None or reservation is None:
            return None
        return SmsLedger(budget, reservation)

    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        await asyncio.sleep(0)
        await self._require_ledger(expected)
        current, target = expected.reservation.state, ledger.reservation.state
        listed = SMS_RESERVATION_TRANSITIONS.get(current, frozenset())
        saved = listed - {SmsReservationState.PROVIDER_CALL_STARTED}
        advanced = ledger.period.version == expected.period.version + 1
        allowed = ledger == expected if target is current else target in saved and advanced
        if not allowed or _identity(ledger) != _identity(expected):
            raise ConflictError("a general save does not make this change")
        self._store_sms(ledger)

    async def _require_ledger(self, expected: SmsLedger) -> None:
        reservation = expected.reservation
        stored = await self.get_sms_ledger(
            reservation.tenant_id, reservation.period, reservation.reservation_id
        )
        if stored != expected:
            raise ConflictError("the SMS budget changed")

    def _aligned(
        self, stored: SmsBudgetPeriod, entitlements: TenantEntitlements
    ) -> SmsBudgetPeriod:
        return align_sms_budget_period(stored, entitlements)

    def _require_snapshot(self, tenant_id: str, entitlements: TenantEntitlements) -> None:
        stored = self.snapshots.get(tenant_id)
        used = entitlements.snapshot
        if stored != used:
            raise ConflictError("the entitlement snapshot changed")

    def _store_sms(self, ledger: SmsLedger) -> None:
        owner = (ledger.period.tenant_id, ledger.period.period)
        self.sms_periods[owner] = ledger.period
        self.sms_reservations[(*owner, ledger.reservation.reservation_id)] = ledger.reservation

    def _require_new_account(self, account: BillingAccount) -> None:
        if account.provider_customer_id is not None:
            raise ValueError("a new account has no provider customer")

    def _require_pair(self, account: BillingAccount, snapshot: EntitlementSnapshot) -> None:
        described = (snapshot.tenant_id, snapshot.plan_version_id, snapshot.facts)
        if (account.tenant_id, account.plan_version_id, account.facts) != described:
            raise ValueError("the entitlement snapshot does not describe the billing account")

    def _require_same_customer(self, stored: BillingAccount, account: BillingAccount) -> None:
        if stored.provider_customer_id != account.provider_customer_id:
            raise ValueError("a save does not change the provider customer")

    def _require_new_snapshot_version(self, snapshot: EntitlementSnapshot) -> None:
        stored = self.snapshots.get(snapshot.tenant_id, snapshot)
        same = (stored.plan_version_id, stored.facts) == (snapshot.plan_version_id, snapshot.facts)
        newer = snapshot.snapshot_version > stored.snapshot_version
        if not newer and not (same and snapshot.snapshot_version == stored.snapshot_version):
            raise ConflictError("the entitlement snapshot changed")

    def _require_audit(self, tenant_id: str, audit: BillingAuditEvent | None) -> None:
        if audit is not None and audit.tenant_id != tenant_id:
            raise ValueError("the audit event belongs to another tenant")

    def _require_new_event(self, audit: BillingAuditEvent | None) -> None:
        if audit is not None and _audit_key(audit) in self.audits:
            raise ConflictError("the audit event is already recorded")

    def _record(self, audit: BillingAuditEvent | None) -> None:
        if audit is not None:
            self.audits[_audit_key(audit)] = audit

    def _require_version(self, tenant_id: str, expected_version: int) -> BillingAccount:
        account = self.accounts.get(tenant_id)
        if account is None or account.version != expected_version:
            raise ConflictError("the billing account changed")
        return account


def _identity(ledger: SmsLedger) -> tuple[str, str, str, str, str]:
    return (
        ledger.period.tenant_id,
        ledger.period.period,
        ledger.reservation.tenant_id,
        ledger.reservation.period,
        ledger.reservation.reservation_id,
    )


def _require_https(url: str) -> None:
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError("a redirect uses https")


PLAN_AMOUNTS = {"starter@1": 1_000, "farm@1": 3_000, "pro@1": 9_000}
OWED_INVOICE_STATES = frozenset({InvoiceState.OPEN, InvoiceState.UNCOLLECTIBLE})


def _require_sold(plan_version_id: str) -> None:
    if plan_version_id not in PLAN_AMOUNTS:
        raise NotFoundError("the target PlanVersion does not exist")


PERIODS = {BillingInterval.MONTH: timedelta(days=30), BillingInterval.YEAR: timedelta(days=365)}


def _period_end(facts: SubscriptionFacts) -> datetime:
    return max(invoice.period_end for invoice in facts.invoices)


def never_started(facts: SubscriptionFacts) -> bool:
    return facts.end_reason is SubscriptionEnd.NON_PAYMENT and any(
        invoice.is_first and invoice.state is InvoiceState.VOID for invoice in facts.invoices
    )


RETRYABLE_PROVIDER_ERRORS = frozenset(
    {
        BillingProviderErrorCode.CONNECTION_FAILED,
        BillingProviderErrorCode.PROVIDER_UNAVAILABLE,
        BillingProviderErrorCode.RATE_LIMITED,
        BillingProviderErrorCode.REQUEST_IN_PROGRESS,
    }
)


def provider_error(code: BillingProviderErrorCode) -> BillingProviderError:
    return BillingProviderError(
        f"the fake provider failed: {code.value}",
        retryable=code in RETRYABLE_PROVIDER_ERRORS,
        code=code,
    )


@dataclass
class FakeBillingProvider:
    now: datetime = DAY_ZERO
    period_starts: dict[str, datetime] = field(default_factory=dict)
    ending: set[str] = field(default_factory=set)
    customers: dict[str, str] = field(default_factory=dict)
    customer_tenants: dict[str, str] = field(default_factory=dict)
    scheduled: dict[str, PlanChangeRequest] = field(default_factory=dict)
    subscriptions: dict[str, list[SubscriptionFacts]] = field(default_factory=dict)
    checkouts: dict[str, OpenCheckout] = field(default_factory=dict)
    checkout_requests: dict[tuple[str, str], CheckoutRequest] = field(default_factory=dict)
    completed_checkouts: set[str] = field(default_factory=set)
    events: dict[tuple[bytes, str], ProviderEvent] = field(default_factory=dict)
    plan_changes: dict[str, PlanChangeRequest] = field(default_factory=dict)
    next_failure: BillingProviderErrorCode | None = None
    next_rejection: ProviderEventRejected | None = None

    def fail_next_call(self, code: BillingProviderErrorCode) -> None:
        self.next_failure = code

    def reject_next_event(
        self, reason: ProviderEventRejection, *, event_id: str | None = None
    ) -> None:
        self.next_rejection = ProviderEventRejected(reason, event_id=event_id)

    async def create_customer(self, tenant_id: str, *, idempotency_key: str) -> str:
        self._raise_planned_failure()
        if self.customer_tenants.setdefault(idempotency_key, tenant_id) != tenant_id:
            raise ConflictError("the idempotency key belongs to another request")
        return self.customers.setdefault(idempotency_key, f"cus_{len(self.customers) + 1}")

    async def open_checkout(self, request: CheckoutRequest) -> OpenCheckout:
        self._raise_planned_failure()
        _require_https(request.success_url)
        _require_https(request.cancel_url)
        self._require_customer(request.provider_customer_id)
        _require_sold(request.plan_version_id)
        key = (request.tenant_id, request.idempotency_key)
        if self.checkout_requests.setdefault(key, request) != request:
            raise ConflictError("the idempotency key belongs to another request")
        session_id = f"cs_{list(self.checkout_requests).index(key) + 1}"
        checkout = self.checkouts.setdefault(
            session_id,
            OpenCheckout(
                session_id=session_id,
                tenant_id=request.tenant_id,
                plan_version_id=request.plan_version_id,
                interval=request.interval,
                currency=request.currency,
                url=f"https://checkout.example/{session_id}",
                expires_at=self.now + timedelta(hours=24),
            ),
        )
        if self._checkout_state(checkout) is not CheckoutState.OPEN:
            raise ConflictError("the checkout session is no longer open")
        return checkout

    async def read_checkout(self, session_id: str) -> CheckoutState:
        self._raise_planned_failure()
        checkout = self.checkouts.get(session_id)
        if checkout is None:
            raise provider_error(BillingProviderErrorCode.OBJECT_MISSING)
        return self._checkout_state(checkout)

    async def expire_checkout(self, session_id: str) -> None:
        self._raise_planned_failure(names_missing_objects=True)
        checkout = self.checkouts.get(session_id)
        if checkout is None:
            raise NotFoundError("the checkout session does not exist")
        if session_id in self.completed_checkouts:
            raise ConflictError("the checkout session is complete")
        self.checkouts[session_id] = replace(
            checkout, expires_at=min(self.now, checkout.expires_at)
        )

    async def open_portal(self, provider_customer_id: str, *, return_url: str) -> str:
        self._raise_planned_failure()
        self._require_customer(provider_customer_id)
        _require_https(return_url)
        return f"https://portal.example/{provider_customer_id}"

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        self._raise_planned_failure(names_missing_objects=True)
        self._require_customer(provider_customer_id)
        return ProviderEvidence(
            provider_customer_id=provider_customer_id,
            retrieved_at=self.now,
            subscriptions=tuple(
                item
                for item in self.subscriptions.get(provider_customer_id, [])
                if not never_started(item)
            ),
        )

    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> PlanState:
        self._raise_planned_failure(names_missing_objects=True)
        self._require_customer(provider_customer_id)
        current = self._held(provider_customer_id, provider_subscription_id)
        if not current.live:
            raise NotFoundError("the subscription has ended")
        end = _period_end(current)
        change = self.scheduled.get(provider_subscription_id)
        return PlanState(
            plan_version_id=current.plan_version_id,
            interval=current.interval,
            currency=current.currency,
            period_end=end,
            ends_at=end if provider_subscription_id in self.ending else None,
            scheduled=None
            if change is None
            else ScheduledPlan(change.target_plan_version_id, change.effective_at),
        )

    def cancel_at_period_end(self, provider_subscription_id: str) -> None:
        self.ending.add(provider_subscription_id)

    def start_next_period(self, provider_customer_id: str, provider_subscription_id: str) -> None:
        current = self._held(provider_customer_id, provider_subscription_id)
        start = _period_end(current)
        self.now = max(self.now, start)
        listed = self.subscriptions[provider_customer_id]
        if provider_subscription_id in self.ending:
            ended = {"ended_at": start, "end_reason": SubscriptionEnd.CUSTOMER}
            listed[listed.index(current)] = current.model_copy(update=ended)
            return
        change = self.scheduled.pop(provider_subscription_id, None)
        renewal = InvoiceFacts(
            invoice_id=f"in_{provider_subscription_id}_{len(current.invoices)}",
            state=InvoiceState.PAID,
            is_first=False,
            attempt_failed=False,
            settling=False,
            period_end=start + PERIODS[current.interval],
            due_at=None,
            settled_at=start,
        )
        plan = current.plan_version_id if change is None else change.target_plan_version_id
        renewed = {"plan_version_id": plan, "invoices": (*current.invoices, renewal)}
        listed[listed.index(current)] = current.model_copy(update=renewed)
        self.period_starts[provider_subscription_id] = start

    async def preview_plan_change(self, request: PlanChangeRequest) -> PlanChangePreview:
        self._raise_planned_failure()
        self._plan_change(request)
        amount = PLAN_AMOUNTS[request.target_plan_version_id]
        return PlanChangePreview(BillingCurrency.BRL, amount, request.effective_at)

    async def schedule_plan_change(
        self, request: PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        self._raise_planned_failure()
        current, immediate = self._plan_change(request)
        request = self._in_whole_seconds(request)
        name, target = current.subscription_id, request.target_plan_version_id
        if target == current.plan_version_id and name not in self.scheduled:
            return
        held = self.plan_changes.get(idempotency_key)
        if held is not None:
            self._require_in_effect(held, request, current)
            return
        if immediate:
            self._require_nothing_scheduled(name)
            listed = self.subscriptions[request.provider_customer_id]
            listed[listed.index(current)] = current.model_copy(update={"plan_version_id": target})
        elif target == current.plan_version_id:
            self.scheduled.pop(name, None)
        else:
            self.scheduled[name] = request
        self.plan_changes[idempotency_key] = request

    def _in_whole_seconds(self, request: PlanChangeRequest) -> PlanChangeRequest:
        return replace(request, effective_at=request.effective_at.replace(microsecond=0))

    def _plan_change(self, request: PlanChangeRequest) -> tuple[SubscriptionFacts, bool]:
        require_utc(request.effective_at, "effective_at")
        self._require_customer(request.provider_customer_id)
        current = self._subscription(request)
        self._require_service(current)
        target = request.target_plan_version_id
        _require_sold(target)
        immediate = self._is_immediate(request, current)
        self._require_a_boundary_ahead(request, current)
        if immediate and target != current.plan_version_id:
            self._require_no_downgrade(current, target)
            self._require_nothing_owed(current)
        return current, immediate

    def _subscription(self, request: PlanChangeRequest) -> SubscriptionFacts:
        return self._held(request.provider_customer_id, request.provider_subscription_id)

    def _held(self, provider_customer_id: str, provider_subscription_id: str) -> SubscriptionFacts:
        for item in self.subscriptions.get(provider_customer_id, []):
            if item.subscription_id == provider_subscription_id:
                return item
        raise NotFoundError("the provider customer has no such subscription")

    def _require_service(self, current: SubscriptionFacts) -> None:
        if not current.live or current.first_paid_at is None:
            raise ConflictError("the subscription is not in service")
        if current.subscription_id in self.ending:
            raise ConflictError("the subscription is set to end")

    def _is_immediate(self, request: PlanChangeRequest, current: SubscriptionFacts) -> bool:
        end = _period_end(current)
        effective_at = self._in_whole_seconds(request).effective_at
        if effective_at == end:
            return False
        start = self.period_starts.get(current.subscription_id, current.created_at)
        started = start <= effective_at < end
        if not (started and request.effective_at <= self.now + timedelta(minutes=1)):
            raise ConflictError("the billing period does not match the plan change")
        return True

    def _require_a_boundary_ahead(
        self, request: PlanChangeRequest, current: SubscriptionFacts
    ) -> None:
        name = current.subscription_id
        start = self.period_starts.get(name, current.created_at).replace(microsecond=0)
        if self._in_whole_seconds(request).effective_at != start:
            return
        if request.target_plan_version_id != current.plan_version_id or name in self.scheduled:
            raise ConflictError("the boundary of the plan change has passed")

    def _require_no_downgrade(self, current: SubscriptionFacts, target: str) -> None:
        if PLAN_AMOUNTS[target] < PLAN_AMOUNTS[current.plan_version_id]:
            raise ConflictError("a cheaper plan starts at the end of the period")

    def _require_nothing_owed(self, current: SubscriptionFacts) -> None:
        if any(invoice.state in OWED_INVOICE_STATES for invoice in current.invoices):
            raise ConflictError("a dearer plan waits until the subscription owes nothing")

    def _require_nothing_scheduled(self, subscription_id: str) -> None:
        if subscription_id in self.scheduled:
            raise ConflictError("another plan change is scheduled")

    def _require_in_effect(
        self, held: PlanChangeRequest, request: PlanChangeRequest, current: SubscriptionFacts
    ) -> None:
        if held != request:
            raise ConflictError("the idempotency key belongs to another request")
        scheduled = self.scheduled.get(current.subscription_id)
        kept = scheduled is None and current.plan_version_id == request.target_plan_version_id
        if scheduled != request and not kept:
            raise ConflictError("the plan change is no longer in effect")

    def verify_event(self, payload: bytes, signature: str) -> ProviderEvent:
        rejection, self.next_rejection = self.next_rejection, None
        if rejection is not None:
            raise rejection
        event = self.events.get((payload, signature))
        if event is None:
            raise AuthError("the event signature is not valid")
        return event

    def _raise_planned_failure(self, *, names_missing_objects: bool = False) -> None:
        code, self.next_failure = self.next_failure, None
        if names_missing_objects and code is BillingProviderErrorCode.OBJECT_MISSING:
            raise NotFoundError("the fake provider found no such object")
        if code is not None:
            raise provider_error(code)

    def _checkout_state(self, checkout: OpenCheckout) -> CheckoutState:
        if checkout.session_id in self.completed_checkouts:
            return CheckoutState.COMPLETE
        expired = checkout.expires_at <= self.now
        return CheckoutState.EXPIRED if expired else CheckoutState.OPEN

    def _require_customer(self, provider_customer_id: str) -> None:
        if provider_customer_id not in self.customers.values():
            raise NotFoundError("the provider customer does not exist")
