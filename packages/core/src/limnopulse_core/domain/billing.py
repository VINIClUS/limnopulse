from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.plans import PlanKey, PlanVersionId
from limnopulse_core.domain.v2_common import ProviderKey, QuotaDimension, SafeId, require_utc

FIRST_INSTANT = datetime(1970, 1, 1, tzinfo=UTC)
LAST_INSTANT = datetime(9000, 1, 1, tzinfo=UTC)
PROVIDER_ID_PATTERN = r"^[A-Za-z0-9_-]{1,255}$"
EVENT_TYPE_PATTERN = r"^[a-z0-9_]+(?:\.[a-z0-9_]+)*$"
ERROR_CODE_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"
TRIAL_PLAN_VERSION_ID = f"{PlanKey.TRIAL.value}@1"
GRANDFATHERED_PLAN_VERSION_ID = f"{PlanKey.GRANDFATHERED.value}@1"
COUNTED_DIMENSIONS = (
    QuotaDimension.SITES,
    QuotaDimension.DEVICES,
    QuotaDimension.COMPONENTS,
    QuotaDimension.CONNECTOR_ACCOUNTS,
    QuotaDimension.ACTIVE_ALERT_RULES,
)


def _require_instant(value: datetime) -> datetime:
    require_utc(value, "instant")
    if not FIRST_INSTANT <= value <= LAST_INSTANT:
        raise ValueError("instant is outside the supported range")
    return value


Instant = Annotated[datetime, AfterValidator(_require_instant)]
ProviderObjectId = Annotated[str, Field(pattern=PROVIDER_ID_PATTERN)]


class EnforcementMode(StrEnum):
    AUDIT = "audit"
    ENFORCE = "enforce"


class BillingStatus(StrEnum):
    TRIAL = "trial"
    ACTIVE = "active"
    GRACE = "grace"
    RESTRICTED = "restricted"
    SUSPENDED = "suspended"
    CANCELED = "canceled"


class BillingBasis(StrEnum):
    TRIAL = "trial"
    INTERNAL = "internal"
    SUBSCRIPTION = "subscription"


class SubscriptionEnd(StrEnum):
    CUSTOMER = "customer"
    NON_PAYMENT = "non_payment"
    OTHER = "other"


class StopKind(StrEnum):
    SUSPENDED = "suspended"
    CANCELED = "canceled"


class BillingInterval(StrEnum):
    MONTH = "month"
    YEAR = "year"


class BillingCurrency(StrEnum):
    BRL = "BRL"
    USD = "USD"


class InvoiceState(StrEnum):
    OPEN = "open"
    PAID = "paid"
    VOID = "void"
    UNCOLLECTIBLE = "uncollectible"


SETTLED_INVOICE_STATES = frozenset({InvoiceState.PAID, InvoiceState.VOID})


@dataclass(frozen=True)
class BillingPeriods:
    trial: timedelta
    grace: timedelta
    restricted: timedelta
    notice: timedelta
    settling: timedelta
    history: timedelta


LAUNCH_PERIODS = BillingPeriods(
    trial=timedelta(days=14),
    grace=timedelta(days=7),
    restricted=timedelta(days=14),
    notice=timedelta(days=3),
    settling=timedelta(days=7),
    history=timedelta(days=30),
)


class _ClosedRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class BillingFacts(_ClosedRecord):
    basis: BillingBasis
    trial_started_at: Instant | None = None
    plan_assigned_at: Instant | None = None
    subscribed_at: Instant | None = None
    last_payment_at: Instant | None = None
    paid_through: Instant | None = None
    ended_at: Instant | None = None
    end_reason: SubscriptionEnd | None = None
    unpaid_at: Instant | None = None
    settled_at: Instant | None = None
    notice_at: Instant | None = None
    stopped_at: Instant | None = None
    stop_kind: StopKind | None = None

    @model_validator(mode="after")
    def validate_facts(self) -> Self:
        if (self.stopped_at is None) != (self.stop_kind is None):
            raise ValueError("stopped_at and stop_kind are set together")
        if (self.ended_at is None) != (self.end_reason is None):
            raise ValueError("ended_at and end_reason are set together")
        if self.basis is BillingBasis.TRIAL and self.trial_started_at is None:
            raise ValueError("a trial has a start")
        if self.basis is BillingBasis.INTERNAL and (
            self.plan_assigned_at is None or self.stopped_at is not None
        ):
            raise ValueError("an internal plan has an assignment instant and no stop")
        paid = (self.subscribed_at, self.last_payment_at, self.paid_through)
        if self.basis is BillingBasis.SUBSCRIPTION:
            if None in paid:
                raise ValueError("a subscription has a confirmed payment and a paid period")
        elif any(
            value is not None for value in (*paid, self.ended_at, self.unpaid_at, self.settled_at)
        ):
            raise ValueError("only a subscription has payment facts")
        return self


class BillingAccount(_ClosedRecord):
    tenant_id: SafeId
    plan_version_id: PlanVersionId
    provider_customer_id: ProviderObjectId | None = None
    provider_subscription_id: ProviderObjectId | None = None
    provider_price_id: ProviderObjectId | None = None
    billing_interval: BillingInterval | None = None
    billing_currency: BillingCurrency | None = None
    facts: BillingFacts
    reconciled_at: Instant | None = None
    created_at: Instant
    updated_at: Instant
    version: int = Field(ge=1)
    schema_version: Literal[1] = 1

    @model_validator(mode="after")
    def validate_subscription(self) -> Self:
        subscription = (
            self.provider_subscription_id,
            self.provider_price_id,
            self.billing_interval,
            self.billing_currency,
        )
        subscribed = self.facts.basis is BillingBasis.SUBSCRIPTION
        if any((value is not None) != subscribed for value in subscription):
            raise ValueError("subscription fields are set with the subscription basis only")
        if subscribed and self.provider_customer_id is None:
            raise ValueError("a subscription belongs to a provider customer")
        return self


class EntitlementSnapshot(_ClosedRecord):
    tenant_id: SafeId
    snapshot_version: int = Field(ge=1)
    plan_version_id: PlanVersionId
    facts: BillingFacts
    updated_at: Instant
    schema_version: Literal[1] = 1


class UsageCounter(_ClosedRecord):
    tenant_id: SafeId
    dimension: QuotaDimension
    used: int
    initialized: bool
    version: int = Field(ge=1)

    @model_validator(mode="after")
    def validate_dimension(self) -> Self:
        if self.dimension not in COUNTED_DIMENSIONS:
            raise ValueError("the dimension has no tenant counter")
        return self


class ProviderEventStatus(StrEnum):
    RECEIVED = "received"
    PROCESSED = "processed"
    FAILED = "failed"


class ExternalProviderEventReceipt(_ClosedRecord):
    provider: ProviderKey
    event_id: ProviderObjectId
    event_type: str = Field(pattern=EVENT_TYPE_PATTERN, max_length=128)
    tenant_id: SafeId | None = None
    provider_customer_id: ProviderObjectId | None = None
    provider_subscription_id: ProviderObjectId | None = None
    status: ProviderEventStatus
    reconciliation_version: int | None = Field(default=None, ge=1)
    received_at: Instant
    expires_at: Instant
    error_code: str | None = Field(default=None, pattern=ERROR_CODE_PATTERN)


class InvoiceFacts(_ClosedRecord):
    invoice_id: ProviderObjectId
    state: InvoiceState
    is_first: bool
    attempt_failed: bool
    settling: bool
    period_end: Instant
    due_at: Instant | None
    settled_at: Instant | None

    @model_validator(mode="after")
    def validate_state(self) -> Self:
        if (self.settled_at is not None) != (self.state in SETTLED_INVOICE_STATES):
            raise ValueError("a paid or void invoice, and no other, has a settlement instant")
        if self.settling and self.state is not InvoiceState.OPEN:
            raise ValueError("only an open invoice has a payment in process")
        return self

    def unpaid(self, at: datetime, *, owing: bool) -> bool:
        if self.state is InvoiceState.UNCOLLECTIBLE:
            return True
        if self.state is not InvoiceState.OPEN:
            return False
        overdue = self.due_at is not None and self.due_at <= at
        return self.attempt_failed or (overdue and (owing or not self.settling))


class SubscriptionFacts(_ClosedRecord):
    subscription_id: ProviderObjectId
    price_id: ProviderObjectId
    plan_version_id: PlanVersionId
    interval: BillingInterval
    currency: BillingCurrency
    created_at: Instant
    ended_at: Instant | None
    end_reason: SubscriptionEnd | None
    invoices: tuple[InvoiceFacts, ...]

    @model_validator(mode="after")
    def validate_subscription(self) -> Self:
        if (self.ended_at is None) != (self.end_reason is None):
            raise ValueError("ended_at and end_reason are set together")
        if sum(invoice.is_first for invoice in self.invoices) > 1:
            raise ValueError("a subscription has one first invoice")
        if len({invoice.invoice_id for invoice in self.invoices}) != len(self.invoices):
            raise ValueError("an invoice is listed once")
        return self

    @property
    def live(self) -> bool:
        return self.ended_at is None

    @property
    def first_paid_at(self) -> datetime | None:
        return next(
            (
                invoice.settled_at
                for invoice in self.invoices
                if invoice.is_first and invoice.state is InvoiceState.PAID
            ),
            None,
        )

    def unpaid(self, at: datetime, *, owing: bool = False) -> bool:
        return any(invoice.unpaid(at, owing=owing) for invoice in self.invoices)


class ProviderEvidence(_ClosedRecord):
    provider_customer_id: ProviderObjectId
    retrieved_at: Instant
    subscriptions: tuple[SubscriptionFacts, ...]

    @model_validator(mode="after")
    def validate_subscriptions(self) -> Self:
        names = {subscription.subscription_id for subscription in self.subscriptions}
        if len(names) != len(self.subscriptions):
            raise ValueError("a subscription is listed once")
        return self

    @property
    def settling(self) -> bool:
        return any(
            invoice.settling
            for subscription in self.subscriptions
            for invoice in subscription.invoices
        )

    @property
    def live_paid_subscriptions(self) -> int:
        return sum(
            subscription.live and subscription.first_paid_at is not None
            for subscription in self.subscriptions
        )


@dataclass(frozen=True)
class StopSchedule:
    due_at: datetime
    kind: StopKind
    needs_notice: bool


@dataclass(frozen=True)
class _PaidSubscription:
    subscription: SubscriptionFacts
    first_paid_at: datetime
    last_payment_at: datetime
    paid_through: datetime

    def unpaid(self, at: datetime, unpaid_at: datetime | None) -> bool:
        owing = unpaid_at is not None and self.last_payment_at <= unpaid_at
        return self.subscription.unpaid(at, owing=owing)


def _paid_subscription(subscription: SubscriptionFacts) -> _PaidSubscription | None:
    first_paid_at = subscription.first_paid_at
    if first_paid_at is None:
        return None
    paid = [invoice for invoice in subscription.invoices if invoice.state is InvoiceState.PAID]
    return _PaidSubscription(
        subscription=subscription,
        first_paid_at=first_paid_at,
        last_payment_at=max(invoice.settled_at for invoice in paid if invoice.settled_at),
        paid_through=max(invoice.period_end for invoice in paid),
    )


def _restricted_from(facts: BillingFacts, periods: BillingPeriods) -> datetime | None:
    if facts.unpaid_at is not None:
        return facts.unpaid_at + periods.grace
    if facts.basis is BillingBasis.TRIAL and facts.trial_started_at is not None:
        return facts.trial_started_at + periods.trial
    if facts.ended_at is None or facts.paid_through is None:
        return None
    if facts.settled_at is not None:
        return max(facts.paid_through, facts.settled_at)
    if facts.end_reason is SubscriptionEnd.CUSTOMER:
        return None
    return facts.paid_through


def effective_status(
    facts: BillingFacts, at: datetime, periods: BillingPeriods = LAUNCH_PERIODS
) -> BillingStatus:
    if facts.stop_kind is not None:
        return BillingStatus(facts.stop_kind.value)
    restricted_from = _restricted_from(facts, periods)
    if restricted_from is not None and at >= restricted_from:
        return BillingStatus.RESTRICTED
    if facts.unpaid_at is not None:
        return BillingStatus.GRACE
    if facts.basis is BillingBasis.TRIAL:
        return BillingStatus.TRIAL
    return BillingStatus.ACTIVE


def stop_schedule(
    facts: BillingFacts, periods: BillingPeriods = LAUNCH_PERIODS
) -> StopSchedule | None:
    if facts.stopped_at is not None:
        return None
    restricted_from = _restricted_from(facts, periods)
    if restricted_from is not None:
        return StopSchedule(restricted_from + periods.restricted, StopKind.SUSPENDED, True)
    if facts.ended_at is None or facts.paid_through is None:
        return None
    return StopSchedule(max(facts.paid_through, facts.ended_at), StopKind.CANCELED, False)


def stop_is_allowed(
    facts: BillingFacts,
    observed_at: datetime,
    at: datetime,
    *,
    settling: bool,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> bool:
    schedule = stop_schedule(facts, periods)
    if schedule is None or observed_at < schedule.due_at:
        return False
    if settling and observed_at < schedule.due_at + periods.settling:
        return False
    return not schedule.needs_notice or (
        facts.notice_at is not None and at >= facts.notice_at + periods.notice
    )


def notice_is_due(
    facts: BillingFacts, at: datetime, periods: BillingPeriods = LAUNCH_PERIODS
) -> bool:
    schedule = stop_schedule(facts, periods)
    return (
        schedule is not None
        and schedule.needs_notice
        and facts.notice_at is None
        and at >= schedule.due_at - periods.notice
    )


def record_notice(
    account: BillingAccount, at: datetime, periods: BillingPeriods = LAUNCH_PERIODS
) -> BillingAccount:
    if not notice_is_due(account.facts, at, periods):
        raise ConflictError("no notice of a stop is due")
    return _replace_account(
        account, facts=_replace_facts(account.facts, notice_at=at), updated_at=at
    )


def open_account(tenant_id: str, mode: EnforcementMode, at: datetime) -> BillingAccount:
    if mode is EnforcementMode.ENFORCE:
        plan_version_id = TRIAL_PLAN_VERSION_ID
        facts = BillingFacts(basis=BillingBasis.TRIAL, trial_started_at=at)
    else:
        plan_version_id = GRANDFATHERED_PLAN_VERSION_ID
        facts = BillingFacts(basis=BillingBasis.INTERNAL, plan_assigned_at=at)
    return BillingAccount(
        tenant_id=tenant_id,
        plan_version_id=plan_version_id,
        facts=facts,
        created_at=at,
        updated_at=at,
        version=1,
    )


def assign_plan(account: BillingAccount, plan_version_id: str, at: datetime) -> BillingAccount:
    return _replace_account(
        account,
        plan_version_id=plan_version_id,
        provider_subscription_id=None,
        provider_price_id=None,
        billing_interval=None,
        billing_currency=None,
        facts=BillingFacts(basis=BillingBasis.INTERNAL, plan_assigned_at=at),
        updated_at=at,
    )


def reconcile(
    account: BillingAccount,
    evidence: ProviderEvidence | None,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> BillingAccount:
    if evidence is None:
        if account.provider_customer_id is not None:
            return account
        return _record_stop(account, at, settling=False, at=at, periods=periods)
    if evidence.provider_customer_id != account.provider_customer_id:
        raise ConflictError("the evidence belongs to another provider customer")
    if not _is_usable(account, evidence):
        return account
    recorded_at = max(at, evidence.retrieved_at)
    folded = _fold(account, evidence, recorded_at, periods)
    return _record_stop(
        _replace_account(folded, reconciled_at=evidence.retrieved_at, updated_at=recorded_at),
        evidence.retrieved_at,
        settling=evidence.settling,
        at=recorded_at,
        periods=periods,
    )


def project_snapshot(
    account: BillingAccount, previous: EntitlementSnapshot | None, at: datetime
) -> EntitlementSnapshot:
    if (
        previous is not None
        and previous.plan_version_id == account.plan_version_id
        and previous.facts == account.facts
    ):
        return previous
    return EntitlementSnapshot(
        tenant_id=account.tenant_id,
        snapshot_version=1 if previous is None else previous.snapshot_version + 1,
        plan_version_id=account.plan_version_id,
        facts=account.facts,
        updated_at=at,
    )


def new_usage_counters(tenant_id: str) -> tuple[UsageCounter, ...]:
    return tuple(
        UsageCounter(tenant_id=tenant_id, dimension=dimension, used=0, initialized=True, version=1)
        for dimension in COUNTED_DIMENSIONS
    )


def change_usage(
    counter: UsageCounter | None, tenant_id: str, dimension: QuotaDimension, net: int
) -> UsageCounter:
    if counter is None:
        return UsageCounter(
            tenant_id=tenant_id, dimension=dimension, used=net, initialized=False, version=1
        )
    return UsageCounter(
        tenant_id=counter.tenant_id,
        dimension=counter.dimension,
        used=counter.used + net,
        initialized=counter.initialized,
        version=counter.version + 1,
    )


def recount_usage(
    counter: UsageCounter | None,
    tenant_id: str,
    dimension: QuotaDimension,
    *,
    read_version: int | None,
    counted: int,
) -> UsageCounter:
    if (None if counter is None else counter.version) != read_version:
        raise ConflictError("the counter changed during the recount")
    return UsageCounter(
        tenant_id=tenant_id,
        dimension=dimension,
        used=counted,
        initialized=True,
        version=1 if read_version is None else read_version + 1,
    )


def _replace_facts(facts: BillingFacts, **changes: object) -> BillingFacts:
    return BillingFacts.model_validate({**dict(facts), **changes})


def _replace_account(account: BillingAccount, **changes: object) -> BillingAccount:
    return BillingAccount.model_validate({**dict(account), **changes})


def _is_usable(account: BillingAccount, evidence: ProviderEvidence) -> bool:
    if account.reconciled_at is not None and evidence.retrieved_at < account.reconciled_at:
        return False
    recorded = account.provider_subscription_id
    return recorded is None or any(
        subscription.subscription_id == recorded for subscription in evidence.subscriptions
    )


def _paid_since_assignment(
    evidence: ProviderEvidence, assigned_at: datetime | None
) -> list[_PaidSubscription]:
    return [
        paid
        for paid in map(_paid_subscription, evidence.subscriptions)
        if paid is not None and (assigned_at is None or paid.first_paid_at > assigned_at)
    ]


def _replaced_by(paid: _PaidSubscription, first_payment_at: datetime) -> bool:
    ended_at = paid.subscription.ended_at
    return (
        paid.first_paid_at < first_payment_at
        and ended_at is not None
        and ended_at < first_payment_at
    )


def _current(
    candidates: Sequence[_PaidSubscription],
    at: datetime,
    unpaid_at: datetime | None,
    recorded: str | None,
) -> _PaidSubscription:
    live = [paid for paid in candidates if paid.subscription.live]
    if live:
        return min(
            live,
            key=lambda paid: (
                paid.unpaid(at, unpaid_at),
                paid.subscription.created_at,
                paid.subscription.subscription_id,
            ),
        )
    owing = [paid for paid in candidates if paid.unpaid(at, unpaid_at)]
    for paid in owing:
        if paid.subscription.subscription_id == recorded:
            return paid
    newest = max(paid.first_paid_at for paid in candidates)
    counted = [paid for paid in candidates if paid not in owing or not _replaced_by(paid, newest)]
    running = [paid for paid in counted if paid not in owing and paid.paid_through > at]
    return max(
        running or [paid for paid in counted if paid in owing] or counted,
        key=lambda paid: (
            paid.paid_through,
            paid.first_paid_at,
            paid.subscription.subscription_id,
        ),
    )


def _current_and_debt(
    candidates: Sequence[_PaidSubscription],
    at: datetime,
    unpaid_at: datetime | None,
    recorded: str | None,
) -> tuple[_PaidSubscription, datetime | None]:
    current = _current(candidates, at, unpaid_at, recorded)
    if unpaid_at is None or current.unpaid(at, unpaid_at):
        return current, unpaid_at
    return _current(candidates, at, None, None), None


def _settled_late(candidates: Sequence[_PaidSubscription]) -> bool:
    end = max(
        paid.subscription.ended_at for paid in candidates if paid.subscription.ended_at is not None
    )
    newest = max(paid.first_paid_at for paid in candidates)
    return any(
        invoice.settled_at is not None
        and invoice.settled_at > end
        and (
            invoice.attempt_failed
            or (invoice.due_at is not None and invoice.settled_at > invoice.due_at)
        )
        for paid in candidates
        if not _replaced_by(paid, newest)
        for invoice in paid.subscription.invoices
    )


def _fold(
    account: BillingAccount, evidence: ProviderEvidence, at: datetime, periods: BillingPeriods
) -> BillingAccount:
    facts = account.facts
    candidates = _paid_since_assignment(evidence, facts.plan_assigned_at)
    if not candidates:
        return account
    subscribed_at = max(paid.first_paid_at for paid in candidates)
    replaced = facts.subscribed_at is None or subscribed_at > facts.subscribed_at
    unpaid_at = None if replaced else facts.unpaid_at
    recorded = None if replaced else account.provider_subscription_id
    current, unpaid_at = _current_and_debt(candidates, evidence.retrieved_at, unpaid_at, recorded)
    subscription = current.subscription
    last_payment_at = max(paid.last_payment_at for paid in candidates)
    observed = BillingFacts(
        basis=BillingBasis.SUBSCRIPTION,
        trial_started_at=facts.trial_started_at,
        plan_assigned_at=facts.plan_assigned_at,
        subscribed_at=subscribed_at,
        last_payment_at=last_payment_at,
        paid_through=current.paid_through,
        ended_at=subscription.ended_at,
        end_reason=subscription.end_reason,
    )
    before = _replace_facts(observed, ended_at=None, end_reason=None) if replaced else facts
    if current.unpaid(evidence.retrieved_at, unpaid_at):
        folded = _fold_debt(before, observed, evidence.retrieved_at, at, periods)
    elif subscription.live:
        folded = observed
    else:
        folded = _fold_end(
            before,
            observed,
            retrieved_at=evidence.retrieved_at,
            at=at,
            settled_late=_settled_late(candidates),
            periods=periods,
        )
    if stop_schedule(folded, periods) != stop_schedule(before, periods):
        folded = _replace_facts(folded, notice_at=None)
    return _replace_account(
        account,
        plan_version_id=subscription.plan_version_id,
        provider_subscription_id=subscription.subscription_id,
        provider_price_id=subscription.price_id,
        billing_interval=subscription.interval,
        billing_currency=subscription.currency,
        facts=folded,
    )


def _paid_again(before: BillingFacts, observed: BillingFacts) -> bool:
    return (
        before.last_payment_at is not None
        and observed.last_payment_at is not None
        and observed.last_payment_at > before.last_payment_at
    )


def _fold_debt(
    before: BillingFacts,
    observed: BillingFacts,
    retrieved_at: datetime,
    at: datetime,
    periods: BillingPeriods,
) -> BillingFacts:
    if before.unpaid_at is None:
        if before.stopped_at is not None:
            return before
        extended = _replace_facts(
            before,
            paid_through=(
                observed.paid_through if _paid_again(before, observed) else before.paid_through
            ),
            last_payment_at=observed.last_payment_at,
        )
        if effective_status(extended, at, periods) is not BillingStatus.ACTIVE:
            return extended
        return _replace_facts(observed, unpaid_at=retrieved_at)
    return _replace_facts(
        observed,
        unpaid_at=before.unpaid_at,
        notice_at=before.notice_at,
        stopped_at=before.stopped_at,
        stop_kind=before.stop_kind,
        last_payment_at=(
            observed.last_payment_at if before.stopped_at is None else before.last_payment_at
        ),
    )


def _fold_end(
    before: BillingFacts,
    observed: BillingFacts,
    *,
    retrieved_at: datetime,
    at: datetime,
    settled_late: bool,
    periods: BillingPeriods,
) -> BillingFacts:
    paid_again = _paid_again(before, observed)
    still_stopped = _replace_facts(
        observed,
        last_payment_at=before.last_payment_at,
        settled_at=before.settled_at,
        notice_at=before.notice_at,
        stopped_at=before.stopped_at,
        stop_kind=before.stop_kind,
    )
    if before.stopped_at is not None and not paid_again:
        return still_stopped
    is_news = before.ended_at is None or before.unpaid_at is not None or paid_again
    restored = _replace_facts(
        observed,
        settled_at=at if settled_late and is_news else before.settled_at,
        notice_at=before.notice_at,
    )
    schedule = stop_schedule(restored, periods)
    if _repeats_the_cancellation(before, schedule, retrieved_at):
        return _replace_facts(still_stopped, last_payment_at=observed.last_payment_at)
    started_at = _running_restriction(before, at, periods)
    if started_at is not None and schedule is not None and not schedule.needs_notice:
        return _replace_facts(restored, settled_at=min(at, started_at))
    return restored


def _repeats_the_cancellation(
    before: BillingFacts, schedule: StopSchedule | None, retrieved_at: datetime
) -> bool:
    return (
        before.stop_kind is StopKind.CANCELED
        and schedule is not None
        and schedule.kind is StopKind.CANCELED
        and schedule.due_at <= retrieved_at
    )


def _running_restriction(
    before: BillingFacts, at: datetime, periods: BillingPeriods
) -> datetime | None:
    status = effective_status(before, at, periods)
    if before.ended_at is None or status not in (BillingStatus.GRACE, BillingStatus.RESTRICTED):
        return None
    return _restricted_from(before, periods)


def _record_stop(
    account: BillingAccount,
    observed_at: datetime,
    *,
    settling: bool,
    at: datetime,
    periods: BillingPeriods,
) -> BillingAccount:
    facts = account.facts
    schedule = stop_schedule(facts, periods)
    if schedule is None or not stop_is_allowed(
        facts, observed_at, at, settling=settling, periods=periods
    ):
        return account
    return _replace_account(
        account,
        facts=_replace_facts(facts, stopped_at=at, stop_kind=schedule.kind),
        updated_at=at,
    )
