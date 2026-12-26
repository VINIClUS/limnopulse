from datetime import UTC, datetime, timedelta

from hypothesis import strategies as st

from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingBasis,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    EnforcementMode,
    InvoiceFacts,
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    SubscriptionFacts,
    open_account,
)

DAY_ZERO = datetime(2027, 1, 1, tzinfo=UTC)
TENANT = "tenant-1"
CUSTOMER = "cus_1"
SETTLED = (InvoiceState.PAID, InvoiceState.VOID)


def day(number: float) -> datetime:
    return DAY_ZERO + timedelta(days=number)


def days(first: int = 0, last: int = 120) -> st.SearchStrategy[datetime]:
    return st.integers(first * 4, last * 4).map(lambda quarter: day(quarter / 4))


def trial_account(customer: str | None = CUSTOMER) -> BillingAccount:
    account = open_account(TENANT, EnforcementMode.ENFORCE, DAY_ZERO)
    return account.model_copy(update={"provider_customer_id": customer})


def invoice(
    number: int,
    state: InvoiceState = InvoiceState.OPEN,
    *,
    first: bool = False,
    failed: bool = False,
    settling: bool = False,
    period_end: float,
    due: float | None = None,
    settled: float | None = None,
    subscription: str = "sub_a",
) -> InvoiceFacts:
    return InvoiceFacts(
        invoice_id=f"in_{subscription}_{number}",
        state=state,
        is_first=first,
        attempt_failed=failed,
        settling=settling,
        period_end=day(period_end),
        due_at=None if due is None else day(due),
        settled_at=None if settled is None else day(settled),
    )


def subscription(
    *invoices: InvoiceFacts,
    name: str = "sub_a",
    created: float = 0,
    plan: str = "farm@1",
    ended: float | None = None,
    reason: SubscriptionEnd | None = None,
) -> SubscriptionFacts:
    return SubscriptionFacts(
        subscription_id=name,
        price_id="price_1",
        plan_version_id=plan,
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        created_at=day(created),
        ended_at=None if ended is None else day(ended),
        end_reason=reason,
        invoices=invoices,
    )


def evidence(at: float, *subscriptions: SubscriptionFacts) -> ProviderEvidence:
    return ProviderEvidence(
        provider_customer_id=CUSTOMER, retrieved_at=day(at), subscriptions=subscriptions
    )


@st.composite
def billing_facts(draw: st.DrawFn) -> BillingFacts:
    basis = draw(st.sampled_from(BillingBasis))
    optional = st.none() | days()
    stopped = None if basis is BillingBasis.INTERNAL else draw(optional)
    common = {
        "basis": basis,
        "trial_started_at": draw(days()) if basis is BillingBasis.TRIAL else draw(optional),
        "plan_assigned_at": draw(days()) if basis is BillingBasis.INTERNAL else draw(optional),
        "notice_at": draw(optional),
        "stopped_at": stopped,
        "stop_kind": None if stopped is None else draw(st.sampled_from(StopKind)),
    }
    if basis is not BillingBasis.SUBSCRIPTION:
        return BillingFacts.model_validate(common)
    ended = draw(optional)
    return BillingFacts.model_validate(
        {
            **common,
            "subscribed_at": draw(days()),
            "last_payment_at": draw(days()),
            "paid_through": draw(days()),
            "ended_at": ended,
            "end_reason": None if ended is None else draw(st.sampled_from(SubscriptionEnd)),
            "unpaid_at": draw(optional),
            "settled_at": draw(optional),
        }
    )


@st.composite
def _invoices(draw: st.DrawFn, name: str, number: int, until: int) -> InvoiceFacts:
    state = draw(st.sampled_from(InvoiceState))
    failed = draw(st.booleans())
    return invoice(
        number,
        state,
        first=number == 0,
        failed=failed,
        settling=state is InvoiceState.OPEN and draw(st.booleans()),
        period_end=draw(st.integers(0, 90)),
        due=draw(st.none() | st.integers(0, 90)),
        settled=draw(st.integers(0, until)) if state in SETTLED else None,
        subscription=name,
    )


@st.composite
def subscriptions(draw: st.DrawFn, name: str, until: int) -> SubscriptionFacts:
    ended = draw(st.none() | st.integers(0, until))
    return subscription(
        *[draw(_invoices(name, number, until)) for number in range(draw(st.integers(0, 3)))],
        name=name,
        created=draw(st.integers(0, until)),
        plan=draw(st.sampled_from(["starter@1", "farm@1", "pro@1"])),
        ended=ended,
        reason=None if ended is None else draw(st.sampled_from(SubscriptionEnd)),
    )


@st.composite
def evidences(draw: st.DrawFn, at: int) -> ProviderEvidence:
    names = draw(st.lists(st.sampled_from(["sub_a", "sub_b", "sub_c"]), unique=True))
    return evidence(at, *[draw(subscriptions(name, at)) for name in names])


@st.composite
def histories(draw: st.DrawFn) -> list[ProviderEvidence]:
    instants = sorted(draw(st.lists(st.integers(1, 120), min_size=1, max_size=5)))
    return [draw(evidences(at)) for at in instants]
