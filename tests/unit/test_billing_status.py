from collections.abc import Callable
from datetime import timedelta

import pytest
from pydantic import ValidationError

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingAccount,
    BillingBasis,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    InvoiceFacts,
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    SubscriptionFacts,
    UsageCounter,
    assign_plan,
    change_usage,
    effective_status,
    new_usage_counters,
    notice_is_due,
    open_account,
    project_snapshot,
    reconcile,
    record_notice,
    recount_usage,
    stop_schedule,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.billing_strategies import (
    TENANT,
    day,
    evidence,
    invoice,
    subscription,
    trial_account,
)

PAID = InvoiceState.PAID
NON_PAYMENT = SubscriptionEnd.NON_PAYMENT
VOID = InvoiceState.VOID
OPEN = InvoiceState.OPEN
Status = BillingStatus
FIRST = invoice(0, PAID, first=True, period_end=30, settled=0)


def status(account: BillingAccount, at: float) -> BillingStatus:
    return effective_status(account.facts, day(at))


def see(account: BillingAccount, at: float, *subscriptions: SubscriptionFacts) -> BillingAccount:
    return reconcile(account, evidence(at, *subscriptions), day(at))


def notify(account: BillingAccount, at: float) -> BillingAccount:
    return record_notice(account, day(at))


def subscribed() -> BillingAccount:
    account = see(trial_account(), 0, subscription(FIRST))
    assert status(account, 0) is Status.ACTIVE
    return account


def failed(**changes: float) -> InvoiceFacts:
    return invoice(1, OPEN, failed=True, period_end=60, **changes)


def suspended_for_debt(*, live: bool = True) -> tuple[BillingAccount, SubscriptionFacts]:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    owing = (
        subscription(FIRST, failed())
        if live
        else subscription(FIRST, failed(), ended=40, reason=SubscriptionEnd.NON_PAYMENT)
    )
    account = see(notify(account, 48), 51, owing)
    assert status(account, 51) is Status.SUSPENDED
    return account, owing


def test_the_launch_periods_are_those_of_adr_025() -> None:
    periods = LAUNCH_PERIODS
    assert [
        period.days
        for period in (
            periods.trial,
            periods.grace,
            periods.restricted,
            periods.notice,
            periods.settling,
            periods.history,
        )
    ] == [14, 7, 14, 3, 7, 30]


def test_a_trial_restricts_after_14_days_and_never_stops_by_itself() -> None:
    account = trial_account()

    assert status(account, 13.99) is Status.TRIAL
    assert status(account, 14) is Status.RESTRICTED
    assert status(account, 10_000) is Status.RESTRICTED


def test_a_trial_stops_28_days_after_it_started_with_notice() -> None:
    account = trial_account()

    assert not notice_is_due(account.facts, day(24.9))
    assert notice_is_due(account.facts, day(25))
    account = notify(account, 25)
    assert not notice_is_due(account.facts, day(26))
    assert status(see(account, 27.9), 27.9) is Status.RESTRICTED
    stopped = see(account, 28)
    assert stopped.facts.stopped_at == day(28)
    assert status(stopped, 28) is Status.SUSPENDED


def test_a_tenant_without_a_provider_customer_stops_without_evidence() -> None:
    account = notify(trial_account(customer=None), 25)

    assert status(reconcile(account, None, day(28)), 28) is Status.SUSPENDED


def test_a_provider_customer_never_stops_without_evidence() -> None:
    account = notify(trial_account(), 25)

    assert reconcile(account, None, day(500)) == account


def test_no_notice_means_no_stop() -> None:
    assert status(see(trial_account(), 400), 400) is Status.RESTRICTED


@pytest.mark.parametrize(
    ("notice", "attempt", "stopped"), [(100, 102.75, False), (100, 103, True), (25, 28, True)]
)
def test_the_notice_comes_three_days_before_the_stop(
    notice: float, attempt: float, stopped: bool
) -> None:
    account = see(notify(trial_account(), notice), attempt)

    assert (account.facts.stopped_at is not None) is stopped


def test_evidence_from_before_the_due_date_records_no_stop_however_late_it_is_written() -> None:
    account = notify(trial_account(), 25)

    late = reconcile(account, evidence(27.75), day(40))

    assert late.facts.stopped_at is None


def test_a_notice_is_refused_when_no_stop_is_close() -> None:
    with pytest.raises(ConflictError):
        notify(subscribed(), 10)
    with pytest.raises(ConflictError):
        notify(trial_account(), 10)


@pytest.mark.parametrize("settling", [False, True])
@pytest.mark.parametrize("attempted", [False, True])
def test_a_first_payment_that_is_not_confirmed_changes_no_fact(
    settling: bool, attempted: bool
) -> None:
    pending = subscription(
        invoice(0, OPEN, first=True, failed=attempted, settling=settling, period_end=40, due=11)
    )
    trial = trial_account()
    stopped = see(notify(trial, 25), 28)

    assert see(trial, 12, pending).facts == trial.facts
    assert see(stopped, 60, pending).facts == stopped.facts


@pytest.mark.parametrize("at", [5, 20])
def test_a_first_payment_makes_the_tenant_active_and_replaces_the_trial(at: float) -> None:
    paid = subscription(invoice(0, PAID, first=True, period_end=at + 30, settled=at), created=at)
    account = see(trial_account(), at, paid)

    assert status(account, at) is Status.ACTIVE
    assert status(account, 400) is Status.ACTIVE
    assert account.plan_version_id == "farm@1"
    assert account.provider_subscription_id == "sub_a"


def test_a_first_payment_restores_a_suspended_trial() -> None:
    account = see(notify(trial_account(), 25), 28)
    paid = subscription(invoice(0, PAID, first=True, period_end=70, settled=40), created=40)

    account = see(account, 41, paid)

    assert status(account, 41) is Status.ACTIVE
    assert account.facts.notice_at is None


def test_a_renewal_that_is_settling_is_not_unpaid_even_past_its_due_date() -> None:
    settling = invoice(1, OPEN, settling=True, period_end=60, due=31)

    assert status(see(subscribed(), 33, subscription(FIRST, settling)), 33) is Status.ACTIVE


@pytest.mark.parametrize(
    "owed",
    [
        failed(),
        invoice(1, OPEN, failed=True, settling=True, period_end=60),
        invoice(1, OPEN, period_end=60, due=31),
        invoice(1, InvoiceState.UNCOLLECTIBLE, period_end=60),
    ],
)
def test_what_is_unpaid_starts_the_grace_at_the_recorded_instant(owed: InvoiceFacts) -> None:
    account = see(subscribed(), 33, subscription(FIRST, owed))

    assert account.facts.unpaid_at == day(33)
    assert status(account, 39.99) is Status.GRACE
    assert status(account, 40) is Status.RESTRICTED
    schedule = stop_schedule(account.facts)
    assert schedule is not None and schedule.due_at == day(54)


def test_an_open_invoice_before_its_due_date_is_not_unpaid() -> None:
    account = see(subscribed(), 31, subscription(FIRST, invoice(1, OPEN, period_end=60, due=32)))

    assert account.facts.unpaid_at is None


def test_a_later_failure_or_plan_change_or_cancellation_does_not_move_the_date() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    second = invoice(2, OPEN, failed=True, period_end=90)
    ended = subscription(
        FIRST, failed(), second, plan="pro@1", ended=36, reason=SubscriptionEnd.CUSTOMER
    )

    account = see(account, 37, ended)

    assert account.facts.unpaid_at == day(30)
    assert account.plan_version_id == "pro@1"
    assert status(account, 37) is Status.RESTRICTED


def test_after_an_outage_the_customer_keeps_the_whole_grace() -> None:
    ended = subscription(FIRST, failed(), ended=50, reason=SubscriptionEnd.NON_PAYMENT)

    account = see(subscribed(), 200, ended)

    assert account.facts.unpaid_at == day(200)
    assert status(account, 206) is Status.GRACE
    assert status(account, 207) is Status.RESTRICTED


def test_a_debt_paid_while_the_subscription_is_live_makes_the_tenant_active() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    paid = subscription(FIRST, invoice(1, PAID, period_end=60, settled=45))

    account = see(account, 46, paid)

    assert status(account, 46) is Status.ACTIVE
    assert account.facts.unpaid_at is None


@pytest.mark.parametrize("notice", [48, 80])
def test_a_payment_made_while_the_worker_is_down_prevents_the_stop(notice: float) -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    account = notify(account, notice)
    paid = subscription(FIRST, invoice(1, PAID, period_end=60, settled=notice + 1))

    assert status(account, notice + 50) is Status.RESTRICTED
    account = see(account, notice + 50, paid)

    assert account.facts.stopped_at is None
    assert status(account, notice + 50) is Status.ACTIVE


def test_an_open_debt_stops_the_service_after_21_days() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    account = notify(account, 48)

    assert see(account, 50.75, subscription(FIRST, failed())).facts.stopped_at is None
    stopped = see(account, 51, subscription(FIRST, failed()))

    assert stopped.facts.stopped_at == day(51)
    assert see(stopped, 90, subscription(FIRST, failed())).facts == stopped.facts


@pytest.mark.parametrize("reason", SubscriptionEnd)
def test_an_ended_subscription_with_open_debt_is_suspended_whoever_ended_it(
    reason: SubscriptionEnd,
) -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    ended = subscription(FIRST, failed(), ended=40, reason=reason)

    account = see(notify(see(account, 41, ended), 48), 51, ended)

    assert status(account, 51) is Status.SUSPENDED


@pytest.mark.parametrize("reason", SubscriptionEnd)
@pytest.mark.parametrize("state", [PAID, VOID])
def test_a_debt_settled_after_the_end_restarts_the_restriction(
    reason: SubscriptionEnd, state: InvoiceState
) -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    account = notify(account, 48)
    settled = subscription(
        FIRST, invoice(1, state, failed=True, period_end=45, settled=49), ended=40, reason=reason
    )

    account = see(account, 50, settled)

    assert status(account, 50) is Status.RESTRICTED
    assert account.facts.settled_at == day(50)
    assert account.facts.notice_at is None
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.kind) == (day(64), StopKind.SUSPENDED)
    assert see(account, 60, settled).facts == account.facts


def test_a_debt_paid_after_the_end_keeps_the_service_until_the_paid_period_ends() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    paid = subscription(
        FIRST,
        invoice(1, PAID, period_end=60, settled=42),
        ended=40,
        reason=SubscriptionEnd.NON_PAYMENT,
    )

    account = see(account, 43, paid)

    assert status(account, 59) is Status.ACTIVE
    assert status(account, 60) is Status.RESTRICTED


def test_a_debt_paid_before_the_customer_cancellation_ends_follows_the_cancellation() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    paid = subscription(
        FIRST,
        invoice(1, PAID, period_end=60, settled=35),
        ended=60,
        reason=SubscriptionEnd.CUSTOMER,
    )

    account = see(account, 61, paid)

    assert status(account, 61) is Status.CANCELED


@pytest.mark.parametrize("reason", [SubscriptionEnd.OTHER, SubscriptionEnd.NON_PAYMENT])
def test_an_end_that_the_customer_did_not_ask_for_restricts_after_the_paid_period(
    reason: SubscriptionEnd,
) -> None:
    ended = subscription(FIRST, ended=10, reason=reason)
    account = see(subscribed(), 11, ended)

    assert status(account, 29) is Status.ACTIVE
    assert status(account, 30) is Status.RESTRICTED
    account = see(notify(account, 41), 44, ended)
    assert status(account, 44) is Status.SUSPENDED


def test_a_cancellation_stops_at_the_end_of_the_paid_period_without_notice() -> None:
    ended = subscription(FIRST, ended=30, reason=SubscriptionEnd.CUSTOMER)
    account = see(subscribed(), 29, subscription(FIRST))

    assert status(account, 300) is Status.ACTIVE
    account = see(account, 32, ended)

    assert status(account, 32) is Status.CANCELED
    assert account.facts.stopped_at == day(32)


def test_a_cancellation_before_the_period_ends_keeps_the_tenant_active() -> None:
    ended = subscription(FIRST, ended=20, reason=SubscriptionEnd.CUSTOMER)
    account = see(subscribed(), 21, ended)

    assert account.facts.stopped_at is None
    assert status(account, 29) is Status.ACTIVE
    assert status(see(account, 30, ended), 30) is Status.CANCELED


@pytest.mark.parametrize("stopped", [False, True])
def test_a_new_paid_subscription_replaces_an_ended_one_with_debt(stopped: bool) -> None:
    if stopped:
        account, _ = suspended_for_debt(live=False)
    else:
        account = see(subscribed(), 30, subscription(FIRST, failed()))
    old = subscription(FIRST, failed(), ended=40, reason=SubscriptionEnd.NON_PAYMENT)
    new = subscription(
        invoice(0, PAID, first=True, period_end=90, settled=60, subscription="sub_b"),
        name="sub_b",
        created=60,
    )

    account = see(account, 61, old, new)

    assert status(account, 61) is Status.ACTIVE
    assert account.provider_subscription_id == "sub_b"
    assert account.facts.notice_at is None and account.facts.unpaid_at is None


def test_a_canceled_tenant_returns_with_a_new_paid_subscription_only() -> None:
    ended = subscription(FIRST, ended=30, reason=SubscriptionEnd.CUSTOMER)
    account = see(subscribed(), 31, ended)
    pending = subscription(
        invoice(0, OPEN, first=True, period_end=90, subscription="sub_b"), name="sub_b", created=60
    )
    paid = subscription(
        invoice(0, PAID, first=True, period_end=90, settled=61, subscription="sub_b"),
        name="sub_b",
        created=60,
    )

    assert status(see(account, 60, ended, pending), 60) is Status.CANCELED
    assert status(see(account, 62, ended, paid), 62) is Status.ACTIVE


def test_the_newer_live_paid_subscription_decides_while_the_older_one_owes() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    newer = subscription(
        invoice(0, PAID, first=True, period_end=65, settled=35, subscription="sub_b"),
        name="sub_b",
        created=35,
        plan="pro@1",
    )
    seen = evidence(36, subscription(FIRST, failed()), newer)

    account = reconcile(account, seen, day(36))

    assert seen.live_paid_subscriptions == 2
    assert account.provider_subscription_id == "sub_b"
    assert status(account, 36) is Status.ACTIVE


def test_the_oldest_of_two_live_paid_subscriptions_decides_when_both_are_clean() -> None:
    newer = subscription(
        invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b"),
        name="sub_b",
        created=5,
    )

    account = see(subscribed(), 6, newer, subscription(FIRST))

    assert account.provider_subscription_id == "sub_a"


def test_a_void_clears_a_stop_only_while_the_subscription_is_live() -> None:
    forgiven = invoice(1, VOID, period_end=60, settled=55)
    live, _ = suspended_for_debt()
    ended, _ = suspended_for_debt(live=False)

    assert status(see(live, 56, subscription(FIRST, forgiven)), 56) is Status.ACTIVE
    after = see(
        ended,
        56,
        subscription(FIRST, forgiven, ended=40, reason=SubscriptionEnd.NON_PAYMENT),
    )
    assert status(after, 56) is Status.SUSPENDED
    assert after.facts.stopped_at == ended.facts.stopped_at


def test_a_payment_after_the_stop_and_after_the_end_gives_a_new_restriction() -> None:
    account, _ = suspended_for_debt(live=False)
    paid = subscription(
        FIRST,
        invoice(1, PAID, period_end=60, settled=70),
        ended=40,
        reason=SubscriptionEnd.NON_PAYMENT,
    )

    account = see(account, 71, paid)

    assert account.facts.notice_at is None
    assert status(account, 71) is Status.RESTRICTED
    assert see(account, 85, paid).facts.stopped_at is None
    assert status(see(notify(account, 82), 85, paid), 85) is Status.SUSPENDED


@pytest.mark.parametrize("live", [True, False])
def test_a_partial_payment_does_not_clear_the_stop(live: bool) -> None:
    account, _ = suspended_for_debt(live=live)
    end = {} if live else {"ended": 40, "reason": SubscriptionEnd.NON_PAYMENT}
    part = invoice(1, PAID, period_end=60, settled=52)
    rest = invoice(2, OPEN, failed=True, period_end=90)
    partial = see(account, 53, subscription(FIRST, part, rest, **end))

    assert partial.facts.stopped_at == account.facts.stopped_at
    assert partial.facts.notice_at == account.facts.notice_at

    voided = invoice(2, VOID, period_end=90, settled=54)
    settled = see(partial, 55, subscription(FIRST, part, voided, **end))
    assert settled.facts.stopped_at is None


def test_a_payment_between_the_retrieval_and_the_write_is_repaired_by_the_next_pass() -> None:
    account = notify(see(subscribed(), 30, subscription(FIRST, failed())), 48)
    stopped = reconcile(account, evidence(51, subscription(FIRST, failed())), day(51.5))
    paid = subscription(FIRST, invoice(1, PAID, period_end=60, settled=51.25))

    assert status(stopped, 52) is Status.SUSPENDED
    assert status(see(stopped, 52, paid), 52) is Status.ACTIVE


@pytest.mark.parametrize(("at", "stopped"), [(28, False), (34.75, False), (35, True), (90, True)])
def test_a_settling_first_payment_postpones_the_stop_of_a_trial_by_seven_days(
    at: float, stopped: bool
) -> None:
    pending = subscription(invoice(0, OPEN, first=True, settling=True, period_end=60), created=27)

    account = see(notify(trial_account(), 25), at, pending)

    assert (account.facts.stopped_at is not None) is stopped


@pytest.mark.parametrize(("at", "stopped"), [(51, False), (57.75, False), (58, True)])
def test_a_settling_retry_postpones_the_stop_for_debt_by_seven_days(
    at: float, stopped: bool
) -> None:
    retry = subscription(FIRST, invoice(1, OPEN, failed=True, settling=True, period_end=60))
    account = notify(see(subscribed(), 30, retry), 48)

    assert (see(account, at, retry).facts.stopped_at is not None) is stopped


OVERDUE = invoice(1, OPEN, period_end=60, due=31)
IN_PROCESS = invoice(1, OPEN, settling=True, period_end=60, due=31)


@pytest.mark.parametrize(
    "end", [{}, {"ended": 34, "reason": SubscriptionEnd.CUSTOMER}], ids=["live", "ended"]
)
def test_a_payment_in_process_clears_neither_the_debt_nor_the_notice(
    end: dict[str, object],
) -> None:
    account = see(subscribed(), 33, subscription(FIRST, OVERDUE))
    account = notify(account, 51)

    after = see(account, 52, subscription(FIRST, IN_PROCESS, **end))

    assert after.facts.unpaid_at == day(33)
    assert after.facts.notice_at == day(51)
    assert see(after, 60, subscription(FIRST, IN_PROCESS, **end)).facts.stopped_at is None
    late = see(after, 61, subscription(FIRST, IN_PROCESS, **end))
    assert status(late, 61) is Status.SUSPENDED


def test_a_payment_in_process_does_not_clear_a_recorded_stop() -> None:
    account = notify(see(subscribed(), 33, subscription(FIRST, OVERDUE)), 51)
    stopped = see(account, 54, subscription(FIRST, OVERDUE))

    after = see(stopped, 55, subscription(FIRST, IN_PROCESS))

    assert stopped.facts.stopped_at == day(54)
    assert after.facts == stopped.facts


def test_a_payment_in_process_on_another_subscription_does_not_clear_the_debt() -> None:
    first = invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b")
    overdue = invoice(1, OPEN, period_end=65, due=36, subscription="sub_b")
    owing = subscription(FIRST, failed())
    other = subscription(first, overdue, name="sub_b", created=5)
    account = see(subscribed(), 37, owing, other)
    assert account.facts.unpaid_at == day(37)

    in_process = overdue.model_copy(update={"settling": True})
    after = see(account, 38, owing, subscription(first, in_process, name="sub_b", created=5))

    assert after.facts.unpaid_at == day(37)


PAID_LATE = invoice(1, PAID, period_end=60, settled=61.8)


def second_invoice(**changes: object) -> InvoiceFacts:
    return invoice(2, OPEN, period_end=90, due=61).model_copy(update=changes)


@pytest.mark.parametrize(
    "seen_before",
    [
        pytest.param([(61.5, (failed(), second_invoice(settling=True)))], id="seen-in-process"),
        pytest.param([], id="no-pass-between"),
        pytest.param([(61.5, (failed(), second_invoice()))], id="seen-overdue"),
        pytest.param([(61.9, (PAID_LATE, second_invoice()))], id="paid-in-an-earlier-pass"),
    ],
)
def test_a_payment_after_the_unpaid_date_clears_the_debt_when_the_rest_is_in_process(
    seen_before: list[tuple[float, tuple[InvoiceFacts, ...]]],
) -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    for at, invoices in seen_before:
        account = see(account, at, subscription(FIRST, *invoices))
        assert account.facts.unpaid_at == day(30)

    after = see(account, 62, subscription(FIRST, PAID_LATE, second_invoice(settling=True)))
    assert after.facts.unpaid_at is None
    assert status(after, 62) is Status.ACTIVE

    refused = subscription(FIRST, PAID_LATE, second_invoice(attempt_failed=True))
    again = see(after, 64, refused)
    assert again.facts.unpaid_at == day(64)
    assert status(again, 64) is Status.GRACE


def test_a_payment_that_leaves_the_rest_in_process_clears_a_recorded_stop() -> None:
    account = notify(see(subscribed(), 30, subscription(FIRST, failed())), 48)
    stopped = see(account, 51, subscription(FIRST, failed()))
    assert status(stopped, 51) is Status.SUSPENDED

    after = see(stopped, 62, subscription(FIRST, PAID_LATE, second_invoice(settling=True)))

    assert status(after, 62) is Status.ACTIVE


def test_a_payment_before_the_unpaid_date_or_a_void_leaves_a_payment_in_process_owed() -> None:
    account = see(subscribed(), 62, subscription(FIRST, PAID_LATE, second_invoice()))
    in_process = second_invoice(settling=True)
    voided = invoice(1, VOID, period_end=60, settled=61.8)
    owing = see(subscribed(), 30, subscription(FIRST, failed()))

    paid_before = see(account, 63, subscription(FIRST, PAID_LATE, in_process))
    void_after = see(owing, 62, subscription(FIRST, voided, in_process))

    assert paid_before.facts.unpaid_at == day(62)
    assert void_after.facts.unpaid_at == day(30)


LEFT = subscription(
    invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b"),
    name="sub_b",
    created=5,
    ended=10,
    reason=SubscriptionEnd.CUSTOMER,
)


def unpaid_end(at: float, *invoices: InvoiceFacts) -> SubscriptionFacts:
    return subscription(FIRST, *invoices, ended=at, reason=SubscriptionEnd.NON_PAYMENT)


def both_ended_with_debt(recorded: float, ended: float, seen: float) -> BillingAccount:
    account = see(see(subscribed(), 12, subscription(FIRST), LEFT), recorded, *owing_and_left())
    return see(account, seen, unpaid_end(ended, failed()), LEFT)


def owing_and_left() -> tuple[SubscriptionFacts, SubscriptionFacts]:
    return subscription(FIRST, failed()), LEFT


@pytest.mark.parametrize(
    ("recorded", "ended", "seen"), [(30, 31, 31), (33, 34, 36)], ids=["at-once", "later"]
)
def test_a_recorded_debt_holds_when_every_subscription_has_ended(
    recorded: float, ended: float, seen: float
) -> None:
    account = both_ended_with_debt(recorded, ended, seen)

    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at == day(recorded)
    assert account.facts.stopped_at is None
    assert status(account, seen) is Status.GRACE


@pytest.mark.parametrize(
    ("recorded", "ended", "seen"), [(30, 31, 31), (33, 34, 36)], ids=["at-once", "later"]
)
def test_a_late_payment_keeps_the_service_until_its_paid_period_ends(
    recorded: float, ended: float, seen: float
) -> None:
    account = both_ended_with_debt(recorded, ended, seen)
    paid = unpaid_end(ended, invoice(1, PAID, period_end=60, settled=37))

    account = see(account, 38, paid, LEFT)

    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at is None
    assert status(account, 59) is Status.ACTIVE
    assert status(account, 60) is Status.RESTRICTED


def test_a_debt_first_seen_after_the_end_starts_the_grace_of_the_recorded_subscription() -> None:
    account = see(subscribed(), 1, subscription(FIRST))
    account = see(account, 12, subscription(FIRST), LEFT)

    account = see(account, 36, unpaid_end(33, failed()), LEFT)

    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at == day(36)
    assert account.facts.stopped_at is None
    assert status(account, 36) is Status.GRACE
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.needs_notice) == (day(57), True)


def test_an_ended_debt_does_not_outlive_the_replacement_that_the_customer_cancels() -> None:
    annual = invoice(0, PAID, first=True, period_end=365, settled=0)
    account = see(trial_account(), 1, subscription(annual))
    account = see(account, 31, subscription(annual, failed()))
    old = subscription(annual, failed(), ended=40, reason=SubscriptionEnd.NON_PAYMENT)
    first = invoice(0, PAID, first=True, period_end=71, settled=41, subscription="sub_b")
    account = see(account, 41, old, subscription(first, name="sub_b", created=41))
    new = subscription(first, name="sub_b", created=41, ended=50, reason=SubscriptionEnd.CUSTOMER)

    account = see(account, 50, old, new)

    assert account.provider_subscription_id == "sub_b"
    assert account.facts.unpaid_at is None
    assert status(account, 50) is Status.ACTIVE
    assert see(account, 70.75, old, new).facts.stopped_at is None
    canceled = see(account, 71, old, new)
    assert canceled.facts.stopped_at == day(71)
    assert status(canceled, 71) is Status.CANCELED


def test_the_debt_recorded_on_the_older_of_two_live_subscriptions_does_not_hold_it() -> None:
    first = invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b")
    renewal = invoice(1, OPEN, failed=True, period_end=65, subscription="sub_b")
    owing = subscription(first, renewal, name="sub_b", created=5)
    account = see(
        subscribed(), 6, subscription(FIRST), subscription(first, name="sub_b", created=5)
    )
    account = see(account, 30, subscription(FIRST, failed()), owing)
    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at == day(30)
    settled = invoice(1, PAID, period_end=65, settled=31, subscription="sub_b")

    account = see(
        account,
        62,
        subscription(FIRST, PAID_LATE, second_invoice(settling=True)),
        subscription(first, settled, name="sub_b", created=5),
    )

    assert account.provider_subscription_id == "sub_a"


def test_a_payment_at_the_unpaid_date_leaves_a_payment_in_process_owed() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    paid = invoice(1, PAID, period_end=60, settled=30)

    account = see(account, 62, subscription(FIRST, paid, second_invoice(settling=True)))

    assert account.facts.unpaid_at == day(30)


def test_the_unpaid_date_is_the_instant_of_the_retrieval_that_saw_the_debt() -> None:
    owing = evidence(30, subscription(FIRST, failed()))
    account = reconcile(subscribed(), owing, day(30.003))
    assert account.facts.unpaid_at == day(30)
    paid = invoice(1, PAID, period_end=60, settled=30.002)

    account = see(account, 62, subscription(FIRST, paid, second_invoice(settling=True)))

    assert account.facts.unpaid_at is None


VOIDED = invoice(1, VOID, failed=True, period_end=60, settled=36)


@pytest.mark.parametrize(
    ("settled", "seen"),
    [
        pytest.param(VOIDED, 36, id="voided"),
        pytest.param(invoice(1, PAID, failed=True, period_end=32, settled=36), 38, id="paid-to-32"),
        pytest.param(invoice(1, PAID, failed=True, period_end=34, settled=36), 38, id="paid-to-34"),
    ],
)
def test_a_debt_settled_after_the_end_restricts_when_another_subscription_takes_over(
    settled: InvoiceFacts, seen: float
) -> None:
    account = both_ended_with_debt(30, 33, 33)

    account = see(account, seen, unpaid_end(33, settled), LEFT)

    assert account.provider_subscription_id == "sub_b"
    assert account.facts.settled_at == day(seen)
    assert account.facts.stopped_at is None
    assert status(account, seen) is Status.RESTRICTED
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.kind, schedule.needs_notice) == (
        day(seen + 14),
        StopKind.SUSPENDED,
        True,
    )
    later = see(account, 45, unpaid_end(33, settled), LEFT)
    assert later.facts == account.facts


def left(period_end: float) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=period_end, settled=5, subscription="sub_b")
    return subscription(first, name="sub_b", created=5, ended=10, reason=SubscriptionEnd.CUSTOMER)


def suspended_beside(other: SubscriptionFacts, *, ended: bool) -> BillingAccount:
    owing = unpaid_end(33, failed()) if ended else subscription(FIRST, failed())
    account = see(see(subscribed(), 12, subscription(FIRST), other), 30, owing_and_left()[0], other)
    account = see(notify(see(account, 33, owing, other), 48), 54, owing, other)
    assert status(account, 54) is Status.SUSPENDED
    return account


@pytest.mark.parametrize("ended", [False, True], ids=["live", "ended"])
@pytest.mark.parametrize(("paid_to", "other_to"), [(34, 35), (60, 365)], ids=["monthly", "annual"])
def test_a_payment_after_the_stop_clears_it_when_another_subscription_takes_over(
    ended: bool, paid_to: float, other_to: float
) -> None:
    other = left(other_to)
    account = suspended_beside(other, ended=ended)
    paid = unpaid_end(33, invoice(1, PAID, failed=True, period_end=paid_to, settled=55))

    account = see(account, 56, paid, other)

    assert account.facts.stopped_at is None
    if other_to == 365:
        assert account.provider_subscription_id == "sub_b"
        assert status(account, 364) is Status.ACTIVE
        assert status(account, 365) is Status.RESTRICTED
    else:
        assert status(account, 56) is Status.RESTRICTED


def test_a_void_after_the_end_keeps_the_stop_when_another_subscription_takes_over() -> None:
    account = suspended_beside(LEFT, ended=True)

    after = see(account, 56, unpaid_end(33, VOIDED), LEFT)

    assert after.provider_subscription_id == "sub_b"
    assert status(after, 56) is Status.SUSPENDED
    assert after.facts.stopped_at == account.facts.stopped_at


@pytest.mark.parametrize("settled", [35, 4], ids=["new-payment", "older-payment-seen-late"])
def test_a_void_of_a_debt_that_appeared_after_the_restriction_does_not_cancel(
    settled: float,
) -> None:
    clean = subscription(FIRST, ended=33, reason=SubscriptionEnd.OTHER)
    account = see(subscribed(), 12, subscription(FIRST), left(20))
    account = see(account, 34, clean, left(20))
    assert account.provider_subscription_id == "sub_a"
    assert status(account, 34) is Status.RESTRICTED
    longer = invoice(1, PAID, period_end=35, settled=settled, subscription="sub_b")
    other = left(20).model_copy(update={"invoices": (*left(20).invoices, longer)})
    owing = invoice(1, OPEN, failed=True, period_end=60)
    ended = {"ended": 33, "reason": SubscriptionEnd.OTHER}
    account = see(account, 36, subscription(FIRST, owing, **ended), other)
    assert account.facts.unpaid_at is None
    voided = invoice(1, VOID, failed=True, period_end=60, settled=37)

    account = see(account, 38, subscription(FIRST, voided, **ended), other)

    assert account.provider_subscription_id == "sub_b"
    assert status(account, 38) is Status.RESTRICTED


@pytest.mark.parametrize("annual", [False, True], ids=["monthly", "annual"])
def test_an_old_late_settlement_does_not_restrict_the_cancellation_of_a_newer_subscription(
    annual: bool,
) -> None:
    paid_to = 365 if annual else 30
    first = invoice(0, PAID, first=True, period_end=paid_to, settled=0)
    old = subscription(
        first,
        invoice(1, PAID, period_end=20, settled=42),
        ended=40,
        reason=SubscriptionEnd.CUSTOMER,
    )
    newer = invoice(0, PAID, first=True, period_end=90, settled=60, subscription="sub_b")
    account = see(trial_account(), 0, subscription(first))
    account = see(account, 43, old)
    account = see(account, 61, old, subscription(newer, name="sub_b", created=60))
    cancelled = subscription(
        newer, name="sub_b", created=60, ended=70, reason=SubscriptionEnd.CUSTOMER
    )

    account = see(account, 71, old, cancelled)

    assert account.facts.settled_at is None
    assert status(account, 71) is Status.ACTIVE
    assert status(see(account, max(paid_to, 90), old, cancelled), 400) is Status.CANCELED


def test_an_ended_replacement_wins_over_the_recorded_subscription_that_owes() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    first = invoice(0, PAID, first=True, period_end=90, settled=40, subscription="sub_b")
    new = subscription(first, name="sub_b", created=40, ended=41, reason=SubscriptionEnd.CUSTOMER)

    account = see(account, 42, unpaid_end(35, failed()), new)

    assert account.provider_subscription_id == "sub_b"
    assert account.facts.unpaid_at is None
    assert status(account, 42) is Status.ACTIVE


def test_of_two_periods_that_end_together_the_later_first_payment_is_current() -> None:
    earlier = invoice(0, PAID, first=True, period_end=35, settled=0, subscription="sub_b")
    later = invoice(0, PAID, first=True, period_end=35, settled=5)
    ended = {"ended": 10, "reason": SubscriptionEnd.CUSTOMER}

    account = see(
        trial_account(),
        11,
        subscription(later, **ended),
        subscription(earlier, name="sub_b", **ended),
    )

    assert account.provider_subscription_id == "sub_a"


def test_a_restriction_that_starts_before_the_write_records_no_unpaid_date() -> None:
    ended = {"ended": 20, "reason": SubscriptionEnd.OTHER}
    account = see(subscribed(), 21, subscription(FIRST, **ended))
    owing = evidence(29.999, subscription(FIRST, failed(), **ended))

    account = reconcile(account, owing, day(30.001))

    assert account.facts.unpaid_at is None
    assert status(account, 30.001) is Status.RESTRICTED


def test_a_stop_is_dated_at_the_write() -> None:
    account = notify(see(subscribed(), 30, subscription(FIRST, failed())), 48)

    account = reconcile(account, evidence(51, subscription(FIRST, failed())), day(51.002))

    assert account.facts.stopped_at == day(51.002)


def test_a_late_settlement_is_dated_at_the_write() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))
    voided = invoice(1, VOID, failed=True, period_end=60, settled=45)

    account = reconcile(account, evidence(50, unpaid_end(40, voided)), day(50.002))

    assert account.facts.settled_at == day(50.002)


def beside(
    renewal_to: float, *, state: InvoiceState = OPEN, settled: float | None = None
) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=20, settled=5, subscription="sub_b")
    renewal = invoice(
        1, state, period_end=renewal_to, due=25, settled=settled, subscription="sub_b"
    )
    return subscription(
        first, renewal, name="sub_b", created=5, ended=10, reason=SubscriptionEnd.CUSTOMER
    )


@pytest.mark.parametrize("renewal_to", [35, 365], ids=["monthly", "annual"])
def test_an_overdue_invoice_of_another_subscription_paid_after_every_end_restricts(
    renewal_to: float,
) -> None:
    other = subscription(FIRST, ended=31, reason=SubscriptionEnd.OTHER)
    account = see(trial_account(), 0, subscription(FIRST))
    account = see(account, 6, subscription(FIRST), left(20))
    account = see(account, 26, subscription(FIRST), beside(renewal_to))
    account = see(account, 32, other, beside(renewal_to))
    assert status(account, 32) is Status.GRACE
    paid = beside(renewal_to, state=PAID, settled=34)

    account = see(account, 34, other, paid)

    assert account.facts.settled_at == day(34)
    assert status(account, renewal_to - 0.25) is Status.ACTIVE
    assert status(account, renewal_to) is Status.RESTRICTED
    later = see(account, max(renewal_to, 36), other, paid)
    assert later.facts.stopped_at is None
    schedule = stop_schedule(later.facts)
    assert schedule is not None
    assert (schedule.kind, schedule.needs_notice) == (StopKind.SUSPENDED, True)


@pytest.mark.parametrize("failed_first", [False, True], ids=["never-owed", "owed"])
def test_a_charge_in_process_elsewhere_never_dates_a_late_settlement_again(
    failed_first: bool,
) -> None:
    voided = invoice(1, VOID, failed=failed_first, period_end=412, settled=70)
    first = invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b")

    def both(settling: bool) -> tuple[SubscriptionFacts, SubscriptionFacts]:
        renewal = invoice(1, OPEN, settling=settling, period_end=38, due=400, subscription="sub_b")
        return (
            subscription(FIRST, voided, ended=50, reason=SubscriptionEnd.CUSTOMER),
            subscription(first, renewal, name="sub_b", created=5, ended=50, reason=NON_PAYMENT),
        )

    account = see(trial_account(), 0, subscription(FIRST))
    account = see(account, 6, subscription(FIRST), left(35))
    account = see(account, 100, *both(False))
    dated = account.facts.settled_at
    assert dated == (day(100) if failed_first else None)

    for at, settling in ((110, True), (112, False), (114, True), (116, False)):
        account = see(account, at, *both(settling))
        assert account.facts.settled_at == dated


def test_a_payment_in_process_after_a_restriction_does_not_hand_over_to_a_cancellation() -> None:
    clean = subscription(FIRST, ended=33, reason=SubscriptionEnd.OTHER)
    account = see(subscribed(), 12, subscription(FIRST), left(20))
    account = see(account, 34, clean, left(20))
    longer = invoice(1, PAID, period_end=35, settled=35, subscription="sub_b")
    other = left(20).model_copy(update={"invoices": (*left(20).invoices, longer)})

    for at, settling in ((36, False), (38, True), (43, True)):
        renewal = invoice(1, OPEN, settling=settling, period_end=60, due=35)
        owing = subscription(FIRST, renewal, ended=33, reason=SubscriptionEnd.OTHER)
        account = see(account, at, owing, other)

        assert status(account, at) is Status.RESTRICTED
    assert account.provider_subscription_id == "sub_b"
    assert account.facts.stopped_at is None
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.kind) == (day(49), StopKind.SUSPENDED)


@pytest.mark.parametrize("renewal_to", [35, 365], ids=["monthly", "annual"])
def test_a_restriction_that_passes_to_a_cancelled_subscription_stays_a_restriction(
    renewal_to: float,
) -> None:
    clean = subscription(FIRST, ended=35, reason=SubscriptionEnd.OTHER)
    account = see(subscribed(), 5, subscription(FIRST), left(renewal_to))
    account = see(account, 35, clean, left(20))
    account = see(account, 45, clean, left(20))
    assert status(account, 45) is Status.RESTRICTED

    account = see(account, 48, clean, left(renewal_to))

    assert account.provider_subscription_id == "sub_b"
    assert account.facts.settled_at == day(30)
    assert status(account, max(renewal_to, 48)) is Status.RESTRICTED
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.kind) == (
        day(max(renewal_to, 30) + 14),
        StopKind.SUSPENDED,
    )


def test_a_debt_settled_at_the_instant_of_the_end_does_not_become_a_cancellation() -> None:
    account = see(subscribed(), 12, subscription(FIRST), left(35))
    renewal = invoice(1, OPEN, period_end=20, due=22)
    account = see(account, 38, unpaid_end(38, renewal), left(35))
    assert status(account, 38) is Status.GRACE
    paid = invoice(1, PAID, period_end=20, due=22, settled=38)

    account = see(account, 40, unpaid_end(38, paid), left(35))

    assert account.facts.settled_at == day(40)
    assert account.facts.stopped_at is None
    assert status(account, 40) is Status.RESTRICTED


def test_a_charge_in_process_does_not_hide_what_another_subscription_has_paid_for() -> None:
    first = invoice(0, PAID, first=True, period_end=365, settled=5, subscription="sub_b")
    annual = subscription(first, name="sub_b", created=5, ended=10, reason=SubscriptionEnd.CUSTOMER)
    account = see(subscribed(), 12, subscription(FIRST), annual)
    pending = invoice(1, OPEN, settling=True, period_end=60, due=31)
    ended = subscription(FIRST, pending, ended=32, reason=SubscriptionEnd.CUSTOMER)

    for at in (32, 39, 364):
        account = see(account, at, ended, annual)

        assert account.provider_subscription_id == "sub_b"
        assert account.facts.stopped_at is None
        assert status(account, at) is Status.ACTIVE
    assert see(account, 372, ended, annual).facts.stop_kind is StopKind.CANCELED


@pytest.mark.parametrize(
    "pending",
    [
        pytest.param(invoice(1, VOID, period_end=60, due=40, settled=32), id="voided"),
        pytest.param(invoice(1, PAID, period_end=30, settled=32), id="paid"),
    ],
)
def test_settling_an_invoice_that_was_never_owed_leaves_the_cancellation(
    pending: InvoiceFacts,
) -> None:
    account = see(subscribed(), 30, subscription(FIRST, invoice(1, OPEN, period_end=60, due=40)))
    ended = subscription(FIRST, pending, ended=31, reason=SubscriptionEnd.CUSTOMER)

    account = see(account, 33, ended)

    assert account.facts.settled_at is None
    assert status(account, 33) is Status.CANCELED


def partly_paid_after_the_restriction() -> tuple[BillingAccount, InvoiceFacts]:
    ended = {"ended": 10, "reason": SubscriptionEnd.OTHER}
    account = see(subscribed(), 31, subscription(FIRST, **ended))
    rest = invoice(2, OPEN, failed=True, period_end=30)
    account = see(account, 32, subscription(FIRST, failed(), rest, **ended))
    part = invoice(1, PAID, failed=True, period_end=30, settled=33)
    account = see(account, 34, subscription(FIRST, part, rest, **ended))
    assert account.facts.unpaid_at is None
    return account, part


def rest_voided(part: InvoiceFacts, settled: float) -> SubscriptionFacts:
    rest = invoice(2, VOID, failed=True, period_end=30, settled=settled)
    return subscription(FIRST, part, rest, ended=10, reason=SubscriptionEnd.OTHER)


def test_a_payment_before_the_stop_does_not_let_a_later_void_clear_it() -> None:
    account, part = partly_paid_after_the_restriction()
    owing = subscription(
        FIRST,
        part,
        invoice(2, OPEN, failed=True, period_end=30),
        ended=10,
        reason=SubscriptionEnd.OTHER,
    )
    account = see(notify(account, 41), 45, owing)
    assert account.facts.stopped_at == day(45)

    after = see(account, 51, rest_voided(part, 50))

    assert after.facts.stopped_at == day(45)
    assert status(after, 51) is Status.SUSPENDED


def test_a_void_before_the_stop_of_a_partly_paid_late_debt_records_no_stop() -> None:
    account, part = partly_paid_after_the_restriction()

    account = see(account, 37, rest_voided(part, 36))

    assert account.facts.stopped_at is None
    assert status(account, 37) is Status.RESTRICTED


def canceled_for_good() -> BillingAccount:
    ended = subscription(FIRST, ended=30, reason=SubscriptionEnd.CUSTOMER)
    account = see(subscribed(), 31, ended)
    assert account.facts.stopped_at == day(31)
    return account


@pytest.mark.parametrize(("paid_to", "kept"), [(40, True), (60, False)])
def test_a_payment_that_the_cancellation_would_follow_at_once_keeps_the_old_stop(
    paid_to: float, kept: bool
) -> None:
    paid = invoice(1, PAID, period_end=paid_to, settled=45)
    ended = subscription(FIRST, paid, ended=30, reason=SubscriptionEnd.CUSTOMER)

    account = see(canceled_for_good(), 50, ended)

    assert account.facts.stopped_at == (day(31) if kept else None)
    assert see(account, 50, ended) == account
    voided = invoice(2, VOID, failed=True, period_end=90, settled=55)
    both = subscription(FIRST, paid, voided, ended=30, reason=SubscriptionEnd.CUSTOMER)
    if kept:
        assert see(account, 56, both).facts.stopped_at == day(31)


def test_a_suspension_paid_before_a_due_cancellation_becomes_that_cancellation() -> None:
    account = see(subscribed(), 33, subscription(FIRST, OVERDUE))
    account = see(notify(account, 51), 54, subscription(FIRST, OVERDUE))
    assert account.facts.stop_kind is StopKind.SUSPENDED
    paid = invoice(1, PAID, period_end=60, settled=55)
    ended = subscription(FIRST, paid, ended=62, reason=SubscriptionEnd.CUSTOMER)

    account = see(account, 63, ended)

    assert account.facts.stop_kind is StopKind.CANCELED
    assert account.facts.stopped_at == day(63)


def annual_beside(*invoices: InvoiceFacts, **changes: object) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=370, settled=5, subscription="sub_b")
    both = subscription(first, *invoices, name="sub_b", created=5)
    return both.model_copy(update=changes)


def attentive(account: BillingAccount, at: float, *subs: SubscriptionFacts) -> BillingAccount:
    account = see(account, at, *subs)
    return notify(account, at) if notice_is_due(account.facts, day(at)) else account


def assert_grace_from(account: BillingAccount, at: float, current: str) -> None:
    assert account.provider_subscription_id == current
    assert account.facts.unpaid_at == day(at)
    assert account.facts.stopped_at is None
    assert status(account, at) is Status.GRACE
    schedule = stop_schedule(account.facts)
    assert schedule is not None
    assert (schedule.due_at, schedule.needs_notice) == (day(at + 21), True)


def extra_invoice(period_end: float) -> InvoiceFacts:
    return invoice(1, OPEN, failed=True, period_end=period_end, subscription="sub_b")


def test_a_paid_month_is_served_before_the_debt_of_a_longer_subscription() -> None:
    canceled = subscription(FIRST, ended=28, reason=SubscriptionEnd.CUSTOMER)
    gone = annual_beside(extra_invoice(370), ended_at=day(25), end_reason=NON_PAYMENT)
    account = see(trial_account(), 0, subscription(FIRST))
    account = see(account, 6, subscription(FIRST), annual_beside())
    account = see(account, 21, subscription(FIRST), annual_beside(extra_invoice(370)))
    account = see(account, 26, subscription(FIRST), gone)

    account = see(account, 28.5, canceled, gone)
    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at is None
    assert status(account, 29.9) is Status.ACTIVE

    assert_grace_from(attentive(account, 30, canceled, gone), 30, "sub_b")


def test_an_annual_period_is_served_before_the_debt_of_another() -> None:
    annual = invoice(0, PAID, first=True, period_end=365, settled=0)
    live = subscription(annual)
    canceled = subscription(annual, ended=50, reason=SubscriptionEnd.CUSTOMER)
    gone = annual_beside(extra_invoice(405), ended_at=day(45), end_reason=NON_PAYMENT)
    account = see(see(trial_account(), 0, live), 6, live, annual_beside())
    account = see(account, 40, live, annual_beside(extra_invoice(405)))
    account = see(account, 45, live, gone)

    for at in (50, 200, 364):
        account = attentive(account, at, canceled, gone)
        assert account.facts.unpaid_at is None
        assert status(account, at) is Status.ACTIVE

    assert_grace_from(attentive(account, 365, canceled, gone), 365, "sub_b")


@pytest.mark.parametrize("ended", [40, 45], ids=["replaced", "overlapping"])
def test_a_newer_payment_replaces_only_the_debt_of_what_had_ended_before_it(
    ended: float,
) -> None:
    annual = invoice(0, PAID, first=True, period_end=365, settled=0)
    live = subscription(annual, failed())
    old = subscription(annual, failed(), ended=ended, reason=SubscriptionEnd.NON_PAYMENT)
    first = invoice(0, PAID, first=True, period_end=71, settled=41, subscription="sub_b")
    paying = subscription(first, name="sub_b", created=41)
    canceled = subscription(
        first, name="sub_b", created=41, ended=50, reason=SubscriptionEnd.CUSTOMER
    )
    account = see(see(trial_account(), 0, subscription(annual)), 30, live)
    account = see(account, 40, old if ended == 40 else live)
    account = see(account, 41, old if ended == 41 else live, paying)
    account = see(account, 45, old, paying)

    account = see(account, 50, old, canceled)
    assert account.provider_subscription_id == "sub_b"
    assert account.facts.unpaid_at is None
    assert status(account, 70.75) is Status.ACTIVE

    account = attentive(account, 71, old, canceled)
    if ended == 40:
        assert account.facts.stop_kind is StopKind.CANCELED
        assert account.facts.stopped_at == day(71)
    else:
        assert_grace_from(account, 71, "sub_a")


def test_the_newest_subscription_counts_even_if_its_first_payment_followed_its_end() -> None:
    late = invoice(0, PAID, first=True, period_end=30, settled=5)
    gone = subscription(late, failed(), ended=3, reason=SubscriptionEnd.NON_PAYMENT)

    account = see(trial_account(), 6, gone)

    assert account.provider_subscription_id == "sub_a"


def test_an_invoice_that_was_never_owed_is_no_debt_beside_a_recorded_one() -> None:
    owing = invoice(1, OPEN, failed=True, period_end=30, due=29)
    account = see(subscribed(), 30, subscription(FIRST, owing))
    paid = invoice(1, PAID, failed=True, period_end=30, due=29, settled=32)
    never = invoice(2, VOID, period_end=60, due=45, settled=34)
    ended = subscription(FIRST, paid, never, ended=33, reason=SubscriptionEnd.CUSTOMER)

    account = see(account, 35, ended)

    assert account.facts.settled_at is None
    assert status(account, 35) is Status.CANCELED


def test_an_overdue_debt_settled_during_an_outage_restricts_instead_of_canceling() -> None:
    paid = invoice(1, PAID, period_end=30, due=25, settled=34)
    ended = subscription(FIRST, paid, ended=31, reason=SubscriptionEnd.CUSTOMER)

    account = see(subscribed(), 35, ended)

    assert account.facts.settled_at == day(35)
    assert account.facts.stopped_at is None
    assert status(account, 35) is Status.RESTRICTED


def test_a_debt_settled_before_the_last_subscription_ended_is_not_late() -> None:
    account = see(subscribed(), 12, subscription(FIRST), left(35))
    paid = invoice(1, PAID, failed=True, period_end=30, settled=20)
    first_gone = subscription(FIRST, paid, ended=15, reason=SubscriptionEnd.NON_PAYMENT)
    other = left(35).model_copy(update={"ended_at": day(25)})

    account = see(account, 40, first_gone, other)

    assert account.facts.settled_at is None


def test_a_debt_that_the_chosen_subscription_does_not_carry_is_cleared_in_one_pass() -> None:
    first = invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b")
    other = subscription(first, name="sub_b", created=5)
    due_a = invoice(1, OPEN, period_end=60, due=31)
    due_b = invoice(1, OPEN, period_end=65, due=36, subscription="sub_b")
    account = see(subscribed(), 6, subscription(FIRST), other)
    owing = subscription(first, due_b, name="sub_b", created=5)
    account = see(account, 37, subscription(FIRST, due_a), owing)
    assert (account.provider_subscription_id, account.facts.unpaid_at) == ("sub_a", day(37))
    in_process = due_a.model_copy(update={"settling": True})
    paid_b = invoice(1, PAID, period_end=65, due=36, settled=38, subscription="sub_b")
    seen = evidence(
        38,
        subscription(FIRST, in_process, plan="pro@1"),
        subscription(first, paid_b, name="sub_b", created=5),
    )

    once = reconcile(account, seen, day(38))

    assert once.facts.unpaid_at is None
    assert (once.provider_subscription_id, once.plan_version_id) == ("sub_a", "pro@1")
    assert reconcile(once, seen, day(38)) == once


def restricted_on_one_beside_an_ended_debt_on_the_other() -> tuple[
    BillingAccount, tuple[SubscriptionFacts, SubscriptionFacts]
]:
    clean = subscription(FIRST, ended=18, reason=SubscriptionEnd.OTHER)
    owing = annual_beside(extra_invoice(370), ended_at=day(20), end_reason=NON_PAYMENT)
    account = see(
        see(trial_account(), 0, subscription(FIRST)), 6, subscription(FIRST), annual_beside()
    )
    account = see(account, 21, clean, owing)
    assert account.provider_subscription_id == "sub_a"
    assert status(account, 30) is Status.RESTRICTED
    return account, (clean, owing)


@pytest.mark.parametrize("at", [30, 30.01, 34, 40])
def test_a_debt_of_another_subscription_does_not_lift_a_restriction_without_a_payment(
    at: float,
) -> None:
    account, subs = restricted_on_one_beside_an_ended_debt_on_the_other()

    for when in (at, at, 40):
        account = see(account, when, *subs)

        assert account.facts.unpaid_at is None
        assert status(account, when) is Status.RESTRICTED
        schedule = stop_schedule(account.facts)
        assert schedule is not None
        assert (schedule.due_at, schedule.kind, schedule.needs_notice) == (
            day(44),
            StopKind.SUSPENDED,
            True,
        )


def test_the_notice_of_that_restriction_is_kept_until_the_suspension() -> None:
    account, subs = restricted_on_one_beside_an_ended_debt_on_the_other()
    account = notify(account, 41)

    account = see(account, 42, *subs)
    assert account.facts.notice_at == day(41)

    account = see(account, 44, *subs)
    assert account.facts.stop_kind is StopKind.SUSPENDED
    assert account.facts.stopped_at == day(44)


def test_a_newer_payment_for_a_later_period_lifts_the_restriction_of_what_still_owes() -> None:
    ended = {"ended": 10, "reason": SubscriptionEnd.OTHER}
    account = see(subscribed(), 31, subscription(FIRST, **ended))
    rest = invoice(2, OPEN, failed=True, period_end=30)
    account = see(account, 32, subscription(FIRST, failed(), rest, **ended))
    assert status(account, 32) is Status.RESTRICTED
    part = invoice(1, PAID, failed=True, period_end=90, settled=33)

    account = see(account, 34, subscription(FIRST, part, rest, **ended))

    assert account.facts.paid_through == day(90)
    assert account.facts.unpaid_at == day(34)
    assert status(account, 34) is Status.GRACE


@pytest.mark.parametrize(("ended", "current"), [(40.75, "sub_b"), (41, "sub_a")])
def test_a_debt_that_ended_at_the_instant_of_the_newer_payment_still_counts(
    ended: float, current: str
) -> None:
    annual = invoice(0, PAID, first=True, period_end=365, settled=0)
    old = subscription(annual, failed(), ended=ended, reason=NON_PAYMENT)
    first = invoice(0, PAID, first=True, period_end=45, settled=41, subscription="sub_b")
    new = subscription(first, name="sub_b", created=41, ended=44, reason=SubscriptionEnd.CUSTOMER)

    account = see(trial_account(), 46, old, new)

    assert account.provider_subscription_id == current


def test_of_two_subscriptions_paid_alike_the_id_decides() -> None:
    ended = {"ended": 10, "reason": SubscriptionEnd.CUSTOMER}
    one = invoice(0, PAID, first=True, period_end=35, settled=5)
    two = invoice(0, PAID, first=True, period_end=35, settled=5, subscription="sub_b")
    pair = (subscription(one, **ended), subscription(two, name="sub_b", **ended))

    for subs in (pair, pair[::-1]):
        assert see(trial_account(), 11, *subs).provider_subscription_id == "sub_b"


def test_a_change_of_the_plan_only_moves_the_snapshot_version() -> None:
    account = subscribed()
    first = project_snapshot(account, None, day(0))

    moved = project_snapshot(see(account, 5, subscription(FIRST, plan="starter@1")), first, day(5))

    assert moved.facts == first.facts
    assert (moved.snapshot_version, moved.plan_version_id) == (2, "starter@1")


def test_a_debt_seen_at_the_end_and_voided_later_restricts_from_that_write() -> None:
    ended = {"ended": 8, "reason": SubscriptionEnd.NON_PAYMENT}
    account = see(subscribed(), 9, subscription(FIRST, failed(), **ended))
    voided = invoice(1, VOID, failed=True, period_end=60, settled=12)

    account = see(account, 200, subscription(FIRST, voided, **ended))

    assert account.facts.settled_at == day(200)
    schedule = stop_schedule(account.facts)
    assert schedule is not None and schedule.due_at == day(214)


def test_a_new_debt_paid_after_the_restriction_of_an_ended_subscription_restarts_it() -> None:
    ended = {"ended": 20, "reason": SubscriptionEnd.OTHER}
    account = see(subscribed(), 31, subscription(FIRST, **ended))
    paid = invoice(1, PAID, failed=True, period_end=30, settled=44)

    account = see(account, 45, subscription(FIRST, paid, **ended))

    assert account.facts.settled_at == day(45)
    schedule = stop_schedule(account.facts)
    assert schedule is not None and schedule.due_at == day(59)


def named(name: str, created: float, **changes: object) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=40, settled=created, subscription=name)
    return subscription(first, name=name, created=created).model_copy(update=changes)


def test_the_oldest_live_subscription_is_the_first_created_not_the_first_named() -> None:
    account = see(trial_account(), 6, named("sub_a", 5), named("sub_z", 0))

    assert account.provider_subscription_id == "sub_z"


def test_of_the_ended_subscriptions_the_one_paid_longest_is_current() -> None:
    end = {"ended_at": day(10), "end_reason": SubscriptionEnd.CUSTOMER}
    short = named("sub_a", 0, **end)
    long = invoice(0, PAID, first=True, period_end=365, settled=5, subscription="sub_b")
    other = subscription(
        long, name="sub_b", created=5, plan="pro@1", ended=10, reason=SubscriptionEnd.CUSTOMER
    )

    account = see(trial_account(), 11, short, other)

    assert account.provider_subscription_id == "sub_b"
    assert account.plan_version_id == "pro@1"
    assert status(account, 100) is Status.ACTIVE


def test_the_newest_first_payment_replaces_a_suspended_subscription() -> None:
    account, _ = suspended_for_debt(live=False)
    old = subscription(FIRST, failed(), ended=40, reason=SubscriptionEnd.NON_PAYMENT)
    first = invoice(0, PAID, first=True, period_end=90, settled=60, subscription="sub_b")
    renewal = invoice(1, OPEN, failed=True, period_end=120, subscription="sub_b")

    account = see(account, 61, old, subscription(first, renewal, name="sub_b", created=60))

    assert account.provider_subscription_id == "sub_b"
    assert status(account, 61) is Status.GRACE


def test_a_first_payment_in_process_elsewhere_postpones_the_stop_for_debt() -> None:
    account = notify(see(subscribed(), 30, subscription(FIRST, failed())), 48)
    pending = subscription(
        invoice(0, OPEN, first=True, settling=True, period_end=90, subscription="sub_b"),
        name="sub_b",
        created=50,
    )

    account = see(account, 51, subscription(FIRST, failed()), pending)

    assert account.facts.stopped_at is None


def test_a_first_payment_at_the_instant_of_the_assignment_does_not_count() -> None:
    assigned = assign_plan(subscribed(), "business@1", day(60))
    first = invoice(0, PAID, first=True, period_end=90, settled=60, subscription="sub_b")

    account = see(assigned, 61, subscription(FIRST), subscription(first, name="sub_b"))

    assert account.facts == assigned.facts
    assert account.plan_version_id == "business@1"


def test_a_payment_made_before_a_late_notice_prevents_the_stop() -> None:
    account = notify(see(subscribed(), 30, subscription(FIRST, failed())), 80)
    paid = subscription(FIRST, invoice(1, PAID, period_end=90, settled=45))

    account = see(account, 83, paid)

    assert account.facts.stopped_at is None
    assert status(account, 83) is Status.ACTIVE


def test_a_change_of_the_account_moves_its_update_instant() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))

    assert account.updated_at == day(30)
    assert notify(account, 48).updated_at == day(48)
    assert assign_plan(account, "pro@1", day(50)).updated_at == day(50)
    unlinked = notify(trial_account(customer=None), 25)
    assert reconcile(unlinked, None, day(28)).updated_at == day(28)


def test_an_unpaid_voucher_does_not_postpone_the_stop() -> None:
    voucher = subscription(invoice(0, OPEN, first=True, period_end=60, due=40), created=27)

    assert see(notify(trial_account(), 25), 28, voucher).facts.stopped_at == day(28)


def test_debt_that_appears_after_the_restriction_starts_no_grace() -> None:
    ended = {"ended": 20, "reason": SubscriptionEnd.OTHER}
    account = see(subscribed(), 21, subscription(FIRST, **ended))
    account = notify(see(account, 31, subscription(FIRST, **ended)), 41)
    owing = subscription(FIRST, invoice(1, OPEN, period_end=30, due=42), **ended)

    account = see(account, 43, owing)

    assert account.facts.unpaid_at is None
    assert status(account, 43) is Status.RESTRICTED
    assert status(see(account, 44, owing), 44) is Status.SUSPENDED


def test_an_assigned_plan_clears_the_stop_and_holds_against_the_older_subscription() -> None:
    account, owing = suspended_for_debt()
    assigned = assign_plan(account, "enterprise@3", day(60))

    assert status(assigned, 60) is Status.ACTIVE
    assert assigned.facts.stopped_at is None
    again = see(assigned, 61, owing)
    assert again.facts == assigned.facts
    assert again.plan_version_id == "enterprise@3"
    new = subscription(
        invoice(0, PAID, first=True, period_end=100, settled=70, subscription="sub_b"),
        name="sub_b",
        created=70,
    )
    replaced = see(again, 71, owing, new)
    assert replaced.provider_subscription_id == "sub_b"
    ended = new.model_copy(update={"ended_at": day(80), "end_reason": SubscriptionEnd.OTHER})
    assert see(replaced, 81, owing, ended).provider_subscription_id == "sub_b"


def test_an_internal_plan_has_no_stop() -> None:
    account = open_account(TENANT, EnforcementMode.AUDIT, day(0))

    assert account.plan_version_id == "grandfathered@1"
    assert stop_schedule(account.facts) is None
    assert reconcile(account, None, day(4000)) == account
    assert status(account, 4000) is Status.ACTIVE


def test_older_or_incomplete_or_foreign_evidence_changes_nothing() -> None:
    account = see(subscribed(), 30, subscription(FIRST, failed()))

    assert reconcile(account, evidence(29, subscription(FIRST)), day(31)) == account
    assert reconcile(account, evidence(90), day(90)) == account
    foreign = ProviderEvidence(provider_customer_id="cus_2", retrieved_at=day(31), subscriptions=())
    with pytest.raises(ConflictError):
        reconcile(account, foreign, day(31))


def test_a_yearly_subscription_in_another_currency_keeps_its_terms() -> None:
    yearly = subscription(invoice(0, PAID, first=True, period_end=365, settled=0)).model_copy(
        update={"interval": BillingInterval.YEAR, "currency": BillingCurrency.USD}
    )
    ended = yearly.model_copy(update={"ended_at": day(20), "end_reason": SubscriptionEnd.OTHER})

    account = see(see(trial_account(), 0, yearly), 21, ended)

    assert account.billing_interval is BillingInterval.YEAR
    assert account.billing_currency is BillingCurrency.USD
    assert status(account, 364) is Status.ACTIVE
    assert status(account, 365) is Status.RESTRICTED


def test_the_snapshot_version_moves_only_with_the_plan_or_the_facts() -> None:
    account = subscribed()
    first = project_snapshot(account, None, day(0))
    same = project_snapshot(see(account, 5, subscription(FIRST)), first, day(5))
    owing = project_snapshot(see(account, 30, subscription(FIRST, failed())), first, day(30))

    assert first.snapshot_version == 1
    assert same is first
    assert owing.snapshot_version == 2


ALLOWED_FIELDS = {
    BillingAccount: {
        "tenant_id",
        "plan_version_id",
        "provider_customer_id",
        "provider_subscription_id",
        "provider_price_id",
        "billing_interval",
        "billing_currency",
        "facts",
        "reconciled_at",
        "created_at",
        "updated_at",
        "version",
        "schema_version",
    },
    EntitlementSnapshot: {
        "tenant_id",
        "snapshot_version",
        "plan_version_id",
        "facts",
        "updated_at",
        "schema_version",
    },
    BillingFacts: {
        "basis",
        "trial_started_at",
        "plan_assigned_at",
        "subscribed_at",
        "last_payment_at",
        "paid_through",
        "ended_at",
        "end_reason",
        "unpaid_at",
        "settled_at",
        "notice_at",
        "stopped_at",
        "stop_kind",
    },
    ExternalProviderEventReceipt: {
        "provider",
        "event_id",
        "event_type",
        "tenant_id",
        "provider_customer_id",
        "provider_subscription_id",
        "status",
        "reconciliation_version",
        "received_at",
        "expires_at",
        "error_code",
    },
}


@pytest.mark.parametrize("model", ALLOWED_FIELDS, ids=lambda model: model.__name__)
def test_a_persisted_record_is_a_closed_list_of_fields(model: type) -> None:
    assert set(model.model_fields) == ALLOWED_FIELDS[model]
    assert model.model_config["extra"] == "forbid"


@pytest.mark.parametrize("extra", ["email", "invoice", "payment_method", "raw_event", "limits"])
def test_an_account_rejects_every_other_field(extra: str) -> None:
    with pytest.raises(ValidationError):
        BillingAccount.model_validate({**subscribed().model_dump(), extra: "x"})


@pytest.mark.parametrize(
    "facts",
    [
        {"basis": "trial"},
        {"basis": "internal"},
        {"basis": "subscription", "subscribed_at": day(0)},
        {"basis": "trial", "trial_started_at": day(0), "unpaid_at": day(1)},
        {"basis": "trial", "trial_started_at": day(0), "stopped_at": day(1)},
        {"basis": "internal", "plan_assigned_at": day(0), "ended_at": day(1)},
        {"basis": "trial", "trial_started_at": day(0).replace(tzinfo=None)},
        {"basis": "trial", "trial_started_at": day(0).replace(year=9500)},
    ],
)
def test_contradictory_facts_are_rejected(facts: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        BillingFacts.model_validate(facts)


@pytest.mark.parametrize(
    "build",
    [
        lambda: invoice(1, OPEN, period_end=1, settled=1),
        lambda: invoice(1, PAID, period_end=1),
        lambda: invoice(1, VOID, settling=True, period_end=1, settled=1),
        lambda: subscription(FIRST, ended=3),
        lambda: subscription(FIRST, invoice(1, PAID, first=True, period_end=1, settled=1)),
        lambda: subscription(failed(), failed()),
        lambda: evidence(1, subscription(FIRST), subscription(FIRST)),
    ],
)
def test_contradictory_provider_facts_are_rejected(build: Callable[[], object]) -> None:
    with pytest.raises(ValidationError):
        build()


def test_a_new_tenant_starts_with_initialized_counters_at_zero() -> None:
    counters = new_usage_counters(TENANT)

    assert [counter.dimension.value for counter in counters] == [
        "sites",
        "devices",
        "components",
        "connector_accounts",
        "active_alert_rules",
    ]
    assert {(counter.used, counter.initialized) for counter in counters} == {(0, True)}


def test_every_change_advances_the_version_and_only_a_recount_initializes() -> None:
    sites = QuotaDimension.SITES
    released = change_usage(None, TENANT, sites, -1)
    replaced = change_usage(released, TENANT, sites, 0)

    assert (released.used, released.version, released.initialized) == (-1, 1, False)
    assert (replaced.used, replaced.version, replaced.initialized) == (-1, 2, False)
    with pytest.raises(ConflictError):
        recount_usage(replaced, TENANT, sites, read_version=1, counted=4)
    counted = recount_usage(replaced, TENANT, sites, read_version=2, counted=4)
    assert (counted.used, counted.initialized) == (4, True)


@pytest.mark.parametrize(
    "dimension", [QuotaDimension.ASSETS, QuotaDimension.NOTIFICATION_DESTINATIONS]
)
def test_an_uncounted_dimension_has_no_tenant_counter(dimension: QuotaDimension) -> None:
    with pytest.raises(ValidationError):
        UsageCounter(tenant_id=TENANT, dimension=dimension, used=0, initialized=True, version=1)


@pytest.mark.parametrize("kind", StopKind)
def test_a_recorded_stop_ignores_the_clock_of_the_reader(kind: StopKind) -> None:
    facts = BillingFacts(
        basis=BillingBasis.TRIAL, trial_started_at=day(0), stopped_at=day(28), stop_kind=kind
    )

    assert effective_status(facts, day(28) - timedelta(seconds=5)).value == kind.value


def see_and_notify(
    account: BillingAccount, at: float, *subscriptions: SubscriptionFacts
) -> BillingAccount:
    account = see(account, at, *subscriptions)
    return notify(account, at) if notice_is_due(account.facts, day(at)) else account


def old_debt(state: InvoiceState = OPEN, settled: float | None = None) -> InvoiceFacts:
    return invoice(1, state, failed=True, period_end=60, due=30, settled=settled)


def newer_subscription(*, ended: bool, reason: SubscriptionEnd) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=80, settled=50, subscription="sub_b")
    if ended:
        return subscription(first, name="sub_b", created=50, ended=70, reason=reason)
    return subscription(first, name="sub_b", created=50)


def replaced_debt_history() -> BillingAccount:
    account = see_and_notify(subscribed(), 31, subscription(FIRST, old_debt()))
    account = see_and_notify(account, 38, subscription(FIRST, old_debt()))
    account = see_and_notify(account, 40, unpaid_end(40, old_debt()))
    live = newer_subscription(ended=False, reason=SubscriptionEnd.CUSTOMER)
    return see_and_notify(account, 51, unpaid_end(40, old_debt()), live)


@pytest.mark.parametrize(
    ("passes", "settlement"),
    [
        pytest.param((70, 75, 81, 90), old_debt(PAID, 90), id="paid-after-the-stop"),
        pytest.param((60, 75, 81), old_debt(VOID, 72), id="voided-before-the-end-was-seen"),
        pytest.param((70, 75, 81), old_debt(), id="left-open"),
        pytest.param((70, 75, 81, 85), old_debt(VOID, 85), id="voided-after-the-end-was-seen"),
    ],
)
def test_the_old_debt_of_a_replaced_subscription_never_reopens_a_later_cancellation(
    passes: tuple[float, ...], settlement: InvoiceFacts
) -> None:
    account = replaced_debt_history()

    for at in (*passes, 101, 104, 110):
        settled = settlement.settled_at is not None and day(at) >= settlement.settled_at
        newer = newer_subscription(ended=at >= 70, reason=SubscriptionEnd.CUSTOMER)
        old = unpaid_end(40, settlement if settled else old_debt())
        account = see_and_notify(account, at, old, newer)

    assert account.facts.settled_at is None
    assert account.facts.stop_kind is StopKind.CANCELED
    assert account.facts.stopped_at == day(81)
    assert status(account, 110) is Status.CANCELED


def test_paying_a_replaced_debt_clears_a_later_stop_which_is_recorded_again() -> None:
    account = replaced_debt_history()
    newer = newer_subscription(ended=True, reason=SubscriptionEnd.OTHER)
    owing = unpaid_end(40, old_debt())
    for at in (75, 80, 81, 92, 95):
        account = see_and_notify(account, at, owing, newer)
    assert status(account, 95) is Status.SUSPENDED
    paid = unpaid_end(40, old_debt(PAID, 96))

    account = see(account, 96, paid, newer)

    assert account.facts.stopped_at is None
    assert account.facts.settled_at is None
    assert status(account, 96) is Status.RESTRICTED
    account = see(notify(account, 96), 100, paid, newer)
    assert account.facts.stopped_at == day(100)
    assert status(account, 100) is Status.SUSPENDED


def test_a_debt_of_a_subscription_that_ended_after_the_newer_first_payment_counts() -> None:
    live = newer_subscription(ended=False, reason=SubscriptionEnd.CUSTOMER)
    newer = newer_subscription(ended=True, reason=SubscriptionEnd.CUSTOMER)
    owing = subscription(FIRST, old_debt())
    account = see_and_notify(subscribed(), 31, owing)
    account = see_and_notify(account, 38, owing)
    account = see_and_notify(account, 51, owing, live)
    account = see_and_notify(account, 70, owing, newer)
    account = see_and_notify(account, 72, unpaid_end(72, old_debt()), newer)

    account = see(account, 85, unpaid_end(72, old_debt(PAID, 85)), newer)

    assert account.facts.settled_at == day(85)
    assert status(account, 85) is Status.RESTRICTED


def test_an_ended_subscription_without_debt_keeps_its_paid_period_after_a_newer_one() -> None:
    longer = subscription(
        invoice(0, PAID, first=True, period_end=60, settled=0),
        ended=5,
        reason=SubscriptionEnd.CUSTOMER,
    )
    newer = subscription(
        invoice(0, PAID, first=True, period_end=40, settled=10, subscription="sub_b"),
        name="sub_b",
        created=10,
        ended=12,
        reason=SubscriptionEnd.OTHER,
    )

    account = see(trial_account(), 45, longer, newer)

    assert status(account, 45) is Status.ACTIVE
    assert account.facts.paid_through == day(60)


def test_a_new_payment_is_not_swallowed_by_a_canceled_stop_that_would_not_repeat() -> None:
    first = invoice(0, PAID, first=True, period_end=25, settled=0, subscription="sub_b")
    pending = invoice(1, OPEN, period_end=45, subscription="sub_b")
    paid = invoice(1, PAID, period_end=45, settled=40, subscription="sub_b")
    other = {"name": "sub_b", "created": 1, "ended": 10, "reason": SubscriptionEnd.OTHER}
    canceled = subscription(FIRST, ended=30, reason=SubscriptionEnd.CUSTOMER)
    account = see(
        trial_account(), 1, subscription(FIRST), subscription(first, name="sub_b", created=1)
    )
    account = see(account, 31, canceled, subscription(first, pending, **other))
    assert status(account, 31) is Status.CANCELED

    account = see(account, 60, canceled, subscription(first, paid, **other))

    assert account.facts.stopped_at is None
    assert status(account, 60) is Status.RESTRICTED


def canceled_at_day_31() -> BillingAccount:
    account = see(subscribed(), 31, canceled_with())
    assert account.facts.stopped_at == day(31)
    assert status(account, 31) is Status.CANCELED
    return account


def canceled_with(*invoices: InvoiceFacts) -> SubscriptionFacts:
    return subscription(FIRST, *invoices, ended=30, reason=SubscriptionEnd.CUSTOMER)


OTHER_FAILED = invoice(2, OPEN, failed=True, period_end=50)
OTHER_VOIDED = invoice(2, VOID, failed=True, period_end=50, settled=42)
ONE_PAID = invoice(1, PAID, period_end=45, settled=40)


@pytest.mark.parametrize(
    "passes",
    [
        pytest.param(
            [(41, (ONE_PAID, OTHER_FAILED)), (42, (ONE_PAID, OTHER_VOIDED))], id="paid-then-voided"
        ),
        pytest.param([(42, (ONE_PAID, OTHER_VOIDED))], id="one-pass"),
    ],
)
def test_a_payment_and_a_void_after_a_cancellation_restore_the_tenant(
    passes: list[tuple[float, tuple[InvoiceFacts, ...]]],
) -> None:
    account = canceled_at_day_31()

    for at, invoices in passes:
        account = see(account, at, canceled_with(*invoices))

    assert account.facts.stopped_at is None
    assert status(account, 42) is Status.ACTIVE


def test_a_void_without_a_payment_keeps_the_cancellation() -> None:
    account = see(canceled_at_day_31(), 41, canceled_with(OTHER_FAILED))

    account = see(account, 42, canceled_with(OTHER_VOIDED))

    assert account.facts.stopped_at == day(31)
    assert status(account, 42) is Status.CANCELED


LATE_PAID = invoice(1, PAID, period_end=60, settled=50)
LATE_FAILED = invoice(2, OPEN, failed=True, period_end=60)
LATE_VOIDED = invoice(2, VOID, failed=True, period_end=60, settled=52)


@pytest.mark.parametrize(
    "passes",
    [
        pytest.param(
            [(51, (LATE_PAID, LATE_FAILED)), (53, (LATE_PAID, LATE_VOIDED))], id="paid-then-voided"
        ),
        pytest.param([(53, (LATE_PAID, LATE_VOIDED))], id="one-pass"),
        pytest.param(
            [
                (52, (invoice(1, OPEN, failed=True, period_end=60), LATE_VOIDED)),
                (53, (LATE_PAID, LATE_VOIDED)),
            ],
            id="voided-then-paid",
        ),
    ],
)
def test_a_stop_without_an_unpaid_date_is_cleared_in_any_order_of_payment_and_void(
    passes: list[tuple[float, tuple[InvoiceFacts, ...]]],
) -> None:
    def ended(*invoices: InvoiceFacts) -> SubscriptionFacts:
        return subscription(FIRST, *invoices, ended=20, reason=SubscriptionEnd.OTHER)

    account = see(subscribed(), 21, ended())
    account = see(notify(see(account, 41, ended()), 41), 45, ended())
    assert status(account, 45) is Status.SUSPENDED
    assert account.facts.unpaid_at is None

    for at, invoices in passes:
        account = see(account, at, ended(*invoices))

    assert account.facts.stopped_at is None
    assert status(account, 53) is Status.ACTIVE


@pytest.mark.parametrize(
    "beside_it",
    [
        pytest.param((), id="alone"),
        pytest.param((left(30),), id="beside-an-older-one-without-debt"),
    ],
)
def test_the_newest_subscription_is_never_replaced_by_its_own_first_payment(
    beside_it: tuple[SubscriptionFacts, ...],
) -> None:
    first = invoice(0, PAID, first=True, failed=True, period_end=40, settled=20)
    late = subscription(first, ended=10, reason=SubscriptionEnd.CUSTOMER)
    account = trial_account()

    for at in (21, 30, 39, 41):
        account = see_and_notify(account, at, late, *beside_it)

    assert account.facts.settled_at == day(21)
    assert account.facts.stopped_at is None
    assert status(account, 41) is Status.RESTRICTED
    for at in (45, 50, 55, 60):
        account = see_and_notify(account, at, late, *beside_it)
    assert account.facts.notice_at is not None
    assert account.facts.stopped_at == day(60)
    assert status(account, 60) is Status.SUSPENDED


def left_without_debt(at: float) -> SubscriptionFacts:
    first = invoice(0, PAID, first=True, period_end=30, settled=0, subscription="sub_b")
    if at < 5:
        return subscription(first, name="sub_b")
    return subscription(first, name="sub_b", ended=5, reason=SubscriptionEnd.CUSTOMER)


def paid_late_after_it_ended(at: float) -> SubscriptionFacts:
    if at < 20:
        invoices = (invoice(0, OPEN, first=True, period_end=40),)
    else:
        invoices = (
            invoice(0, PAID, first=True, period_end=40, settled=20),
            invoice(1, OPEN, failed=True, period_end=40),
        )
    if at < 10:
        return subscription(*invoices)
    return subscription(*invoices, ended=10, reason=SubscriptionEnd.CUSTOMER)


def daily(
    first_pass: int, *histories: Callable[[float], SubscriptionFacts]
) -> tuple[BillingAccount, dict[int, BillingStatus]]:
    account = trial_account()
    steps: dict[int, BillingStatus] = {}
    for at in range(first_pass, 61):
        account = see_and_notify(account, at, *[history(at) for history in histories])
        steps[at] = status(account, at)
    return account, steps


@pytest.mark.parametrize("first_pass", [2, 25])
def test_a_first_payment_after_the_end_does_not_replace_the_debt_of_its_own_subscription(
    first_pass: int,
) -> None:
    account, steps = daily(first_pass, left_without_debt, paid_late_after_it_ended)

    assert steps == {
        **dict.fromkeys(range(first_pass, 30), Status.ACTIVE),
        **dict.fromkeys(range(30, 37), Status.GRACE),
        **dict.fromkeys(range(37, 51), Status.RESTRICTED),
        **dict.fromkeys(range(51, 61), Status.SUSPENDED),
    }
    assert account.facts.unpaid_at == day(30)
    assert account.facts.notice_at == day(48)
    assert account.facts.stopped_at == day(51)
    assert account.facts.stop_kind is StopKind.SUSPENDED

    alone, alone_steps = daily(30, paid_late_after_it_ended)

    assert alone_steps == {at: step for at, step in steps.items() if at >= 30}
    assert alone.facts == account.facts
