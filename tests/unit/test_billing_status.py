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
        FIRST, invoice(1, state, period_end=45, settled=49), ended=40, reason=reason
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
