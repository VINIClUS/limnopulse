import pytest

from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingStatus,
    InvoiceState,
    SubscriptionEnd,
    SubscriptionFacts,
    effective_status,
    reconcile,
    stop_schedule,
)
from tests.support.billing_strategies import day, evidence, invoice, subscription, trial_account

FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
OWED = invoice(1, InvoiceState.OPEN, failed=True, period_end=60)
SETTLED = invoice(1, InvoiceState.PAID, failed=True, period_end=60, settled=35)
OWED_AGAIN = invoice(2, InvoiceState.OPEN, failed=True, period_end=90)


def see(account: BillingAccount, at: float, *found: SubscriptionFacts) -> BillingAccount:
    return reconcile(account, evidence(at, *found), day(at))


def owing_since_30() -> BillingAccount:
    account = see(trial_account(), 0, subscription(FIRST))
    account = see(account, 30, subscription(FIRST, OWED))
    assert account.facts.unpaid_at == day(30)
    return account


def test_a_charge_that_fails_after_a_pass_cleared_the_debt_starts_a_whole_grace() -> None:
    account = see(owing_since_30(), 36, subscription(FIRST, SETTLED))
    assert account.facts.unpaid_at is None

    account = see(account, 38, subscription(FIRST, SETTLED, OWED_AGAIN))

    assert account.facts.unpaid_at == day(38)
    assert effective_status(account.facts, day(44.9)) is BillingStatus.GRACE
    assert effective_status(account.facts, day(45)) is BillingStatus.RESTRICTED


def test_a_failure_that_no_pass_separated_from_the_older_debt_continues_it() -> None:
    account = see(owing_since_30(), 38, subscription(FIRST, SETTLED, OWED_AGAIN))

    assert account.facts.unpaid_at == day(30)
    assert effective_status(account.facts, day(38)) is BillingStatus.RESTRICTED


def test_a_live_debt_decides_beside_an_ended_subscription_with_a_paid_year() -> None:
    year = invoice(0, InvoiceState.PAID, first=True, period_end=365, settled=5, subscription="b")
    ended = subscription(year, name="b", created=5, ended=10, reason=SubscriptionEnd.CUSTOMER)
    account = see(trial_account(), 0, subscription(FIRST))

    account = see(account, 30, subscription(FIRST, OWED), ended)

    schedule = stop_schedule(account.facts)
    assert account.provider_subscription_id == "sub_a"
    assert account.facts.unpaid_at == day(30)
    assert schedule is not None and schedule.needs_notice


@pytest.mark.parametrize("older", ["a", "b"])
def test_the_oldest_decides_when_every_live_subscription_owes_something(older: str) -> None:
    owing = []
    for name, created in (("a", 0 if older == "a" else 5), ("b", 5 if older == "a" else 0)):
        first = invoice(
            0,
            InvoiceState.PAID,
            first=True,
            period_end=created + 30,
            settled=created,
            subscription=name,
        )
        rest = invoice(
            1, InvoiceState.OPEN, failed=True, period_end=created + 60, subscription=name
        )
        owing.append(subscription(first, rest, name=name, created=created))

    account = see(trial_account(), 36, *owing)

    assert account.provider_subscription_id == older
    assert account.facts.unpaid_at == day(36)


def test_of_two_ended_subscriptions_the_longer_paid_period_beats_the_newer_payment() -> None:
    year = invoice(0, InvoiceState.PAID, first=True, period_end=365, settled=0, subscription="a")
    month = invoice(0, InvoiceState.PAID, first=True, period_end=35, settled=5, subscription="b")
    end = {"ended": 10, "reason": SubscriptionEnd.CUSTOMER}

    account = see(
        trial_account(),
        11,
        subscription(year, name="a", **end),
        subscription(month, name="b", created=5, **end),
    )

    assert account.provider_subscription_id == "a"


def test_a_new_first_payment_replaces_a_debt_that_was_recorded_after_it() -> None:
    first = invoice(0, InvoiceState.PAID, first=True, period_end=59, settled=29, subscription="b")
    pending = invoice(1, InvoiceState.OPEN, settling=True, period_end=89, due=30, subscription="b")
    newer = subscription(first, pending, name="b", created=29)

    account = see(owing_since_30(), 31, subscription(FIRST, OWED), newer)

    assert account.provider_subscription_id == "b"
    assert account.facts.unpaid_at is None
    assert effective_status(account.facts, day(31)) is BillingStatus.ACTIVE
