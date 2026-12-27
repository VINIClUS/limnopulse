import asyncio
from datetime import datetime, timedelta
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingStatus,
    EnforcementMode,
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    SubscriptionFacts,
    assign_plan,
    effective_status,
    open_account,
    reconcile,
)
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.billing_notices import DueNotice, NoticeStep
from limnopulse_workers import billing
from limnopulse_workers.services import billing_reconciler
from limnopulse_workers.services.billing_outcomes import (
    EvidenceExpired,
    EvidenceUnavailable,
    TenantResult,
)
from limnopulse_workers.services.billing_reconciler import (
    EVIDENCE_MAX_AGE,
    SAVE_ALLOWANCE,
    account_transition,
    audited_objects,
    evidence_is_fresh,
)
from tests.support.billing_notice_stages import IssuingNotices
from tests.support.billing_strategies import (
    CUSTOMER,
    DAY_ZERO,
    TENANT,
    day,
    evidence,
    histories,
    invoice,
    subscription,
    trial_account,
)
from tests.support.billing_worker_world import BillingWorkerWorld

FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1)
FAILED = invoice(1, failed=True, period_end=60, due=30)
PAID = invoice(1, InvoiceState.PAID, period_end=60, due=30, settled=33)


def live(*invoices: object) -> SubscriptionFacts:
    return subscription(FIRST, *invoices)  # type: ignore[arg-type]


CANCELED = subscription(FIRST, ended=10, reason=SubscriptionEnd.CUSTOMER)


async def reconcile_on(world: BillingWorkerWorld, number: float) -> TenantResult:
    world.at_day(number)
    return (await world.reconciler().reconcile_tenant(TENANT)).result


@pytest.mark.asyncio
async def test_a_first_payment_becomes_facts_a_snapshot_and_one_audit() -> None:
    world = BillingWorkerWorld(live())

    assert await reconcile_on(world, 2) is TenantResult.SAVED

    assert world.account.plan_version_id == "farm@1"
    assert world.account.reconciled_at == day(2)
    assert world.store.snapshots[TENANT].facts == world.account.facts
    assert world.store.snapshots[TENANT].snapshot_version == 2
    assert world.audits() == [("billing.status_changed", "trial", "active")]
    (event,) = world.store.audits.values()
    assert event.provider_evidence == (CUSTOMER, "sub_a")
    assert event.source == "billing_worker.pass"


@pytest.mark.asyncio
async def test_a_second_pass_on_the_same_objects_moves_only_the_reconciliation() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    facts = world.account.facts

    assert await reconcile_on(world, 3) is TenantResult.SAVED

    assert (world.account.facts, world.account.reconciled_at) == (facts, day(3))
    assert world.store.snapshots[TENANT].snapshot_version == 2
    assert len(world.audits()) == 1


@pytest.mark.asyncio
async def test_a_plan_that_changes_under_the_same_status_names_both_plans() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    world.show(subscription(FIRST, plan="pro@1"))

    await reconcile_on(world, 3)

    assert world.audits()[-1] == ("billing.plan_changed", "farm@1", "pro@1")


@pytest.mark.asyncio
async def test_a_debt_starts_the_grace_at_the_retrieval_and_names_the_invoice() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    world.show(live(FAILED))

    await reconcile_on(world, 31)

    assert world.account.facts.unpaid_at == day(31)
    assert world.audits()[-1] == ("billing.status_changed", "active", "grace")
    assert list(world.store.audits.values())[-1].provider_evidence[-1] == FAILED.invoice_id


@pytest.mark.asyncio
async def test_objects_older_than_the_bound_are_retrieved_again_before_the_write() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    world.show(live(FAILED))
    delays = [timedelta(minutes=6), timedelta(0)]

    def delay() -> None:
        world.provider.now += delays.pop(0)

    world.probe.after = delay
    world.probe.calls = 0

    await reconcile_on(world, 31)

    assert world.probe.calls == 2
    assert world.account.facts.unpaid_at == day(31) + timedelta(minutes=6)
    assert world.account.reconciled_at == world.account.facts.unpaid_at


@pytest.mark.asyncio
async def test_objects_that_are_always_too_old_are_never_written() -> None:
    world = BillingWorkerWorld(live())
    world.probe.after = lambda: world.advance(minutes=6)
    before = world.account

    with pytest.raises(EvidenceExpired):
        await reconcile_on(world, 2)

    assert world.probe.calls == billing_reconciler.RECONCILE_ATTEMPTS
    assert world.account == before
    assert world.audits() == []


@given(st.timedeltas(timedelta(0), timedelta(hours=1)))
def test_fresh_evidence_leaves_the_allowance_of_the_save(age: timedelta) -> None:
    fresh = evidence_is_fresh(evidence(1), day(1) + age)

    assert fresh is (age + SAVE_ALLOWANCE <= EVIDENCE_MAX_AGE)
    assert evidence_is_fresh(None, day(1) + age)


def test_the_save_ends_within_its_allowance() -> None:
    request = billing._DYNAMODB_TOTAL_ATTEMPTS * (
        billing._CONNECT_TIMEOUT_SECONDS + billing._DYNAMODB_READ_TIMEOUT_SECONDS
    )
    assert billing_reconciler.SAVE_TIMEOUT_SECONDS + request < SAVE_ALLOWANCE.total_seconds()


@pytest.mark.asyncio
async def test_a_save_that_hangs_is_given_up(monkeypatch: pytest.MonkeyPatch) -> None:
    world = BillingWorkerWorld(live())
    monkeypatch.setattr(billing_reconciler, "SAVE_TIMEOUT_SECONDS", 0.01)

    async def hang(*_: object, **__: object) -> BillingAccount:
        await asyncio.sleep(60)
        raise AssertionError("unreachable")

    monkeypatch.setattr(world.store, "save_billing_account", hang)

    with pytest.raises(TimeoutError):
        await reconcile_on(world, 2)


@pytest.mark.asyncio
async def test_a_lost_race_reads_and_retrieves_again() -> None:
    world = BillingWorkerWorld(live())
    raced: list[int] = []

    def assign_during_the_retrieval() -> None:
        if not raced:
            raced.append(1)
            assigned = assign_plan(world.account, "business@1", world.now)
            world.store.accounts[TENANT] = assigned.model_copy(update={"version": 2})

    world.probe.before = assign_during_the_retrieval

    await reconcile_on(world, 2)

    assert world.probe.calls == 2
    assert (world.account.plan_version_id, world.account.version) == ("business@1", 3)


@pytest.mark.asyncio
async def test_an_account_that_always_changes_is_given_up_after_a_bounded_number() -> None:
    world = BillingWorkerWorld(live())

    def move_the_version() -> None:
        moved = world.account.version + 1
        world.store.accounts[TENANT] = world.account.model_copy(update={"version": moved})

    world.probe.before = move_the_version

    with pytest.raises(ConflictError):
        await reconcile_on(world, 2)

    assert world.probe.calls == billing_reconciler.RECONCILE_ATTEMPTS
    assert world.audits() == []


@pytest.mark.asyncio
async def test_a_cancellation_of_the_customer_stops_without_a_notice() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    world.show(CANCELED)

    await reconcile_on(world, 29)
    assert world.account.facts.stopped_at is None
    await reconcile_on(world, 31)

    assert world.account.facts.stop_kind is StopKind.CANCELED
    assert world.audits()[-1] == ("billing.stop_recorded", "active", "canceled")
    assert world.metrics.labelled("billing_stops_recorded_total", "kind") == ["canceled"]


@pytest.mark.asyncio
async def test_no_notice_means_no_stop_in_audit_mode() -> None:
    indebted = BillingWorkerWorld(live())
    await reconcile_on(indebted, 2)
    indebted.show(live(FAILED))
    unpaid = BillingWorkerWorld(account=trial_account(customer=None), with_provider=False)

    for number in range(31, 400, 7):
        for world in (indebted, unpaid):
            await reconcile_on(world, number)
            assert world.account.facts.notice_at is None
            assert world.account.facts.stopped_at is None

    assert effective_status(indebted.account.facts, indebted.now) is BillingStatus.RESTRICTED
    assert effective_status(unpaid.account.facts, unpaid.now) is BillingStatus.RESTRICTED


@pytest.mark.asyncio
async def test_a_trial_without_a_customer_is_noticed_and_then_stopped() -> None:
    notices = IssuingNotices()
    world = BillingWorkerWorld(
        account=trial_account(customer=None), notices=notices, with_provider=False
    )

    await reconcile_on(world, 24)
    assert notices.issued == []
    await reconcile_on(world, 26)
    assert notices.issued == [
        (TENANT, DueNotice(NoticeStep.STOP_DUE, day(28), day(29), day(29)))
    ]
    assert world.account.facts.notice_at == day(26)
    await reconcile_on(world, 28)
    assert world.account.facts.stopped_at is None
    await reconcile_on(world, 29)

    assert world.account.facts.stopped_at == day(29)
    assert len(notices.issued) == 1
    assert world.audits() == [
        ("billing.status_changed", "trial", "restricted"),
        ("billing.notice_recorded", "restricted", "restricted"),
        ("billing.stop_recorded", "restricted", "suspended"),
    ]


@pytest.mark.asyncio
async def test_a_notice_that_was_not_issued_is_not_recorded() -> None:
    world = BillingWorkerWorld(
        account=trial_account(customer=None),
        notices=IssuingNotices(accepts=False),
        with_provider=False,
    )

    await reconcile_on(world, 60)

    assert world.account.facts.notice_at is None


@pytest.mark.asyncio
async def test_a_customer_without_a_provider_is_neither_noticed_nor_stopped() -> None:
    notices = IssuingNotices()
    world = BillingWorkerWorld(notices=notices, with_provider=False)

    assert await reconcile_on(world, 15) is TenantResult.SAVED
    assert await reconcile_on(world, 90) is TenantResult.UNCHANGED

    assert notices.issued == []
    assert world.account.facts == trial_account().facts
    assert world.audits() == [("billing.status_changed", "trial", "restricted")]


@pytest.mark.asyncio
async def test_a_payment_clears_the_stop_and_the_audit_says_so() -> None:
    world = BillingWorkerWorld(live(), notices=IssuingNotices())
    await reconcile_on(world, 2)
    world.show(live(FAILED))
    for number in (31, 50, 54):
        await reconcile_on(world, number)
    assert world.account.facts.stop_kind is StopKind.SUSPENDED
    world.show(live(PAID.model_copy(update={"settled_at": day(55)})))

    await reconcile_on(world, 56)

    assert world.account.facts.stopped_at is None
    assert world.audits()[-1] == ("billing.stop_cleared", "suspended", "active")


@pytest.mark.asyncio
async def test_a_payment_confirmed_before_the_retrieval_prevents_the_stop() -> None:
    world = BillingWorkerWorld(live(), notices=IssuingNotices())
    await reconcile_on(world, 2)
    world.show(live(FAILED))
    for number in (31, 50):
        await reconcile_on(world, number)
    world.show(live(PAID))

    await reconcile_on(world, 54)

    assert world.account.facts.stopped_at is None
    assert "billing.stop_recorded" not in [action for action, _, _ in world.audits()]


@pytest.mark.asyncio
async def test_evidence_without_the_recorded_subscription_changes_nothing() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    before = world.account
    world.show()

    assert await reconcile_on(world, 90) is TenantResult.SUBSCRIPTION_MISSING
    assert world.account == before


@pytest.mark.asyncio
async def test_a_missing_provider_customer_is_a_permanent_failure() -> None:
    world = BillingWorkerWorld(live())
    world.provider.customers.clear()
    before = world.account

    with pytest.raises(EvidenceUnavailable) as raised:
        await reconcile_on(world, 90)

    assert (raised.value.code, raised.value.retryable) == ("object_missing", False)
    assert world.account == before
    assert world.metrics.labelled("billing_provider_errors_total", "code") == ["object_missing"]


@pytest.mark.asyncio
async def test_a_second_live_subscription_is_reported() -> None:
    world = BillingWorkerWorld(live(), subscription(FIRST, name="sub_b"))

    await reconcile_on(world, 2)

    assert world.metrics.values("billing_duplicate_subscriptions_total") == [1]


@pytest.mark.asyncio
async def test_a_tenant_without_an_account_is_reported() -> None:
    world = BillingWorkerWorld()

    outcome = await world.reconciler().reconcile_tenant("tenant-unknown")

    assert outcome.result is TenantResult.NO_ACCOUNT


@pytest.mark.asyncio
async def test_a_grandfathered_tenant_is_left_alone() -> None:
    account = open_account(TENANT, EnforcementMode.AUDIT, DAY_ZERO)
    world = BillingWorkerWorld(account=account, with_provider=False)

    assert await reconcile_on(world, 900) is TenantResult.UNCHANGED
    assert world.account == account


@given(histories())
def test_every_change_of_the_account_has_an_audited_transition(seen: list[object]) -> None:
    account = trial_account()
    for found in seen:
        at = found.retrieved_at  # type: ignore[attr-defined]
        after = reconcile(account, found, at)  # type: ignore[arg-type]
        transition = account_transition(account, after, at)
        moved = (account.plan_version_id, account.facts) != (after.plan_version_id, after.facts)
        assert transition is not None or not moved
        stopped = after.facts.stopped_at not in (None, account.facts.stopped_at)
        named = transition is not None and transition.action == "billing.stop_recorded"
        assert named is stopped
        account = after


@given(histories(), st.none() | st.from_regex(r"evt_[a-zA-Z0-9]{1,24}", fullmatch=True))
def test_the_audited_objects_fit_in_an_audit_record(
    seen: list[ProviderEvidence], event_id: str | None
) -> None:
    limit = BillingAuditEvent.model_fields["provider_evidence"].metadata[0].max_length
    account = trial_account()
    for found in seen:
        account = reconcile(account, found, found.retrieved_at)
        named = audited_objects(account, found, event_id)
        known = {event_id, CUSTOMER, account.provider_subscription_id} | {
            item.invoice_id for held in found.subscriptions for item in held.invoices
        }
        assert len(named) <= limit
        assert CUSTOMER in named
        assert set(named) <= known


@pytest.mark.asyncio
async def test_an_assigned_plan_survives_the_reconciliation_of_its_old_subscription() -> None:
    world = BillingWorkerWorld(live())
    assert await reconcile_on(world, 2) is TenantResult.SAVED
    held = world.account
    world.store.add_account(
        assign_plan(held, "business@1", day(3)).model_copy(update={"version": held.version})
    )

    for number in (4, 5):
        assert await reconcile_on(world, number) is TenantResult.SAVED
        assert world.account.plan_version_id == "business@1"
        assert world.account.reconciled_at == day(number)


def test_no_evidence_older_than_five_minutes_is_ever_accepted() -> None:
    assert EVIDENCE_MAX_AGE == timedelta(minutes=5)


@pytest.mark.asyncio
async def test_a_change_of_facts_without_a_change_of_status_is_audited() -> None:
    world = BillingWorkerWorld(live())
    await reconcile_on(world, 2)
    world.show(live(invoice(1, InvoiceState.PAID, period_end=60, due=30, settled=30)))

    await reconcile_on(world, 31)

    assert world.account.facts.paid_through == day(60)
    assert world.audits()[-1] == ("billing.facts_changed", "active", "active")


@pytest.mark.asyncio
async def test_a_notice_is_recorded_with_its_acceptance_and_not_with_the_write() -> None:
    world = BillingWorkerWorld(live(), notices=IssuingNotices())
    await reconcile_on(world, 2)
    world.show(live(FAILED))
    await reconcile_on(world, 31)
    issue = world.notices.announce

    async def slowly(*args: Any, **options: Any) -> datetime | None:
        accepted_at = await issue(*args, **options)
        world.advance(minutes=3)
        return accepted_at

    world.notices.announce = slowly  # type: ignore[method-assign]

    await reconcile_on(world, 50)

    assert world.account.facts.notice_at == day(50)
    assert world.account.updated_at == day(50) + timedelta(minutes=3)
    assert world.audits()[-1] == ("billing.notice_recorded", "restricted", "restricted")
