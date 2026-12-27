from dataclasses import dataclass
from datetime import datetime, timedelta

from hypothesis import example, given
from hypothesis import strategies as st

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingAccount,
    BillingFacts,
    BillingStatus,
    EntitlementSnapshot,
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    SubscriptionFacts,
    effective_status,
    notice_is_due,
    project_snapshot,
    reconcile,
    record_notice,
    stop_schedule,
)
from tests.support.billing_strategies import (
    billing_facts,
    day,
    days,
    evidence,
    evidences,
    histories,
    invoice,
    subscription,
    trial_account,
)
from tests.support.billing_world import BillingWorld, Pass, Step

STEPS = {
    BillingStatus.TRIAL: 0,
    BillingStatus.ACTIVE: 0,
    BillingStatus.GRACE: 1,
    BillingStatus.RESTRICTED: 2,
    BillingStatus.SUSPENDED: 3,
    BillingStatus.CANCELED: 3,
}
STOPPED = {BillingStatus.SUSPENDED, BillingStatus.CANCELED}
PROVIDER_OPERATIONS = [
    "subscribe",
    "renew",
    "pay",
    "pay",
    "fail",
    "process",
    "void",
    "cancel",
    "terminate",
]


def _owed(owner: SubscriptionFacts, facts: BillingFacts, at: datetime) -> bool:
    paid_since = any(
        invoice.state is InvoiceState.PAID
        and invoice.settled_at is not None
        and facts.unpaid_at is not None
        and invoice.settled_at > facts.unpaid_at
        for invoice in owner.invoices
    )
    return owner.unpaid(at, owing=facts.unpaid_at is not None and not paid_since)


def _steps(operations: list[str]) -> st.SearchStrategy[list[Step]]:
    return st.lists(
        st.builds(Step, st.integers(0, 12), st.sampled_from(operations), st.integers(0, 5)),
        max_size=25,
    )


PREFIXES: tuple[tuple[Step, ...], ...] = (
    (),
    (
        Step(0, "subscribe", 0),
        Step(0, "pay", 0),
        Step(30, "renew", 0),
        Step(0, "fail", 0),
        Step(0, "reconcile", 0),
        Step(6, "renew", 0),
        Step(6, "reconcile", 0),
    ),
    (Step(0, "subscribe", 0), Step(0, "pay", 0), Step(0, "reconcile", 0)),
    (
        Step(0, "subscribe", 0),
        Step(0, "pay", 0),
        Step(30, "renew", 0),
        Step(6, "reconcile", 0),
    ),
    (
        Step(0, "subscribe", 0),
        Step(0, "pay", 0),
        Step(30, "renew", 0),
        Step(6, "reconcile", 0),
        Step(18, "notify", 0),
        Step(3, "reconcile", 0),
    ),
)


def _history(prefix: tuple[Step, ...], steps: list[Step], attentive: bool) -> list[Step]:
    if not attentive:
        return [*prefix, *steps]
    return [*prefix, *(each for step in steps for each in (step, Step(0, "reconcile", 0)))]


WORLDS = st.builds(
    _history,
    st.sampled_from(PREFIXES),
    _steps([*PROVIDER_OPERATIONS, "assign", "reconcile", "reconcile", "notify", "notify"]),
    st.booleans(),
)


FAILED_RENEWAL = (
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(30, "renew", 0),
    Step(0, "fail", 0),
    Step(0, "reconcile", 0),
)
PAID_AFTER_A_SECOND_RENEWAL = (*FAILED_RENEWAL, Step(6, "renew", 0), Step(6, "pay", 0))
DEBT_PREFIXES: tuple[tuple[Step, ...], ...] = (
    FAILED_RENEWAL,
    PAID_AFTER_A_SECOND_RENEWAL,
    (*PAID_AFTER_A_SECOND_RENEWAL, Step(0, "reconcile", 0), Step(0, "process", 0)),
    (*PAID_AFTER_A_SECOND_RENEWAL, Step(0, "process", 0)),
)


@st.composite
def _two_runs(draw: st.DrawFn) -> tuple[BillingWorld, BillingWorld]:
    operations = [*PROVIDER_OPERATIONS, "reconcile", "reconcile", "reconcile"]
    suffix = st.lists(
        st.builds(Step, st.integers(0, 12), st.sampled_from(operations), st.integers(0, 5)),
        max_size=8,
    )
    complete, partial = BillingWorld(), BillingWorld()
    recorded = False
    for step in [*draw(st.sampled_from(DEBT_PREFIXES)), *draw(suffix)]:
        complete.run([step])
        if recorded and step.operation == "reconcile" and draw(st.booleans()):
            partial.clock += step.wait
        else:
            partial.run([step])
        recorded = recorded or complete.account.facts.unpaid_at is not None
    last = Step(draw(st.integers(0, 12)), "reconcile", 0)
    complete.run([last])
    partial.run([last])
    return complete, partial


def _debt_opened_at(world: BillingWorld) -> datetime | None:
    opened, subscribed_at = None, None
    for seen in world.passes:
        facts = seen.after.facts
        if facts.unpaid_at is None:
            opened = None
        elif opened is None or facts.subscribed_at != subscribed_at:
            opened = facts.unpaid_at
        subscribed_at = facts.subscribed_at
    return opened


ENDED_DEBT_BESIDE_A_CLEAN_SUBSCRIPTION = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(5, "cancel", 1),
    Step(20, "renew", 0),
    Step(0, "fail", 0),
    Step(0, "reconcile", 0),
    Step(1, "terminate", 0),
]


def _keeps_an_ended_debt(account: BillingAccount, seen: ProviderEvidence) -> bool:
    paid = [owner for owner in seen.subscriptions if owner.first_paid_at is not None]
    subscribed_at = account.facts.subscribed_at
    if subscribed_at is None or any(
        owner.live or owner.first_paid_at > subscribed_at for owner in paid
    ):
        return False
    return any(
        owner.subscription_id == account.provider_subscription_id
        and _owed(owner, account.facts, seen.retrieved_at)
        for owner in paid
    )


DEBT_AND_A_PAYMENT_IN_PROCESS_ON_TWO_LIVE_SUBSCRIPTIONS = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(20, "renew", 0),
    Step(0, "renew", 1),
    Step(0, "fail", 0),
    Step(6, "reconcile", 0),
    Step(0, "process", 0),
    Step(0, "process", 1),
]


IN_PROCESS_ON_ANOTHER_SUBSCRIPTION_AFTER_THE_RESTRICTION = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(0, "renew", 1),
    Step(0, "cancel", 1),
    Step(30, "terminate", 0),
    Step(0, "reconcile", 0),
    Step(10, "reconcile", 0),
    Step(0, "process", 0),
    Step(3, "reconcile", 0),
]
DEBT_PAID_AT_THE_INSTANT_OF_THE_END = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(30, "renew", 0),
    Step(3, "renew", 1),
    Step(0, "pay", 1),
    Step(0, "cancel", 1),
    Step(5, "terminate", 0),
    Step(0, "reconcile", 0),
    Step(0, "pay", 0),
    Step(30, "reconcile", 0),
]
A_SECOND_SUBSCRIPTION_STAYS_RECORDED_AFTER_BOTH_CANCELLATIONS = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(20, "renew", 0),
    Step(0, "fail", 0),
    Step(0, "reconcile", 0),
    Step(0, "renew", 1),
    Step(0, "reconcile", 0),
    Step(5, "subscribe", 0),
    Step(0, "reconcile", 0),
    Step(0, "cancel", 0),
    Step(0, "reconcile", 0),
    Step(0, "cancel", 1),
    Step(0, "reconcile", 0),
]


TWO_SUBSCRIPTIONS_WITH_A_RECORDED_DEBT = (
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(25, "renew", 0),
    Step(0, "renew", 1),
    Step(7, "reconcile", 0),
)
A_DEBT_THAT_MOVES_TO_A_CHARGE_IN_PROCESS_ON_THE_OLDER_SUBSCRIPTION = [
    *TWO_SUBSCRIPTIONS_WITH_A_RECORDED_DEBT,
    Step(0, "pay", 1),
    Step(0, "process", 0),
    Step(1, "reconcile", 0),
]
SEVERAL_SUBSCRIPTIONS = st.builds(
    lambda steps: [*TWO_SUBSCRIPTIONS_WITH_A_RECORDED_DEBT, *steps, Step(1, "reconcile", 0)],
    st.lists(
        st.builds(
            Step,
            st.integers(0, 6),
            st.sampled_from(["pay", "process", "fail", "renew", "cancel", "reconcile"]),
            st.integers(0, 1),
        ),
        max_size=6,
    ),
)


A_DEBT_OF_AN_ENDED_SUBSCRIPTION_BESIDE_A_RESTRICTED_ONE = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(5, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(0, "renew", 1),
    Step(11, "terminate", 1),
    Step(0, "terminate", 0),
    Step(0, "reconcile", 0),
    Step(12, "reconcile", 0),
    Step(3, "reconcile", 0),
]


def _replaced(account: BillingAccount, seen: ProviderEvidence) -> bool:
    subscribed_at = account.facts.subscribed_at
    return subscribed_at is not None and any(
        owner.first_paid_at is not None and owner.first_paid_at > subscribed_at
        for owner in seen.subscriptions
    )


def _recorded_facts(account: BillingAccount, seen: ProviderEvidence) -> BillingFacts:
    if _replaced(account, seen):
        return account.facts.model_copy(update={"unpaid_at": None})
    return account.facts


DEBT_VOIDED_AFTER_THE_END_BESIDE_A_CANCELED_SUBSCRIPTION = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(0, "cancel", 1),
    Step(0, "renew", 0),
    Step(0, "terminate", 0),
    Step(9, "reconcile", 0),
    Step(1, "void", 0),
    Step(20, "reconcile", 0),
]


PAID_AFTER_THE_STOP_BESIDE_A_LONGER_SUBSCRIPTION = [
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "subscribe", 0),
    Step(0, "pay", 0),
    Step(0, "reconcile", 0),
    Step(30, "renew", 0),
    Step(2, "renew", 1),
    Step(0, "pay", 1),
    Step(0, "cancel", 1),
    Step(0, "fail", 0),
    Step(0, "reconcile", 0),
    Step(0, "terminate", 0),
    Step(0, "reconcile", 0),
    Step(18, "notify", 0),
    Step(4, "reconcile", 0),
    Step(1, "pay", 0),
    Step(0, "reconcile", 0),
]


def _paid_owners(seen: Pass) -> list[SubscriptionFacts]:
    assigned = seen.before.facts.plan_assigned_at
    return [
        owner
        for owner in seen.evidence.subscriptions
        if owner.first_paid_at is not None and (assigned is None or owner.first_paid_at > assigned)
    ]


def _new_first_payment(seen: Pass) -> bool:
    return seen.before.facts.subscribed_at is None or _replaced(seen.before, seen.evidence)


def _keeping_the_clock(steps: list[Step], operations: list[str]) -> list[Step]:
    return [step if step.operation in operations else Step(step.wait, "wait", 0) for step in steps]


def _step(account: BillingAccount, at: object) -> int:
    return STEPS[effective_status(account.facts, at)]


def _world(steps: list[Step]) -> BillingWorld:
    world = BillingWorld()
    world.run(steps)
    return world


@given(billing_facts(), days(-10, 400))
def test_the_status_is_total_and_deterministic(facts: BillingFacts, at: object) -> None:
    status = effective_status(facts, at)

    assert status in BillingStatus
    assert effective_status(facts.model_copy(deep=True), at) is status


@given(billing_facts(), days(-10, 400), days(-10, 400))
def test_time_alone_never_moves_a_tenant_to_an_earlier_step(
    facts: BillingFacts, first: object, second: object
) -> None:
    earlier, later = sorted([first, second])

    assert STEPS[effective_status(facts, earlier)] <= STEPS[effective_status(facts, later)]


@given(billing_facts(), days(-10, 4000))
def test_no_tenant_is_stopped_without_a_recorded_stop(facts: BillingFacts, at: object) -> None:
    assert (effective_status(facts, at) in STOPPED) == (facts.stopped_at is not None)


@given(billing_facts())
def test_a_stop_with_notice_is_due_only_after_the_whole_restriction(facts: BillingFacts) -> None:
    schedule = stop_schedule(facts)
    if schedule is None or not schedule.needs_notice:
        return
    start = schedule.due_at - LAUNCH_PERIODS.restricted

    assert schedule.kind is StopKind.SUSPENDED
    assert effective_status(facts, start) is BillingStatus.RESTRICTED
    assert effective_status(facts, start - timedelta(microseconds=1)) is not (
        BillingStatus.RESTRICTED
    )


@given(billing_facts())
def test_facts_round_trip(facts: BillingFacts) -> None:
    assert BillingFacts.model_validate_json(facts.model_dump_json()) == facts
    assert BillingFacts.model_validate(facts.model_dump(mode="json")) == facts


@given(histories())
def test_accounts_and_snapshots_round_trip(history: list[ProviderEvidence]) -> None:
    account = trial_account()
    for seen in history:
        account = reconcile(account, seen, seen.retrieved_at)
    snapshot = project_snapshot(account, None, day(200))

    assert BillingAccount.model_validate_json(account.model_dump_json()) == account
    assert EntitlementSnapshot.model_validate_json(snapshot.model_dump_json()) == snapshot
    assert project_snapshot(account, snapshot, day(201)) is snapshot


def _shuffled(draw: st.DrawFn, seen: ProviderEvidence) -> ProviderEvidence:
    owners: list[SubscriptionFacts] = [
        owner.model_copy(update={"invoices": tuple(draw(st.permutations(owner.invoices)))})
        for owner in seen.subscriptions
    ]
    return seen.model_copy(update={"subscriptions": tuple(draw(st.permutations(owners)))})


@given(histories(), st.data())
def test_the_fold_ignores_the_order_of_what_it_retrieved(
    history: list[ProviderEvidence], data: st.DataObject
) -> None:
    account = trial_account()
    for seen in history:
        shuffled = data.draw(st.composite(_shuffled)(seen))
        expected = reconcile(account, seen, seen.retrieved_at)
        assert reconcile(account, shuffled, seen.retrieved_at) == expected
        account = expected


@given(histories())
def test_a_repeated_pass_changes_nothing(history: list[ProviderEvidence]) -> None:
    account = trial_account()
    for seen in history:
        account = reconcile(account, seen, seen.retrieved_at)
        assert reconcile(account, seen, seen.retrieved_at) == account


@given(evidences(40), evidences(60))
def test_an_older_retrieval_never_overwrites_a_newer_one(
    older: ProviderEvidence, newer: ProviderEvidence
) -> None:
    account = reconcile(trial_account(), newer, newer.retrieved_at)

    assert reconcile(account, older, day(61)) == account


def _new_stop(seen: Pass) -> bool:
    return (
        seen.after.facts.stopped_at is not None
        and seen.after.facts.stopped_at != seen.before.facts.stopped_at
    )


@given(WORLDS)
@example(A_DEBT_OF_AN_ENDED_SUBSCRIPTION_BESIDE_A_RESTRICTED_ONE)
def test_only_a_payment_a_settled_debt_or_an_operator_moves_a_tenant_back(
    steps: list[Step],
) -> None:
    for seen in _world(steps).passes:
        if not seen.relieved:
            assert _step(seen.after, seen.at) >= _step(seen.before, seen.at)


@given(WORLDS)
def test_every_stop_is_due_and_announced_and_nothing_was_paid(steps: list[Step]) -> None:
    for seen in filter(_new_stop, _world(steps).passes):
        facts = seen.after.facts.model_copy(update={"stopped_at": None, "stop_kind": None})
        schedule = stop_schedule(facts)
        assert schedule is not None and schedule.due_at <= seen.evidence.retrieved_at
        if schedule.needs_notice:
            assert facts.notice_at is not None
            assert facts.notice_at + LAUNCH_PERIODS.notice <= seen.at
        if seen.evidence.settling:
            assert schedule.due_at + LAUNCH_PERIODS.settling <= seen.evidence.retrieved_at
        assigned = facts.plan_assigned_at
        assert not any(
            owner.live and not _owed(owner, facts, seen.at)
            for owner in seen.evidence.subscriptions
            if owner.first_paid_at is not None
            and (assigned is None or owner.first_paid_at > assigned)
        )


@given(WORLDS)
@example(ENDED_DEBT_BESIDE_A_CLEAN_SUBSCRIPTION)
@example(DEBT_AND_A_PAYMENT_IN_PROCESS_ON_TWO_LIVE_SUBSCRIPTIONS)
def test_lost_passes_converge_to_the_provider_state(steps: list[Step]) -> None:
    unassigned = _keeping_the_clock(steps, [*PROVIDER_OPERATIONS, "reconcile", "notify"])
    attentive = _world(unassigned)
    absent = _world(_keeping_the_clock(steps, PROVIDER_OPERATIONS))
    assert attentive.subscriptions == absent.subscriptions
    before = attentive.account
    attentive.reconcile()
    absent.reconcile()
    seen = absent.evidence()

    recorded = _recorded_facts(before, seen)
    paid = [owner for owner in seen.subscriptions if owner.first_paid_at is not None]
    owed = {owner.subscription_id: _owed(owner, recorded, seen.retrieved_at) for owner in paid}
    judged_alike = all(
        owed[owner.subscription_id] == owner.unpaid(seen.retrieved_at) for owner in paid
    )
    if _keeps_an_ended_debt(before, seen):
        assert attentive.account.provider_subscription_id == before.provider_subscription_id
    elif judged_alike:
        assert attentive.account.provider_subscription_id == absent.account.provider_subscription_id
        assert attentive.account.plan_version_id == absent.account.plan_version_id
    elif owed.get(attentive.account.provider_subscription_id or "", False):
        assert all(owed[owner.subscription_id] for owner in paid if owner.live)
    current = next(
        (
            owner
            for owner in seen.subscriptions
            if owner.subscription_id == absent.account.provider_subscription_id
        ),
        None,
    )
    if current is not None and current.live:
        for world in (attentive, absent):
            facts = world.account.facts
            owes = facts.unpaid_at is not None
            assert owes or not current.unpaid(seen.retrieved_at)
            assert not owes or _owed(current, facts, seen.retrieved_at)
            assert facts.unpaid_at is not None or facts.stopped_at is None


@given(WORLDS)
@example(A_SECOND_SUBSCRIPTION_STAYS_RECORDED_AFTER_BOTH_CANCELLATIONS)
def test_the_debt_does_not_depend_on_how_many_passes_ran_before(steps: list[Step]) -> None:
    passes = _world(steps).passes
    for index, last in enumerate(passes):
        recorded = last.before.facts
        for earlier in passes[:index]:
            facts = earlier.after.facts
            if (
                recorded.unpaid_at is None
                or (facts.unpaid_at, facts.subscribed_at)
                != (recorded.unpaid_at, recorded.subscribed_at)
                or earlier.after.provider_subscription_id != last.before.provider_subscription_id
            ):
                continue
            skipped = reconcile(earlier.after, last.evidence, last.at)
            assert skipped.facts.unpaid_at == last.after.facts.unpaid_at
            assert skipped.provider_subscription_id == last.after.provider_subscription_id


@given(_two_runs())
def test_a_payment_after_the_debt_opened_clears_it_whichever_passes_ran(
    runs: tuple[BillingWorld, BillingWorld],
) -> None:
    for world in runs:
        opened = _debt_opened_at(world)
        current = next(
            (
                owner
                for owner in world.subscriptions
                if owner.subscription_id == world.account.provider_subscription_id
            ),
            None,
        )
        if opened is None or current is None or not current.live:
            continue
        paid_since = any(
            invoice.state is InvoiceState.PAID
            and invoice.settled_at is not None
            and invoice.settled_at > opened
            for invoice in current.invoices
        )
        assert current.unpaid(day(world.clock)) or not paid_since


@given(WORLDS)
@example(DEBT_VOIDED_AFTER_THE_END_BESIDE_A_CANCELED_SUBSCRIPTION)
@example(IN_PROCESS_ON_ANOTHER_SUBSCRIPTION_AFTER_THE_RESTRICTION)
@example(DEBT_PAID_AT_THE_INSTANT_OF_THE_END)
def test_a_cancellation_never_follows_grace_or_restricted(steps: list[Step]) -> None:
    protected = False
    for seen in _world(steps).passes:
        if _new_first_payment(seen):
            protected = False
            continue
        protected = protected or (
            seen.before.facts.ended_at is not None and _step(seen.before, seen.at) in (1, 2)
        )
        if protected:
            assert effective_status(seen.after.facts, seen.at) is not BillingStatus.CANCELED


@given(WORLDS)
@example(PAID_AFTER_THE_STOP_BESIDE_A_LONGER_SUBSCRIPTION)
def test_a_new_payment_clears_the_old_stop_and_never_dates_it_again(steps: list[Step]) -> None:
    for seen in _world(steps).passes:
        before, after = seen.before.facts, seen.after.facts
        if before.stopped_at is None or _new_first_payment(seen):
            continue
        newer = before.last_payment_at is not None and any(
            invoice.state is InvoiceState.PAID
            and invoice.settled_at is not None
            and invoice.settled_at > before.last_payment_at
            for owner in _paid_owners(seen)
            for invoice in owner.invoices
        )
        current = next(
            (
                owner
                for owner in _paid_owners(seen)
                if owner.subscription_id == seen.after.provider_subscription_id
            ),
            None,
        )
        if (
            newer
            and before.stop_kind is StopKind.SUSPENDED
            and after.stop_kind is StopKind.CANCELED
        ):
            assert current is not None and not current.live
            assert after.end_reason is SubscriptionEnd.CUSTOMER
            continue
        assert after.stopped_at in (None, before.stopped_at)
        if (
            newer
            and before.stopped_at < seen.at
            and current is not None
            and not _owed(current, _recorded_facts(seen.before, seen.evidence), seen.at)
            and after.stopped_at is not None
        ):
            assert before.stop_kind is StopKind.CANCELED
            assert not current.live
            assert after.end_reason is SubscriptionEnd.CUSTOMER
            assert after.paid_through is not None and after.paid_through <= seen.at


@dataclass(frozen=True)
class _History:
    name: str
    first_paid: int
    length: int
    failed_at: int | None
    ended_at: int | None
    reason: SubscriptionEnd

    def at(self, today: int) -> SubscriptionFacts | None:
        if today < self.first_paid:
            return None
        paid_at = range(
            self.first_paid,
            min(
                today + 1,
                today + 1 if self.ended_at is None else self.ended_at,
                today + 1 if self.failed_at is None else self.failed_at,
            ),
            self.length,
        )
        invoices = [
            invoice(
                number,
                InvoiceState.PAID,
                first=number == 0,
                period_end=start + self.length,
                settled=start,
                subscription=self.name,
            )
            for number, start in enumerate(paid_at)
        ]
        if self.failed_at is not None and today >= self.failed_at:
            invoices.append(
                invoice(
                    len(invoices),
                    failed=True,
                    period_end=self.failed_at + self.length,
                    subscription=self.name,
                )
            )
        ended = self.ended_at is not None and today >= self.ended_at
        return subscription(
            *invoices,
            name=self.name,
            created=self.first_paid,
            ended=self.ended_at if ended else None,
            reason=self.reason if ended else None,
        )


ATTENTIVE_DAYS = (
    *(0, 6, 12, 20, 25, 28, 30, 31, 40, 42, 45, 50, 57, 60, 71, 72, 75, 85, 90, 95),
    *(360, 365, 366, 372, 390),
)


@st.composite
def _history_of_one(draw: st.DrawFn, name: str, first_paid: int) -> _History:
    failed_at = draw(st.none() | st.sampled_from([first_paid + 3, first_paid + 20, 44]))
    ended_at = draw(st.none() | st.sampled_from([first_paid + 5, first_paid + 22, 28, 45, 50, 60]))
    if ended_at is not None and ended_at <= first_paid:
        ended_at = first_paid + 5
    unpaid_end = failed_at is not None and ended_at is not None and ended_at > failed_at
    reasons = [SubscriptionEnd.CUSTOMER, *([SubscriptionEnd.NON_PAYMENT] if unpaid_end else [])]
    return _History(
        name,
        first_paid,
        draw(st.sampled_from([30, 365])),
        failed_at if failed_at is None or failed_at > first_paid else None,
        ended_at,
        draw(st.sampled_from(reasons)),
    )


@dataclass(frozen=True)
class _PairPass:
    before: BillingAccount
    after: BillingAccount
    at: datetime
    subscriptions: list[SubscriptionFacts]


_Pair = tuple[_History, _History, frozenset[int]]

A_PAID_MONTH_BEFORE_THE_DEBT_OF_AN_ANNUAL_PLAN: _Pair = (
    _History("sub_a", 0, 30, None, 28, SubscriptionEnd.CUSTOMER),
    _History("sub_b", 5, 365, 20, 25, SubscriptionEnd.NON_PAYMENT),
    frozenset(),
)


@st.composite
def _two_subscriptions(draw: st.DrawFn) -> _Pair:
    return (
        draw(_history_of_one("sub_a", 0)),
        draw(_history_of_one("sub_b", draw(st.sampled_from([5, 40, 41])))),
        draw(st.frozensets(st.sampled_from(ATTENTIVE_DAYS), max_size=6)),
    )


def _attend(pair: _Pair) -> list[_PairPass]:
    *histories, missed = pair
    account, passes = trial_account(), []
    for today in ATTENTIVE_DAYS:
        owners = [owner for history in histories if (owner := history.at(today)) is not None]
        if today in missed or not owners:
            continue
        after = reconcile(account, evidence(today, *owners), day(today))
        passes.append(_PairPass(account, after, day(today), owners))
        due = notice_is_due(after.facts, day(today))
        account = record_notice(after, day(today)) if due else after
    return passes


def _owed_and_not_replaced(seen: _PairPass) -> bool:
    newest = max(owner.first_paid_at for owner in seen.subscriptions if owner.first_paid_at)
    return any(
        owner.unpaid(seen.at) and (owner.ended_at is None or owner.ended_at >= newest)
        for owner in seen.subscriptions
    )


def _recorded_through_the_ordering(seen: _PairPass) -> bool:
    before = seen.before
    newer = before.facts.subscribed_at is None or any(
        owner.first_paid_at is not None and owner.first_paid_at > before.facts.subscribed_at
        for owner in seen.subscriptions
    )
    stays = not newer and any(
        owner.subscription_id == before.provider_subscription_id and owner.unpaid(seen.at)
        for owner in seen.subscriptions
    )
    return not any(owner.live for owner in seen.subscriptions) and not stays


@given(_two_subscriptions())
@example(A_PAID_MONTH_BEFORE_THE_DEBT_OF_AN_ANNUAL_PLAN)
def test_no_cancellation_stop_is_recorded_while_a_debt_is_owed(pair: _Pair) -> None:
    for seen in _attend(pair):
        facts = seen.after.facts
        if facts.stopped_at == seen.at and facts.stop_kind is StopKind.CANCELED:
            assert not _owed_and_not_replaced(seen)


@given(_two_subscriptions())
@example(A_PAID_MONTH_BEFORE_THE_DEBT_OF_AN_ANNUAL_PLAN)
def test_no_debt_is_recorded_through_the_ordering_while_a_paid_period_runs(pair: _Pair) -> None:
    for seen in _attend(pair):
        if (
            seen.before.facts.unpaid_at is None
            and seen.after.facts.unpaid_at is not None
            and _recorded_through_the_ordering(seen)
        ):
            assert not any(
                not owner.unpaid(seen.at)
                and any(
                    paid.state is InvoiceState.PAID and paid.period_end > seen.at
                    for paid in owner.invoices
                )
                for owner in seen.subscriptions
            )


@given(SEVERAL_SUBSCRIPTIONS | WORLDS)
@example(A_DEBT_THAT_MOVES_TO_A_CHARGE_IN_PROCESS_ON_THE_OLDER_SUBSCRIPTION)
def test_a_second_pass_over_the_same_world_changes_nothing(steps: list[Step]) -> None:
    for seen in _world(steps).passes:
        again = reconcile(seen.after, seen.evidence, seen.at)

        instants = {"reconciled_at", "updated_at"}
        assert again.model_dump(exclude=instants) == seen.after.model_dump(exclude=instants)


def test_the_worlds_reach_every_status() -> None:
    reached = {
        effective_status(world.account.facts, day(world.clock))
        for world in (
            _world([]),
            _world([Step(20, "reconcile", 0)]),
            _world([Step(26, "notify", 0), Step(3, "reconcile", 0)]),
            _world([Step(0, "subscribe", 0), Step(0, "pay", 0), Step(1, "reconcile", 0)]),
            _world(
                [
                    Step(0, "subscribe", 0),
                    Step(0, "pay", 0),
                    Step(30, "renew", 0),
                    Step(0, "fail", 0),
                    Step(1, "reconcile", 0),
                ]
            ),
            _world(
                [
                    Step(0, "subscribe", 0),
                    Step(0, "pay", 0),
                    Step(30, "cancel", 0),
                    Step(1, "reconcile", 0),
                ]
            ),
        )
    }

    assert reached == set(BillingStatus)
