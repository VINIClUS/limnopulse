from datetime import datetime, timedelta

from hypothesis import given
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
    SubscriptionFacts,
    effective_status,
    project_snapshot,
    reconcile,
    stop_schedule,
)
from tests.support.billing_strategies import (
    billing_facts,
    day,
    days,
    evidences,
    histories,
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
def test_no_stop_is_recorded_by_the_operations_of_the_provider(steps: list[Step]) -> None:
    provider_only = [step for step in steps if step.operation != "reconcile"]

    assert _world(provider_only).account.facts.stopped_at is None


@given(WORLDS)
def test_lost_passes_converge_to_the_provider_state(steps: list[Step]) -> None:
    unassigned = [step for step in steps if step.operation != "assign"]
    attentive = _world(unassigned)
    absent = _world([step for step in unassigned if step.operation in PROVIDER_OPERATIONS])
    absent.clock = attentive.clock
    attentive.subscriptions = absent.subscriptions
    attentive.reconcile()
    absent.reconcile()
    seen = absent.evidence()

    assert attentive.account.provider_subscription_id == absent.account.provider_subscription_id
    assert attentive.account.plan_version_id == absent.account.plan_version_id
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
def test_the_debt_does_not_depend_on_how_many_passes_ran_before(steps: list[Step]) -> None:
    passes = _world(steps).passes
    for index, last in enumerate(passes):
        recorded = last.before.facts
        for earlier in passes[:index]:
            facts = earlier.after.facts
            if recorded.unpaid_at is None or (facts.unpaid_at, facts.subscribed_at) != (
                recorded.unpaid_at,
                recorded.subscribed_at,
            ):
                continue
            skipped = reconcile(earlier.after, last.evidence, last.at)
            assert skipped.facts.unpaid_at == last.after.facts.unpaid_at
            assert skipped.provider_subscription_id == last.after.provider_subscription_id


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
