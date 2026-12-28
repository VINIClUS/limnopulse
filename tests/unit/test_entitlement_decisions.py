import itertools
from datetime import datetime, timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    StopKind,
    UsageCounter,
    change_usage,
    effective_status,
    new_usage_counters,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.entitlement_decisions import (
    ACTION_TABLE,
    ALWAYS_APPLIED,
    EntitlementAction,
    EntitlementDecision,
    EntitlementLookup,
    ReasonCode,
    ResourceChange,
    SnapshotGap,
    TenantEntitlements,
    Verdict,
    decide_action,
    decide_history_read,
    decide_ingestion,
    decide_push_destination,
    decide_resource_change,
    tenant_limit,
)
from limnopulse_core.domain.plans import LAUNCH_CATALOG, PlanVersion, catalog_plan_version
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.billing_strategies import TENANT, billing_facts, day, days

Action = EntitlementAction
Status = BillingStatus
AUDIT, ENFORCE = EnforcementMode.AUDIT, EnforcementMode.ENFORCE
NOW = day(100)
SUBSCRIBED = {
    "basis": BillingBasis.SUBSCRIPTION,
    "subscribed_at": day(0),
    "last_payment_at": day(90),
    "paid_through": day(120),
}
FACTS = {
    Status.TRIAL: BillingFacts(basis=BillingBasis.TRIAL, trial_started_at=day(95)),
    Status.ACTIVE: BillingFacts(**SUBSCRIBED),
    Status.GRACE: BillingFacts(**SUBSCRIBED, unpaid_at=day(95)),
    Status.RESTRICTED: BillingFacts(**SUBSCRIBED, unpaid_at=day(85)),
    Status.SUSPENDED: BillingFacts(**SUBSCRIBED, stopped_at=day(80), stop_kind=StopKind.SUSPENDED),
    Status.CANCELED: BillingFacts(**SUBSCRIBED, stopped_at=day(80), stop_kind=StopKind.CANCELED),
}
ROWS = {
    Action.INGEST_TELEMETRY: "yes yes yes yes no",
    Action.CRITICAL_NOTIFICATION: "yes yes yes yes yes",
    Action.INCREASE_RESOURCE: "yes yes no no no",
    Action.READ_HISTORY: "yes yes yes yes yes",
    Action.CRITICAL_SMS: "no plan plan plan no",
    Action.MANUAL_COMMAND: "no plan plan no no",
    Action.ASSISTED_COMMAND: "no plan no no no",
    Action.AUTOMATIC_POLICY: "no plan no no no",
}


def days_of(number: int) -> timedelta:
    return timedelta(days=number)


def _plan(plan_version_id: str) -> PlanVersion:
    plan = catalog_plan_version(plan_version_id)
    assert plan is not None
    return plan


def _found(facts: BillingFacts, plan: PlanVersion) -> TenantEntitlements:
    snapshot = EntitlementSnapshot(
        tenant_id=TENANT,
        snapshot_version=1,
        plan_version_id=plan.plan_version_id,
        facts=facts,
        updated_at=day(0),
    )
    return TenantEntitlements(snapshot, plan)


def _with(status: BillingStatus, plan: str = "farm@1") -> TenantEntitlements:
    return _found(FACTS[status], _plan(plan))


def _counter(used: int, *, initialized: bool = True) -> UsageCounter:
    return UsageCounter(
        tenant_id=TENANT,
        dimension=QuotaDimension.DEVICES,
        used=used,
        initialized=initialized,
        version=1,
    )


def _devices(net: int, counter: UsageCounter | None) -> list[ResourceChange]:
    return [ResourceChange(QuotaDimension.DEVICES, net, counter)]


def _everything_included(included: bool) -> PlanVersion:
    farm = _plan("farm@1")
    sms = farm.entitlements.sms.model_copy(update={"critical": included})
    return farm.model_copy(
        update={
            "entitlements": farm.entitlements.model_copy(
                update={
                    "sms": sms,
                    "manual_commands": included,
                    "assisted_commands": included,
                    "automatic_policies": included,
                }
            )
        }
    )


@pytest.mark.parametrize("status", Status)
def test_the_sample_facts_have_their_status(status: BillingStatus) -> None:
    assert effective_status(FACTS[status], NOW) is status


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("included", [False, True])
@pytest.mark.parametrize(("action", "status"), list(itertools.product(Action, Status)))
def test_the_table_of_adr_025(
    action: EntitlementAction, status: BillingStatus, included: bool, mode: EnforcementMode
) -> None:
    cells = ROWS[action].split()
    cell = cells[min(list(Status).index(status), 4)]
    allowed = included if cell == "plan" else cell == "yes"

    decision = decide_action(
        action, _found(FACTS[status], _everything_included(included)), mode, NOW
    )

    assert decision.verdict is (Verdict.ALLOW if allowed else Verdict.DENY)
    assert decision.status is status
    assert decision.applied is (mode is ENFORCE or action in ALWAYS_APPLIED)
    if not allowed:
        by_plan = cell == "plan"
        assert decision.reason is (
            ReasonCode.PLAN_EXCLUDES if by_plan else ReasonCode.BILLING_STATUS
        )


def test_the_table_covers_every_action_and_status() -> None:
    assert set(ACTION_TABLE) == set(Action) == set(ROWS)
    assert all(set(row) == set(Status) for row in ACTION_TABLE.values())


def test_a_stopped_tenant_has_nothing_new_to_report() -> None:
    decision = decide_action(Action.CRITICAL_NOTIFICATION, _with(Status.SUSPENDED), ENFORCE, NOW)

    assert decision.permits
    assert decision.reason is ReasonCode.NOTHING_NEW_TO_REPORT


GAPS = {
    Action.INGEST_TELEMETRY: (Verdict.ALLOW, Verdict.RETRY),
    Action.CRITICAL_NOTIFICATION: (Verdict.ALLOW, Verdict.ALLOW),
    Action.INCREASE_RESOURCE: (Verdict.DENY, Verdict.RETRY),
    Action.READ_HISTORY: (Verdict.ALLOW, Verdict.ALLOW),
    Action.CRITICAL_SMS: (Verdict.DENY, Verdict.DENY),
    Action.MANUAL_COMMAND: (Verdict.DENY, Verdict.DENY),
    Action.ASSISTED_COMMAND: (Verdict.DENY, Verdict.DENY),
    Action.AUTOMATIC_POLICY: (Verdict.DENY, Verdict.DENY),
}


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("action", Action)
def test_a_missing_snapshot_and_an_unavailable_store(
    action: EntitlementAction, mode: EnforcementMode
) -> None:
    missing = decide_action(action, SnapshotGap.MISSING, mode, NOW)
    unavailable = decide_action(action, SnapshotGap.UNAVAILABLE, mode, NOW)

    assert (missing.verdict, unavailable.verdict) == GAPS[action]
    assert missing.reason is ReasonCode.SNAPSHOT_MISSING
    assert unavailable.reason is ReasonCode.STORE_UNAVAILABLE
    if mode is AUDIT and action not in ALWAYS_APPLIED:
        assert missing.permits and unavailable.permits


def test_a_failed_read_makes_telemetry_wait_and_never_drops_it() -> None:
    decision = decide_action(Action.INGEST_TELEMETRY, SnapshotGap.UNAVAILABLE, ENFORCE, NOW)

    assert decision.verdict is Verdict.RETRY
    assert not decision.permits


@pytest.mark.parametrize("status", [Status.SUSPENDED, Status.CANCELED])
def test_audit_mode_admits_what_it_would_deny_to_a_stopped_tenant(
    status: BillingStatus,
) -> None:
    lookup = _with(status)
    decisions = [
        decide_action(Action.INGEST_TELEMETRY, lookup, AUDIT, NOW),
        decide_history_read(day(0), lookup, AUDIT, day(400)),
        decide_resource_change(_devices(1, _counter(999)), lookup, AUDIT, NOW),
    ]

    assert all(decision.verdict is Verdict.DENY for decision in decisions)
    assert all(decision.permits and not decision.applied for decision in decisions)
    assert not decide_action(Action.CRITICAL_SMS, lookup, AUDIT, NOW).permits
    assert not decide_action(Action.MANUAL_COMMAND, lookup, AUDIT, NOW).permits


@pytest.mark.parametrize(
    ("used", "net", "verdict"),
    [
        (24, 1, Verdict.ALLOW),
        (25, 1, Verdict.DENY),
        (24, 2, Verdict.DENY),
        (40, 1, Verdict.DENY),
        (40, 0, Verdict.ALLOW),
        (40, -1, Verdict.ALLOW),
    ],
)
def test_the_quota_limits_the_net_increase(used: int, net: int, verdict: Verdict) -> None:
    decision = decide_resource_change(
        _devices(net, _counter(used)), _with(Status.ACTIVE), ENFORCE, NOW
    )

    assert decision.verdict is verdict


@pytest.mark.parametrize("counter", [None, _counter(-3, initialized=False)])
def test_an_uninitialized_counter_denies_nothing_but_the_status_still_decides(
    counter: UsageCounter | None,
) -> None:
    allowed = decide_resource_change(_devices(1, counter), _with(Status.ACTIVE), ENFORCE, NOW)
    denied = decide_resource_change(_devices(1, counter), _with(Status.GRACE), ENFORCE, NOW)

    assert (allowed.verdict, allowed.reason) == (Verdict.ALLOW, ReasonCode.COUNTER_UNINITIALIZED)
    assert (denied.verdict, denied.reason) == (Verdict.DENY, ReasonCode.BILLING_STATUS)


def test_a_request_is_denied_as_a_whole_and_names_the_dimension() -> None:
    full = UsageCounter(
        tenant_id=TENANT, dimension=QuotaDimension.SITES, used=3, initialized=True, version=1
    )
    changes = [
        *_devices(1, _counter(0)),
        ResourceChange(QuotaDimension.SITES, 1, full),
    ]

    decision = decide_resource_change(changes, _with(Status.ACTIVE), ENFORCE, NOW)

    assert decision.reason is ReasonCode.QUOTA_EXCEEDED
    assert decision.dimension is QuotaDimension.SITES


@pytest.mark.parametrize(
    ("nets", "used", "status", "verdict"),
    [
        ((1, -1), 99, Status.GRACE, Verdict.ALLOW),
        ((2, -1), 24, Status.ACTIVE, Verdict.ALLOW),
        ((1, 1), 24, Status.ACTIVE, Verdict.DENY),
    ],
)
def test_the_changes_of_one_dimension_are_added_up(
    nets: tuple[int, int], used: int, status: BillingStatus, verdict: Verdict
) -> None:
    counter = _counter(used)
    changes = [change for net in nets for change in _devices(net, counter)]

    assert decide_resource_change(changes, _with(status), ENFORCE, NOW).verdict is verdict


@pytest.mark.parametrize(
    ("dimension", "limit"),
    [
        (QuotaDimension.SITES, 3),
        (QuotaDimension.DEVICES, 25),
        (QuotaDimension.COMPONENTS, 75),
        (QuotaDimension.CONNECTOR_ACCOUNTS, 1),
        (QuotaDimension.ACTIVE_ALERT_RULES, 100),
    ],
)
def test_each_dimension_has_its_own_tenant_limit(dimension: QuotaDimension, limit: int) -> None:
    assert tenant_limit(_plan("farm@1").entitlements, dimension) == limit


@pytest.mark.parametrize("reverse", [False, True])
def test_a_release_over_its_limit_does_not_block_an_increase_within_its_own(
    reverse: bool,
) -> None:
    over = UsageCounter(
        tenant_id=TENANT,
        dimension=QuotaDimension.COMPONENTS,
        used=80,
        initialized=True,
        version=1,
    )
    changes = [*_devices(1, _counter(0)), ResourceChange(QuotaDimension.COMPONENTS, -1, over)]
    if reverse:
        changes.reverse()

    decision = decide_resource_change(changes, _with(Status.ACTIVE), ENFORCE, NOW)

    assert (decision.verdict, decision.reason, decision.dimension) == (
        Verdict.ALLOW,
        ReasonCode.ALLOWED,
        QuotaDimension.DEVICES,
    )


@given(
    st.lists(st.sampled_from(COUNTED_DIMENSIONS), min_size=2, max_size=2, unique=True),
    st.integers(1, 3),
    st.integers(1, 3),
    st.integers(1, 50),
    st.booleans(),
)
def test_a_release_still_over_its_limit_never_blocks_an_increase(
    dimensions: list[QuotaDimension], added: int, released: int, excess: int, reverse: bool
) -> None:
    entitlements = _plan("business@1").entitlements
    grown, shrunk = dimensions
    limit = tenant_limit(entitlements, shrunk)
    assert limit is not None
    changes = [
        ResourceChange(
            dimension,
            net,
            UsageCounter(
                tenant_id=TENANT, dimension=dimension, used=used, initialized=True, version=1
            ),
        )
        for dimension, net, used in (
            (grown, added, 0),
            (shrunk, -released, limit + released + excess),
        )
    ]
    if reverse:
        changes.reverse()

    decision = decide_resource_change(changes, _with(Status.ACTIVE, "business@1"), ENFORCE, NOW)

    assert (decision.verdict, decision.reason, decision.dimension) == (
        Verdict.ALLOW,
        ReasonCode.ALLOWED,
        grown,
    )


def test_a_new_enforced_tenant_is_held_to_the_trial_limits() -> None:
    account = open_account(TENANT, ENFORCE, NOW)
    snapshot = project_snapshot(account, None, NOW)
    lookup = TenantEntitlements(snapshot, _plan(snapshot.plan_version_id))
    counter = next(
        item for item in new_usage_counters(TENANT) if item.dimension is QuotaDimension.DEVICES
    )
    reasons = []
    for _ in range(3):
        decision = decide_resource_change(_devices(1, counter), lookup, ENFORCE, NOW)
        reasons.append(decision.reason)
        counter = change_usage(counter, TENANT, QuotaDimension.DEVICES, 1)

    assert snapshot.plan_version_id == "trial@1"
    assert reasons == [ReasonCode.ALLOWED, ReasonCode.ALLOWED, ReasonCode.QUOTA_EXCEEDED]


def test_only_the_counted_dimensions_have_a_tenant_limit() -> None:
    entitlements = _plan("farm@1").entitlements
    limited = {item for item in QuotaDimension if tenant_limit(entitlements, item) is not None}
    assets = decide_resource_change(
        [ResourceChange(QuotaDimension.ASSETS, 1, None)], _with(Status.ACTIVE), ENFORCE, NOW
    )

    assert limited == set(COUNTED_DIMENSIONS)
    assert (assets.verdict, assets.reason) == (Verdict.ALLOW, ReasonCode.NO_TENANT_LIMIT)


@pytest.mark.parametrize(
    ("used", "net", "status", "reason"),
    [
        (2, 1, Status.ACTIVE, ReasonCode.ALLOWED),
        (3, 1, Status.ACTIVE, ReasonCode.QUOTA_EXCEEDED),
        (9, -1, Status.SUSPENDED, ReasonCode.NO_NET_INCREASE),
        (0, 1, Status.GRACE, ReasonCode.BILLING_STATUS),
        (2, 2, Status.ACTIVE, ReasonCode.QUOTA_EXCEEDED),
    ],
)
def test_push_destinations_are_limited_per_user(
    used: int, net: int, status: BillingStatus, reason: ReasonCode
) -> None:
    assert decide_push_destination(used, net, _with(status), ENFORCE, NOW).reason is reason


@pytest.mark.parametrize(
    ("age", "reason"), [(90, ReasonCode.ALLOWED), (90.25, ReasonCode.BEYOND_HORIZON)]
)
def test_history_is_readable_within_the_horizon(age: float, reason: ReasonCode) -> None:
    decision = decide_history_read(day(100 - age), _with(Status.RESTRICTED), ENFORCE, NOW)

    assert decision.reason is reason


@pytest.mark.parametrize("status", [Status.SUSPENDED, Status.CANCELED])
@pytest.mark.parametrize(
    ("at", "reason"), [(109.75, ReasonCode.ALLOWED), (110, ReasonCode.HISTORY_CLOSED)]
)
def test_history_closes_30_days_after_the_recorded_stop(
    status: BillingStatus, at: float, reason: ReasonCode
) -> None:
    decision = decide_history_read(day(at), _with(status), ENFORCE, day(at))

    assert decision.reason is reason


STOPPED_AT = day(28)
STOPPED_TRIAL = BillingFacts(
    basis=BillingBasis.TRIAL,
    trial_started_at=day(0),
    stopped_at=STOPPED_AT,
    stop_kind=StopKind.SUSPENDED,
)
TICK = timedelta(microseconds=1)


@pytest.mark.parametrize("since_stop", [days_of(8), days_of(29), days_of(30) - TICK])
@pytest.mark.parametrize(
    ("before_stop", "reason"),
    [
        (days_of(0), ReasonCode.ALLOWED),
        (days_of(7), ReasonCode.ALLOWED),
        (days_of(7) + TICK, ReasonCode.BEYOND_HORIZON),
    ],
)
def test_the_horizon_of_a_stopped_tenant_is_measured_from_the_stop(
    since_stop: timedelta, before_stop: timedelta, reason: ReasonCode
) -> None:
    decision = decide_history_read(
        STOPPED_AT - before_stop,
        _found(STOPPED_TRIAL, _plan("trial@1")),
        ENFORCE,
        STOPPED_AT + since_stop,
    )

    assert decision.reason is reason


def test_history_closes_exactly_30_days_after_the_stop_of_a_trial() -> None:
    lookup = _found(STOPPED_TRIAL, _plan("trial@1"))

    decision = decide_history_read(STOPPED_AT, lookup, ENFORCE, STOPPED_AT + days_of(30))

    assert decision.reason is ReasonCode.HISTORY_CLOSED


def test_history_is_readable_when_the_snapshot_cannot_be_read() -> None:
    for gap in SnapshotGap:
        assert decide_history_read(day(0), gap, ENFORCE, NOW).permits


def test_the_plan_must_be_the_one_of_the_snapshot() -> None:
    snapshot = _with(Status.ACTIVE).snapshot

    with pytest.raises(ValueError):
        TenantEntitlements(snapshot, _plan("pro@1"))


def test_the_reason_codes_are_stable() -> None:
    assert [reason.value for reason in ReasonCode] == [
        "allowed",
        "no_net_increase",
        "no_tenant_limit",
        "counter_uninitialized",
        "nothing_new_to_report",
        "entitlement_snapshot_missing",
        "entitlement_store_unavailable",
        "billing_status_denies",
        "plan_excludes_action",
        "quota_exceeded",
        "history_beyond_horizon",
        "history_window_closed",
    ]


LOOKUPS = st.sampled_from(SnapshotGap) | st.builds(
    _found, billing_facts(), st.sampled_from(LAUNCH_CATALOG)
)
CHANGES = st.lists(
    st.builds(
        lambda dimension, net, used, initialized: ResourceChange(
            dimension,
            net,
            None
            if used is None
            else UsageCounter(
                tenant_id=TENANT,
                dimension=dimension,
                used=used,
                initialized=initialized,
                version=1,
            ),
        ),
        st.sampled_from(COUNTED_DIMENSIONS),
        st.integers(-3, 3),
        st.none() | st.integers(-5, 3000),
        st.booleans(),
    ),
    max_size=4,
)


def _decisions(
    lookup: EntitlementLookup,
    changes: list[ResourceChange],
    mode: EnforcementMode,
    at: datetime,
    oldest: datetime,
) -> list[EntitlementDecision]:
    return [
        *(decide_action(action, lookup, mode, at) for action in Action),
        decide_history_read(oldest, lookup, mode, at),
        decide_resource_change(changes, lookup, mode, at),
    ]


@given(LOOKUPS, CHANGES, st.sampled_from(EnforcementMode), days(0, 400), days(0, 400))
def test_every_decision_is_total_and_deterministic(
    lookup: EntitlementLookup,
    changes: list[ResourceChange],
    mode: EnforcementMode,
    at: datetime,
    oldest: datetime,
) -> None:
    first = _decisions(lookup, changes, mode, at, oldest)

    assert first == _decisions(lookup, changes, mode, at, oldest)
    assert all(decision.applied for decision in first if decision.action in ALWAYS_APPLIED)


@given(LOOKUPS, CHANGES, days(0, 400), days(0, 400))
def test_the_mode_changes_whether_a_decision_applies_and_never_the_verdict(
    lookup: EntitlementLookup, changes: list[ResourceChange], at: datetime, oldest: datetime
) -> None:
    audit = _decisions(lookup, changes, AUDIT, at, oldest)
    enforce = _decisions(lookup, changes, ENFORCE, at, oldest)

    assert [item.verdict for item in audit] == [item.verdict for item in enforce]
    assert [item.reason for item in audit] == [item.reason for item in enforce]
    assert all(item.permits for item in audit if item.action not in ALWAYS_APPLIED)


@given(LOOKUPS, CHANGES, st.sampled_from(EnforcementMode), days(0, 400))
def test_a_change_without_net_increase_is_always_admitted(
    lookup: EntitlementLookup, changes: list[ResourceChange], mode: EnforcementMode, at: datetime
) -> None:
    shrinking = [ResourceChange(item.dimension, -abs(item.net), item.counter) for item in changes]

    assert decide_resource_change(shrinking, lookup, mode, at).permits


INGEST = Action.INGEST_TELEMETRY
STOPPED = (Status.SUSPENDED, Status.CANCELED)


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("status", Status)
def test_a_reading_received_now_is_denied_only_to_a_stopped_tenant(
    status: BillingStatus, mode: EnforcementMode
) -> None:
    decision = decide_ingestion(_with(status).snapshot.facts, mode, NOW, NOW)

    assert decision.verdict is (Verdict.DENY if status in STOPPED else Verdict.ALLOW)
    assert decision.reason is (
        ReasonCode.BILLING_STATUS if status in STOPPED else ReasonCode.ALLOWED
    )
    assert decision.status is status
    assert decision.applied is (mode is ENFORCE)


@pytest.mark.parametrize("status", STOPPED)
@pytest.mark.parametrize(
    ("offset", "verdict"),
    [
        (timedelta(microseconds=-1), Verdict.ALLOW),
        (timedelta(0), Verdict.DENY),
        (timedelta(microseconds=1), Verdict.DENY),
        (None, Verdict.ALLOW),
    ],
    ids=["before", "at", "after", "unknown"],
)
def test_the_stop_instant_separates_the_readings_of_a_stopped_tenant(
    status: BillingStatus, offset: timedelta | None, verdict: Verdict
) -> None:
    snapshot = _with(status).snapshot
    assert snapshot.facts.stopped_at is not None
    received_at = None if offset is None else snapshot.facts.stopped_at + offset

    assert decide_ingestion(snapshot.facts, ENFORCE, received_at, NOW).verdict is verdict


@given(st.sampled_from(SnapshotGap), st.sampled_from(EnforcementMode), st.none() | days())
def test_an_ingestion_gap_gets_the_verdict_of_the_action_table(
    gap: SnapshotGap, mode: EnforcementMode, received_at: datetime | None
) -> None:
    decision = decide_ingestion(gap, mode, received_at, NOW)

    assert decision == decide_action(INGEST, gap, mode, NOW)
    assert decision.verdict is not Verdict.DENY


@given(
    billing_facts(),
    st.sampled_from(LAUNCH_CATALOG),
    st.sampled_from(EnforcementMode),
    days(),
    st.integers(-3, 3).map(lambda seconds: timedelta(seconds=seconds))
    | st.timedeltas(timedelta(days=-90), timedelta(days=90)),
)
def test_ingestion_agrees_with_the_action_table_from_the_stop_on_and_allows_before(
    facts: BillingFacts, plan: PlanVersion, mode: EnforcementMode, at: datetime, offset: timedelta
) -> None:
    found = _found(facts, plan)
    received_at = (facts.stopped_at or at) + offset

    decision = decide_ingestion(found.snapshot.facts, mode, received_at, at)

    if facts.stopped_at is not None and received_at < facts.stopped_at:
        assert decision.verdict is Verdict.ALLOW
        assert decision.status is effective_status(facts, at)
    else:
        assert decision == decide_action(INGEST, found, mode, at)
