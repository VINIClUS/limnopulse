from __future__ import annotations

import itertools
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import timedelta

import pytest
import z3

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    StopKind,
    UsageCounter,
)
from limnopulse_core.domain.entitlement_decisions import (
    ACTION_TABLE,
    ALWAYS_APPLIED,
    GAP_VERDICTS,
    EntitlementAction,
    EntitlementDecision,
    ResourceChange,
    Rule,
    SnapshotGap,
    TenantEntitlements,
    Verdict,
    decide_action,
    decide_history_read,
    decide_ingestion,
    decide_resource_change,
)
from limnopulse_core.domain.plans import PlanVersion, catalog_plan_version
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.billing_strategies import TENANT, day

SOLVER_TIMEOUT_MS = 60000
Action = EntitlementAction
Status = BillingStatus
COMMANDS = (Action.MANUAL_COMMAND, Action.ASSISTED_COMMAND, Action.AUTOMATIC_POLICY)
COSTLY = (Action.CRITICAL_SMS, *COMMANDS)
STOPPED = (Status.SUSPENDED, Status.CANCELED)
WAIVED = (Action.INGEST_TELEMETRY, Action.READ_HISTORY, Action.INCREASE_RESOURCE)

ActionSort, ACTIONS = z3.EnumSort("Action", [item.name for item in Action])
StatusSort, STATUSES = z3.EnumSort("Status", [item.name for item in Status])
_, VERDICTS = z3.EnumSort("Verdict", [item.name for item in Verdict])
LookupSort, LOOKUPS = z3.EnumSort("Lookup", ["FOUND", "MISSING", "UNAVAILABLE"])
Z_ACTION = dict(zip(Action, ACTIONS, strict=True))
Z_STATUS = dict(zip(Status, STATUSES, strict=True))
Z_VERDICT = dict(zip(Verdict, VERDICTS, strict=True))
FOUND, MISSING, UNAVAILABLE = LOOKUPS
Z_GAP = {SnapshotGap.MISSING: MISSING, SnapshotGap.UNAVAILABLE: UNAVAILABLE}
ALLOW, DENY = Z_VERDICT[Verdict.ALLOW], Z_VERDICT[Verdict.DENY]
NOW = day(100)


@dataclass(frozen=True)
class Policy:
    table: Mapping[EntitlementAction, Mapping[BillingStatus, Rule]]
    gaps: Mapping[EntitlementAction, Mapping[SnapshotGap, Verdict]]
    always_applied: frozenset[EntitlementAction]
    net_change_first: bool = True
    trusts_uninitialized: bool = False
    counts_the_net_change: bool = True
    horizon_from_the_stop: bool = True
    needs_a_recorded_stop: bool = True
    spares_what_came_before: bool = True
    drops_at_the_stop: bool = True
    spares_an_unknown_receipt: bool = True


POLICY = Policy(ACTION_TABLE, GAP_VERDICTS, ALWAYS_APPLIED)


class Encoding:
    def __init__(self, policy: Policy) -> None:
        self.policy = policy
        self.action = z3.Const("action", ActionSort)
        self.status = z3.Const("status", StatusSort)
        self.lookup = z3.Const("lookup", LookupSort)
        self.enforce = z3.Bool("enforce")
        self.included = z3.Bool("plan_includes_action")
        self.initialized = z3.Bool("counter_initialized")
        self.net, self.used, self.limit = z3.Ints("net used limit")
        self.age, self.since_stop, self.horizon, self.window = z3.Ints(
            "age since_stop horizon window"
        )
        self.stop_recorded, self.receipt_known = z3.Bools("stop_recorded receipt_known")
        self.stopped_at, self.received_at = z3.Ints("stopped_at received_at")
        self.shape = z3.And(
            self.limit >= 0, self.since_stop >= 0, self.horizon >= 0, self.window >= 0
        )

    def is_action(self, *actions: EntitlementAction) -> z3.BoolRef:
        return z3.Or(*[self.action == Z_ACTION[item] for item in actions])

    def is_status(self, *statuses: BillingStatus) -> z3.BoolRef:
        return z3.Or(*[self.status == Z_STATUS[item] for item in statuses])

    def _within_quota(self) -> z3.BoolRef:
        net = self.net if self.policy.counts_the_net_change else z3.IntVal(0)
        within = self.used + net <= self.limit
        if self.policy.trusts_uninitialized:
            return within
        return z3.Or(z3.Not(self.initialized), within)

    def _within_stop_window(self) -> z3.BoolRef:
        age = self.age - self.since_stop if self.policy.horizon_from_the_stop else self.age
        return z3.And(self.since_stop < self.window, age <= self.horizon)

    def _rule(self, rule: Rule) -> z3.ExprRef:
        if rule is Rule.DENY:
            return DENY
        if rule is Rule.PER_PLAN:
            return z3.If(self.included, ALLOW, DENY)
        if rule is Rule.WITHIN_QUOTA:
            return z3.If(self._within_quota(), ALLOW, DENY)
        if rule is Rule.WITHIN_HORIZON:
            return z3.If(self.age <= self.horizon, ALLOW, DENY)
        if rule is Rule.AFTER_STOP_WINDOW:
            return z3.If(self._within_stop_window(), ALLOW, DENY)
        return ALLOW

    def verdict(self) -> z3.ExprRef:
        result: z3.ExprRef = DENY
        for action, row in self.policy.table.items():
            for status, rule in row.items():
                here = z3.And(self.lookup == FOUND, self.is_action(action), self.is_status(status))
                result = z3.If(here, self._rule(rule), result)
        for action, gaps in self.policy.gaps.items():
            for gap, verdict in gaps.items():
                here = z3.And(self.lookup == Z_GAP[gap], self.is_action(action))
                result = z3.If(here, Z_VERDICT[verdict], result)
        if self.policy.net_change_first:
            unchanged = z3.And(self.is_action(Action.INCREASE_RESOURCE), self.net <= 0)
            result = z3.If(unchanged, ALLOW, result)
        return result

    def _applied(self) -> z3.BoolRef:
        return z3.Or(self.enforce, self.is_action(*self.policy.always_applied))

    def permits(self) -> z3.BoolRef:
        return z3.Or(self.verdict() == ALLOW, z3.Not(self._applied()))

    def _received_since_the_stop(self) -> z3.BoolRef:
        conditions = []
        if self.policy.needs_a_recorded_stop:
            conditions.append(self.stop_recorded)
        if self.policy.spares_an_unknown_receipt:
            conditions.append(self.receipt_known)
        if self.policy.spares_what_came_before:
            conditions.append(
                self.received_at >= self.stopped_at
                if self.policy.drops_at_the_stop
                else self.received_at > self.stopped_at
            )
        return z3.And(*conditions)

    def ingestion_verdict(self) -> z3.ExprRef:
        spared = z3.And(self.lookup == FOUND, z3.Not(self._received_since_the_stop()))
        return z3.If(spared, ALLOW, self.verdict())

    def ingestion_permits(self) -> z3.BoolRef:
        return z3.Or(self.ingestion_verdict() == ALLOW, z3.Not(self._applied()))

    def _drops_a_reading(self) -> z3.BoolRef:
        denied = self.ingestion_verdict() == DENY
        return z3.And(self.is_action(Action.INGEST_TELEMETRY), self._applied(), denied)

    def stopped_sms_or_command(self) -> z3.BoolRef:
        reached = z3.And(self.lookup == FOUND, self.is_status(*STOPPED), self.is_action(*COSTLY))
        return z3.And(reached, z3.Or(self.verdict() == ALLOW, self.permits()))

    def denied_without_increase(self) -> z3.BoolRef:
        return z3.And(
            self.is_action(Action.INCREASE_RESOURCE), self.net <= 0, self.verdict() != ALLOW
        )

    def audit_blocks(self) -> z3.BoolRef:
        return z3.And(z3.Not(self.enforce), self.is_action(*WAIVED), z3.Not(self.permits()))

    def costly_without_a_snapshot(self) -> z3.BoolRef:
        return z3.And(self.lookup != FOUND, self.is_action(*COSTLY), self.permits())

    def telemetry_dropped_without_a_recorded_stop(self) -> z3.BoolRef:
        read = z3.And(self.lookup == FOUND, self.is_status(*STOPPED))
        return z3.And(self.is_action(Action.INGEST_TELEMETRY), z3.Not(read), self.verdict() == DENY)

    def reading_dropped_unless_stopped_and_enforced(self) -> z3.BoolRef:
        stopped = z3.And(self.lookup == FOUND, self.is_status(*STOPPED), self.stop_recorded)
        return z3.And(self._drops_a_reading(), z3.Not(z3.And(self.enforce, stopped)))

    def reading_received_before_the_stop_dropped(self) -> z3.BoolRef:
        return z3.And(self._drops_a_reading(), self.received_at < self.stopped_at)

    def reading_of_unknown_receipt_dropped(self) -> z3.BoolRef:
        return z3.And(self._drops_a_reading(), z3.Not(self.receipt_known))

    def reading_received_since_the_stop_admitted(self) -> z3.BoolRef:
        return z3.And(
            self.is_action(Action.INGEST_TELEMETRY),
            self.enforce,
            self.lookup == FOUND,
            self.is_status(*STOPPED),
            self.stop_recorded,
            self.receipt_known,
            self.received_at >= self.stopped_at,
            self.ingestion_permits(),
        )

    def notification_denied(self) -> z3.BoolRef:
        return z3.And(self.is_action(Action.CRITICAL_NOTIFICATION), z3.Not(self.permits()))

    def over_the_limit(self) -> z3.BoolRef:
        return z3.And(
            self.is_action(Action.INCREASE_RESOURCE),
            self.enforce,
            self.net > 0,
            self.initialized,
            self.permits(),
            z3.Or(
                self.used + self.net > self.limit,
                self.lookup != FOUND,
                z3.Not(self.is_status(Status.TRIAL, Status.ACTIVE)),
            ),
        )

    def uninitialized_counter_denies(self) -> z3.BoolRef:
        return z3.And(
            self.is_action(Action.INCREASE_RESOURCE),
            self.lookup == FOUND,
            self.is_status(Status.TRIAL, Status.ACTIVE),
            z3.Not(self.initialized),
            self.verdict() != ALLOW,
        )

    def stopped_history_denied_inside_its_bounds(self) -> z3.BoolRef:
        return z3.And(
            self.is_action(Action.READ_HISTORY),
            self.lookup == FOUND,
            self.is_status(*STOPPED),
            self.since_stop < self.window,
            self.age - self.since_stop <= self.horizon,
            self.verdict() != ALLOW,
        )

    def command_beyond_its_status(self) -> z3.BoolRef:
        automatic = self.is_action(Action.ASSISTED_COMMAND, Action.AUTOMATIC_POLICY)
        return z3.And(
            self.lookup == FOUND,
            self.permits(),
            z3.Or(
                z3.And(self.is_action(*COMMANDS), self.is_status(Status.TRIAL, Status.RESTRICTED)),
                z3.And(automatic, self.is_status(Status.GRACE)),
                z3.And(self.is_action(Action.CRITICAL_SMS), self.is_status(Status.TRIAL)),
                z3.And(self.is_action(*COSTLY), z3.Not(self.included)),
            ),
        )


PROOFS = {
    proof.__name__: proof
    for proof in (
        Encoding.stopped_sms_or_command,
        Encoding.denied_without_increase,
        Encoding.audit_blocks,
        Encoding.costly_without_a_snapshot,
        Encoding.telemetry_dropped_without_a_recorded_stop,
        Encoding.notification_denied,
        Encoding.over_the_limit,
        Encoding.uninitialized_counter_denies,
        Encoding.command_beyond_its_status,
        Encoding.stopped_history_denied_inside_its_bounds,
        Encoding.reading_dropped_unless_stopped_and_enforced,
        Encoding.reading_received_before_the_stop_dropped,
        Encoding.reading_of_unknown_receipt_dropped,
        Encoding.reading_received_since_the_stop_admitted,
    )
}


def _violation(policy: Policy, proof: str) -> z3.CheckSatResult:
    encoding = Encoding(policy)
    solver = z3.Solver()
    solver.set("timeout", SOLVER_TIMEOUT_MS)
    solver.add(encoding.shape, PROOFS[proof](encoding))
    result = solver.check()
    assert result != z3.unknown, solver.reason_unknown()
    return result


def _cell(action: EntitlementAction, status: BillingStatus, rule: Rule) -> Callable[..., Policy]:
    def mutate(policy: Policy) -> Policy:
        row = {**policy.table[action], status: rule}
        return replace(policy, table={**policy.table, action: row})

    return mutate


def _gap(action: EntitlementAction, gap: SnapshotGap, verdict: Verdict) -> Callable[..., Policy]:
    def mutate(policy: Policy) -> Policy:
        row = {**policy.gaps[action], gap: verdict}
        return replace(policy, gaps={**policy.gaps, action: row})

    return mutate


def _flag(**changes: object) -> Callable[[Policy], Policy]:
    return lambda policy: replace(policy, **changes)


MUTANTS: dict[str, tuple[Callable[[Policy], Policy], str]] = {
    **{
        f"{action.value}-while-{status.value}": (
            _cell(action, status, Rule.PER_PLAN),
            "stopped_sms_or_command",
        )
        for action, status in itertools.product(COSTLY, STOPPED)
    },
    "sms-waived-in-audit": (
        _flag(always_applied=ALWAYS_APPLIED - {Action.CRITICAL_SMS}),
        "stopped_sms_or_command",
    ),
    "status-before-the-net-change": (_flag(net_change_first=False), "denied_without_increase"),
    "telemetry-applied-in-audit": (
        _flag(always_applied=ALWAYS_APPLIED | {Action.INGEST_TELEMETRY}),
        "audit_blocks",
    ),
    "creates-applied-in-audit": (
        _flag(always_applied=ALWAYS_APPLIED | {Action.INCREASE_RESOURCE}),
        "audit_blocks",
    ),
    "sms-when-the-store-is-down": (
        _gap(Action.CRITICAL_SMS, SnapshotGap.UNAVAILABLE, Verdict.ALLOW),
        "costly_without_a_snapshot",
    ),
    "command-without-a-snapshot": (
        _gap(Action.MANUAL_COMMAND, SnapshotGap.MISSING, Verdict.ALLOW),
        "costly_without_a_snapshot",
    ),
    "telemetry-dropped-when-the-store-is-down": (
        _gap(Action.INGEST_TELEMETRY, SnapshotGap.UNAVAILABLE, Verdict.DENY),
        "telemetry_dropped_without_a_recorded_stop",
    ),
    "telemetry-dropped-while-restricted": (
        _cell(Action.INGEST_TELEMETRY, Status.RESTRICTED, Rule.DENY),
        "telemetry_dropped_without_a_recorded_stop",
    ),
    "notification-denied-while-restricted": (
        _cell(Action.CRITICAL_NOTIFICATION, Status.RESTRICTED, Rule.DENY),
        "notification_denied",
    ),
    "create-while-in-grace": (
        _cell(Action.INCREASE_RESOURCE, Status.GRACE, Rule.WITHIN_QUOTA),
        "over_the_limit",
    ),
    "create-without-a-quota": (
        _cell(Action.INCREASE_RESOURCE, Status.ACTIVE, Rule.ALLOW),
        "over_the_limit",
    ),
    "create-without-a-snapshot": (
        _gap(Action.INCREASE_RESOURCE, SnapshotGap.MISSING, Verdict.ALLOW),
        "over_the_limit",
    ),
    "quota-without-the-net-change": (_flag(counts_the_net_change=False), "over_the_limit"),
    "uninitialized-counter-trusted": (
        _flag(trusts_uninitialized=True),
        "uninitialized_counter_denies",
    ),
    "command-while-restricted": (
        _cell(Action.MANUAL_COMMAND, Status.RESTRICTED, Rule.PER_PLAN),
        "command_beyond_its_status",
    ),
    "automatic-policy-while-in-grace": (
        _cell(Action.AUTOMATIC_POLICY, Status.GRACE, Rule.PER_PLAN),
        "command_beyond_its_status",
    ),
    "horizon-from-now-after-a-stop": (
        _flag(horizon_from_the_stop=False),
        "stopped_history_denied_inside_its_bounds",
    ),
    "reading-dropped-in-audit": (
        _flag(always_applied=ALWAYS_APPLIED | {Action.INGEST_TELEMETRY}),
        "reading_dropped_unless_stopped_and_enforced",
    ),
    "reading-dropped-while-restricted": (
        _cell(Action.INGEST_TELEMETRY, Status.RESTRICTED, Rule.DENY),
        "reading_dropped_unless_stopped_and_enforced",
    ),
    "reading-dropped-without-a-snapshot": (
        _gap(Action.INGEST_TELEMETRY, SnapshotGap.MISSING, Verdict.DENY),
        "reading_dropped_unless_stopped_and_enforced",
    ),
    "reading-dropped-without-a-recorded-stop": (
        _flag(needs_a_recorded_stop=False),
        "reading_dropped_unless_stopped_and_enforced",
    ),
    "reading-dropped-whenever-it-was-received": (
        _flag(spares_what_came_before=False),
        "reading_received_before_the_stop_dropped",
    ),
    "reading-of-unknown-receipt-compared": (
        _flag(spares_an_unknown_receipt=False),
        "reading_of_unknown_receipt_dropped",
    ),
    "reading-received-at-the-stop-admitted": (
        _flag(drops_at_the_stop=False),
        "reading_received_since_the_stop_admitted",
    ),
    "reading-admitted-while-canceled": (
        _cell(Action.INGEST_TELEMETRY, Status.CANCELED, Rule.ALLOW),
        "reading_received_since_the_stop_admitted",
    ),
    "sms-outside-the-plan": (
        _cell(Action.CRITICAL_SMS, Status.ACTIVE, Rule.ALLOW),
        "command_beyond_its_status",
    ),
}


@pytest.mark.parametrize("proof", sorted(PROOFS))
def test_the_decision_table_holds(proof: str) -> None:
    assert _violation(POLICY, proof) == z3.unsat


@pytest.mark.parametrize("mutant", sorted(MUTANTS))
def test_a_mutant_of_the_table_is_caught(mutant: str) -> None:
    mutate, proof = MUTANTS[mutant]
    assert _violation(mutate(POLICY), proof) == z3.sat


def test_every_proof_has_a_mutant() -> None:
    assert {proof for _, proof in MUTANTS.values()} == set(PROOFS)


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
    Status.SUSPENDED: BillingFacts(**SUBSCRIBED, stopped_at=day(99), stop_kind=StopKind.SUSPENDED),
    Status.CANCELED: BillingFacts(**SUBSCRIBED, stopped_at=day(99), stop_kind=StopKind.CANCELED),
}


def _plan(included: bool) -> PlanVersion:
    farm = catalog_plan_version("farm@1")
    assert farm is not None
    flags = ("manual_commands", "assisted_commands", "automatic_policies")
    entitlements = farm.entitlements.model_copy(
        update={
            "sms": farm.entitlements.sms.model_copy(update={"critical": included}),
            **dict.fromkeys(flags, included),
        }
    )
    return farm.model_copy(update={"entitlements": entitlements})


def _lookup(found: BillingStatus | SnapshotGap, included: bool) -> TenantEntitlements | SnapshotGap:
    if isinstance(found, SnapshotGap):
        return found
    snapshot = EntitlementSnapshot(
        tenant_id=TENANT,
        snapshot_version=1,
        plan_version_id="farm@1",
        facts=FACTS[found],
        updated_at=day(0),
    )
    return TenantEntitlements(snapshot, _plan(included))


def _assert_same(
    encoding: Encoding,
    decision: EntitlementDecision,
    found: BillingStatus | SnapshotGap,
    enforce: bool,
    values: list[tuple[z3.ExprRef, z3.ExprRef]],
    *,
    ingestion: bool = False,
) -> None:
    gap = isinstance(found, SnapshotGap)
    bound = [
        (encoding.action, Z_ACTION[decision.action]),
        (encoding.lookup, Z_GAP[found] if gap else FOUND),
        (encoding.status, Z_STATUS[Status.ACTIVE if gap else found]),
        (encoding.enforce, z3.BoolVal(enforce)),
        *values,
    ]
    encoded = encoding.ingestion_verdict() if ingestion else encoding.verdict()
    permitted = encoding.ingestion_permits() if ingestion else encoding.permits()
    verdict = z3.simplify(z3.substitute(encoded, *bound))
    permits = z3.simplify(z3.substitute(permitted, *bound))
    assert verdict.eq(Z_VERDICT[decision.verdict]), decision
    assert z3.is_true(permits) == decision.permits, decision


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("found", [*Status, *SnapshotGap])
def test_the_encoding_agrees_with_the_decision_function(
    found: BillingStatus | SnapshotGap, mode: EnforcementMode
) -> None:
    encoding = Encoding(POLICY)
    enforce = mode is EnforcementMode.ENFORCE
    for included in (False, True):
        lookup = _lookup(found, included)
        for action in set(Action) - {Action.INCREASE_RESOURCE, Action.READ_HISTORY}:
            decision = decide_action(action, lookup, mode, NOW)
            values = [(encoding.included, z3.BoolVal(included))]
            _assert_same(encoding, decision, found, enforce, values)
    limit = _plan(True).entitlements.devices_max
    for net, used, initialized in itertools.product(
        (-1, 0, 1, 2), (-2, limit - 1, limit, limit + 3), (False, True)
    ):
        counter = UsageCounter(
            tenant_id=TENANT,
            dimension=QuotaDimension.DEVICES,
            used=used,
            initialized=initialized,
            version=1,
        )
        decision = decide_resource_change(
            [ResourceChange(QuotaDimension.DEVICES, net, counter)],
            _lookup(found, True),
            mode,
            NOW,
        )
        numbers = ((encoding.net, net), (encoding.used, used), (encoding.limit, limit))
        values = [
            (encoding.initialized, z3.BoolVal(initialized)),
            *[(symbol, z3.IntVal(value)) for symbol, value in numbers],
        ]
        _assert_same(encoding, decision, found, enforce, values)


def _quarters(span: timedelta) -> int:
    return span // timedelta(hours=6)


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("found", [*Status, *SnapshotGap])
def test_the_encoding_agrees_with_the_history_decision(
    found: BillingStatus | SnapshotGap, mode: EnforcementMode
) -> None:
    encoding = Encoding(POLICY)
    enforce = mode is EnforcementMode.ENFORCE
    lookup = _lookup(found, True)
    horizon = timedelta(days=_plan(True).entitlements.history_days)
    window = LAUNCH_PERIODS.history
    tick = timedelta(hours=6)
    stopped = found in STOPPED
    elapsed = (timedelta(days=1), window - tick, window) if stopped else (timedelta(0),)
    for since_stop in elapsed:
        at = day(99) + since_stop if stopped else NOW
        edge = horizon + since_stop
        for age in (timedelta(0), horizon, horizon + tick, edge, edge + tick):
            decision = decide_history_read(at - age, lookup, mode, at)
            spans = (
                (encoding.age, age),
                (encoding.since_stop, since_stop),
                (encoding.horizon, horizon),
                (encoding.window, window),
            )
            values = [(symbol, z3.IntVal(_quarters(span))) for symbol, span in spans]
            _assert_same(encoding, decision, found, enforce, values)


@pytest.mark.parametrize("mode", EnforcementMode)
@pytest.mark.parametrize("found", [*Status, *SnapshotGap])
def test_the_encoding_agrees_with_the_ingestion_decision(
    found: BillingStatus | SnapshotGap, mode: EnforcementMode
) -> None:
    encoding = Encoding(POLICY)
    lookup = _lookup(found, True)
    standing = lookup if isinstance(lookup, SnapshotGap) else lookup.snapshot.facts
    stop = None if isinstance(standing, SnapshotGap) else standing.stopped_at
    assert (stop is not None) == (found in STOPPED)
    tick = timedelta(microseconds=1)
    receipts = (None, day(0), day(99) - tick, day(99), day(99) + tick, NOW)
    for received_at in receipts:
        decision = decide_ingestion(standing, mode, received_at, NOW)
        values = [
            (encoding.stop_recorded, z3.BoolVal(stop is not None)),
            (encoding.receipt_known, z3.BoolVal(received_at is not None)),
            (encoding.stopped_at, z3.IntVal(((stop or day(0)) - day(0)) // tick)),
            (encoding.received_at, z3.IntVal(((received_at or day(0)) - day(0)) // tick)),
        ]
        enforce = mode is EnforcementMode.ENFORCE
        _assert_same(encoding, decision, found, enforce, values, ingestion=True)
