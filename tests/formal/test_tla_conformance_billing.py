import itertools
import re
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis import strategies as st

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingAccount,
    BillingBasis,
    BillingFacts,
    BillingPeriods,
    BillingStatus,
    InvoiceFacts,
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    effective_status,
    notice_is_due,
    reconcile,
    record_notice,
    stop_is_allowed,
    stop_schedule,
)
from limnopulse_core.domain.sms_budget import SMS_RESERVATION_TRANSITIONS, SmsReservationState
from tests.formal.test_tla_conformance_credentials import FORMAL, pair_set, spec_text, string_set
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.billing_strategies import (
    DAY_ZERO,
    evidence,
    invoice,
    subscription,
    trial_account,
)
from tests.support.tla_expression import TlaModule, Value

SPEC = FORMAL / "BillingConvergence.tla"
SMS_SPEC = FORMAL / "SmsBudget.tla"
SPECS = {"BillingConvergence": 14, "ConflictRetry": 4, "QuotaCounter": 7, "SmsBudget": 10}
OPERATORS = ("RestrictedFrom", "Status", "StopDue", "StopKind", "NoticeDue", "StopAllowed")
PERIOD_CONSTANTS = {
    "trial": "TrialTicks",
    "grace": "GraceTicks",
    "restricted": "RestrictedTicks",
    "notice": "NoticeTicks",
    "settling": "SettlingTicks",
}
FIELDS = {
    "trialStartedAt": "trial_started_at",
    "paidThrough": "paid_through",
    "endedAt": "ended_at",
    "unpaidAt": "unpaid_at",
    "settledAt": "settled_at",
    "noticeAt": "notice_at",
    "stoppedAt": "stopped_at",
}
DISTINCT_PERIODS = {
    "TrialTicks": "5",
    "GraceTicks": "3",
    "RestrictedTicks": "4",
    "NoticeTicks": "1",
    "SettlingTicks": "2",
}
Operators = dict[str, Callable[..., object]]


def _expression(text: str) -> str:
    text = re.sub(r"\w+Guard =>", "", text)
    text = re.sub(r"(?<![<>#=])=(?!=)", "==", text)
    for symbol, replacement in (("/\\", " and "), ("\\/", " or "), ("~", " not "), ("#", "!=")):
        text = text.replace(symbol, replacement)
    return text


def _translated(body: str) -> str:
    chain = re.split(r"\bELSE IF\b|\bELSE\b", re.sub(r"^\s*IF\b", "", body))
    if len(chain) == 1:
        conjuncts = re.split(r"^ {4}/\\", body, flags=re.MULTILINE)[1:]
        return " and ".join(f"({_expression(part).strip()})" for part in conjuncts)
    *cases, last = chain
    result = f"({_expression(last).strip()})"
    for case in reversed(cases):
        condition, value = case.split("THEN")
        result = f"({_expression(value).strip()} if {_expression(condition)} else {result})"
    return result


def spec_operators(text: str, constants: dict[str, str]) -> Operators:
    scope: dict[str, object] = {
        "Never": int(re.search(r"^Never == (\d+)$", text, re.MULTILINE).group(1)),
        "Max": max,
        **{name: int(constants[name]) for name in PERIOD_CONSTANTS.values()},
    }
    for name in OPERATORS:
        found = re.search(
            rf"^{name}\(([^)]*)\) ==\n(.*?)(?=^\S)", text, flags=re.MULTILINE | re.DOTALL
        )
        assert found is not None, name
        source = " ".join(_translated(found.group(2)).split())
        scope[name] = eval(f"lambda {found.group(1)}: {source}", scope)
    return {name: scope[name] for name in OPERATORS}


def _instant(tick: int) -> datetime:
    return DAY_ZERO + timedelta(days=tick)


def _periods(constants: dict[str, str]) -> BillingPeriods:
    ticks = {
        field: timedelta(days=int(constants[name])) for field, name in PERIOD_CONSTANTS.items()
    }
    return BillingPeriods(**ticks, history=timedelta(days=30))


def _distinct_constants() -> dict[str, str]:
    return {**config_constants(SPEC), **DISTINCT_PERIODS}


def _grid(never: int) -> Iterator[SimpleNamespace]:
    maybe = (never, 0, 2, 3)
    stops = [(never, "none"), (4, "suspended"), (4, "canceled")]
    for notice, (stopped, kind) in itertools.product((never, 1, 3, 6), stops):
        common = {"noticeAt": notice, "stoppedAt": stopped, "stopKind": kind}
        blank = dict.fromkeys(("paidThrough", "endedAt", "unpaidAt", "settledAt"), never)
        for start in (0, 1):
            yield SimpleNamespace(
                basis="trial", trialStartedAt=start, endReason="none", **{**blank, **common}
            )
        ends = [
            (never, "none"),
            *itertools.product((0, 2, 3), ("customer", "non_payment", "other")),
        ]
        for paid, (ended, reason), unpaid, settled in itertools.product(
            (0, 2, 4), ends, maybe, maybe
        ):
            yield SimpleNamespace(
                basis="subscription",
                trialStartedAt=0,
                paidThrough=paid,
                endedAt=ended,
                endReason=reason,
                unpaidAt=unpaid,
                settledAt=settled,
                **common,
            )


def _facts(account: SimpleNamespace, never: int) -> BillingFacts:
    instants = {
        field: None if getattr(account, name) == never else _instant(getattr(account, name))
        for name, field in FIELDS.items()
    }
    subscribed = account.basis == "subscription"
    return BillingFacts(
        basis=BillingBasis(account.basis),
        subscribed_at=_instant(0) if subscribed else None,
        last_payment_at=_instant(0) if subscribed else None,
        end_reason=None if account.endReason == "none" else SubscriptionEnd(account.endReason),
        stop_kind=None if account.stopKind == "none" else StopKind(account.stopKind),
        **instants,
    )


def _differences(operators: Operators, periods: BillingPeriods, never: int) -> set[str]:
    found: set[str] = set()
    for account in _grid(never):
        facts = _facts(account, never)
        schedule = stop_schedule(facts, periods)
        due = never if schedule is None else (schedule.due_at - DAY_ZERO).days
        if operators["StopDue"](account) != due:
            found.add("StopDue")
        if schedule is not None and operators["StopKind"](account) != schedule.kind.value:
            found.add("StopKind")
        for tick in range(15):
            at = _instant(tick)
            if operators["Status"](account, tick) != effective_status(facts, at, periods).value:
                found.add("Status")
            if operators["NoticeDue"](account, tick) != notice_is_due(facts, at, periods):
                found.add("NoticeDue")
            for lag, settling in itertools.product((0, 1), (False, True)):
                allowed = stop_is_allowed(
                    facts, at - timedelta(days=lag), at, settling=settling, periods=periods
                )
                if operators["StopAllowed"](account, tick - lag, tick, settling) != allowed:
                    found.add("StopAllowed")
    return found


def test_the_status_function_follows_the_spec() -> None:
    constants = _distinct_constants()
    operators = spec_operators(spec_text(SPEC), constants)

    assert _differences(operators, _periods(constants), 1000) == set()


@pytest.mark.parametrize(
    ("original", "planted", "operator"),
    [
        ("a.unpaidAt + GraceTicks", "a.unpaidAt + TrialTicks", "Status"),
        ("t >= RestrictedFrom(a) THEN", "t > RestrictedFrom(a) THEN", "Status"),
        ('a.endReason = "customer" THEN Never', 'a.endReason = "other" THEN Never', "Status"),
        ("Max(a.paidThrough, a.settledAt)", "a.paidThrough", "Status"),
        ("Max(a.paidThrough, a.endedAt)", "a.endedAt", "StopDue"),
        ("RestrictedFrom(a) + RestrictedTicks", "RestrictedFrom(a) + GraceTicks", "StopDue"),
        ("t >= a.noticeAt + NoticeTicks", "t >= a.noticeAt", "StopAllowed"),
        ("observed >= StopDue(a)\n", "t >= StopDue(a)\n", "StopAllowed"),
        ("StopDue(a) + SettlingTicks", "StopDue(a)", "StopAllowed"),
        ("StopDue(a) - NoticeTicks", "StopDue(a)", "NoticeDue"),
        (
            'THEN "suspended"\n    ELSE "canceled"',
            'THEN "canceled"\n    ELSE "canceled"',
            "StopKind",
        ),
    ],
)
def test_a_planted_change_of_the_spec_is_noticed(
    original: str, planted: str, operator: str
) -> None:
    constants = _distinct_constants()
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    operators = spec_operators(text.replace(original, planted), constants)

    assert operator in _differences(operators, _periods(constants), 1000)


def test_the_spec_names_the_statuses_and_reasons_of_the_domain() -> None:
    assert string_set(SPEC, "Statuses") == {status.value for status in BillingStatus}
    assert string_set(SPEC, "Reasons") - {"none"} == {reason.value for reason in SubscriptionEnd}


def test_the_modelled_periods_keep_the_order_of_the_launch_periods() -> None:
    modelled = {
        path.name: config_constants(path) for path in FORMAL.glob("BillingConvergence*.cfg")
    }
    for name, constants in {**modelled, "distinct": DISTINCT_PERIODS}.items():
        periods = _periods(constants)
        assert periods.notice < periods.restricted < periods.trial + periods.grace, name
        assert periods.settling <= periods.grace < periods.restricted, name
    launch = LAUNCH_PERIODS
    assert launch.notice < launch.restricted < launch.trial + launch.grace
    assert launch.settling <= launch.grace < launch.restricted


def test_the_sms_reservation_transitions_match_the_spec() -> None:
    transitions = {
        (state.value, target.value)
        for state, targets in SMS_RESERVATION_TRANSITIONS.items()
        for target in targets
    }

    assert pair_set(SMS_SPEC, "ReservationTransitions") == transitions
    assert string_set(SMS_SPEC, "ReservationStates") - {"none"} == {
        state.value for state in SmsReservationState
    }


def _guards(module: str) -> set[str]:
    return set(
        re.findall(r"^\s+(\w+Guard),?$", spec_text(FORMAL / f"{module}.tla"), flags=re.MULTILINE)
    )


@pytest.mark.parametrize("module", SPECS)
def test_every_passing_configuration_enables_every_guard(module: str) -> None:
    guards = _guards(module)
    passing = sorted(FORMAL.glob(f"{module}*.cfg"))

    assert len(guards) == SPECS[module]
    assert {f"{module}.cfg", f"{module}.Liveness.cfg"} <= {path.name for path in passing}
    for path in passing:
        constants = config_constants(path)
        assert {constants[guard] for guard in guards} == {"TRUE"}, path.name


@pytest.mark.parametrize("module", SPECS)
def test_every_guard_and_every_witness_has_an_expected_failure(module: str) -> None:
    mutants = [
        path.read_text(encoding="utf-8")
        for path in sorted((FORMAL / "expect-fail").glob(f"{module}.*.cfg"))
    ]
    removed = {
        guard
        for text in mutants
        for guard in re.findall(r"^\s*(\w+Guard) = FALSE$", text, flags=re.MULTILINE)
    }
    witnesses = set(
        re.findall(r"^(Never[A-Z]\w+) ==", spec_text(FORMAL / f"{module}.tla"), flags=re.MULTILINE)
    )
    expected = {re.match(r"\\\* expect: (\w+)\n", text).group(1) for text in mutants}

    assert removed == _guards(module)
    assert witnesses and witnesses <= expected


COMPARED = ("unpaidAt", "settledAt", "noticeAt", "stoppedAt", "endedAt", "paidThrough")
CHARGE_STATES = ("overdue", "settling", "failed")
ADVANCES = {
    "start": (("overdue",), "settling"),
    "fail": (("overdue", "settling"), "failed"),
    "retry": (("failed",), "retrying"),
}


@dataclass(frozen=True)
class Charge:
    number: int
    due: int
    state: str


@dataclass(frozen=True)
class Held:
    provider: dict[str, Value]
    evidence: ProviderEvidence
    observed: int


@dataclass(frozen=True)
class World:
    provider: dict[str, Value]
    account: dict[str, Value]
    billing: BillingAccount
    open: tuple[Charge, ...] = ()
    closed: tuple[InvoiceFacts, ...] = ()
    held: Held | None = None
    issued: int = 0
    now: int = 0


class Differential:
    def __init__(self, module: TlaModule, constants: dict[str, str]) -> None:
        self.module = module
        self.periods = _periods(constants)
        self.period = int(constants["PeriodTicks"])
        self.never = module.value("Never")
        self.reached: Counter[str] = Counter()

    def start(self) -> World:
        provider = self.module.value("NoProvider")
        account = self.module.value("Trial")
        assert isinstance(provider, dict) and isinstance(account, dict)
        return World(provider, account, trial_account())

    def run(self, history: list[str]) -> None:
        world = self.start()
        for position, event in enumerate(history):
            world = self.apply(world, event)
            if event in ("pass", "write", "notice"):
                self.compare(world, history[: position + 1])

    def apply(self, world: World, event: str) -> World:
        kind, _, argument = event.partition(":")
        if kind == "tick":
            return replace(world, now=world.now + 1)
        if kind == "retrieve":
            return self.retrieve(world)
        if kind == "write":
            return self.write(world)
        if kind == "pass":
            return self.write(self.retrieve(world))
        if kind == "notice":
            return self.notice(world)
        if kind == "confirm":
            return self.confirm(world)
        if world.provider["sub"] == "none":
            return world
        if kind in ("renew", "second"):
            return self.charge(world, kind, argument)
        if kind == "end":
            return self.end(world, argument)
        index = int(argument)
        if index >= len(world.open):
            return world
        if kind in ("pay", "void"):
            return self.settle(world, index, paid=kind == "pay")
        sources, target = ADVANCES[kind]
        if world.open[index].state not in sources:
            return world
        charges = list(world.open)
        charges[index] = replace(charges[index], state=target)
        return self.with_charges(world, tuple(charges))

    def with_charges(self, world: World, charges: tuple[Charge, ...], **changes: Value) -> World:
        states = [charge.state for charge in charges] + ["none", "none"]
        provider = {**world.provider, **changes, "debt": states[0], "second": states[1]}
        return replace(world, provider=provider, open=charges)

    def confirm(self, world: World) -> World:
        if world.provider["sub"] != "none":
            return world
        paid_through = world.now + self.period
        provider = {
            **world.provider,
            "sub": "live",
            "paidThrough": paid_through,
            "generation": 1,
            "payments": 1,
            "settlements": 1,
            "paidAt": world.now,
            "closedAt": world.now,
        }
        first = invoice(
            0,
            InvoiceState.PAID,
            first=True,
            period_end=paid_through,
            due=world.now,
            settled=world.now,
        )
        return replace(world, provider=provider, closed=(first,), issued=1)

    def charge(self, world: World, kind: str, state: str) -> World:
        provider = world.provider
        if kind == "renew":
            paid_through = provider["paidThrough"]
            assert isinstance(paid_through, int)
            enabled = provider["sub"] == "live" and not world.open and world.now >= paid_through
        else:
            enabled = provider["sub"] == "live" and len(world.open) == 1
        if not enabled:
            return world
        added = Charge(world.issued, world.now, state)
        return self.with_charges(replace(world, issued=world.issued + 1), (*world.open, added))

    def end(self, world: World, reason: str) -> World:
        if world.provider["sub"] != "live":
            return world
        unpaid = self.module.value("UnpaidDebts")
        assert isinstance(unpaid, frozenset)
        if reason == "non_payment" and not any(charge.state in unpaid for charge in world.open):
            return world
        provider = {**world.provider, "sub": "ended", "endReason": reason, "endedAt": world.now}
        return replace(world, provider=provider)

    def settle(self, world: World, index: int, *, paid: bool) -> World:
        provider = world.provider
        ended = provider["sub"] == "ended"
        if ended and provider["endedAt"] == world.now:
            return world
        if paid and provider["paidAt"] == world.now:
            return world
        charge = world.open[index]
        settlements, payments, paid_through = (
            provider["settlements"],
            provider["payments"],
            provider["paidThrough"],
        )
        assert isinstance(settlements, int)
        assert isinstance(payments, int)
        assert isinstance(paid_through, int)
        changes: dict[str, Value] = {
            "settlements": settlements + 1,
            "settledLate": ended,
            "closedAt": world.now,
        }
        if paid:
            paid_through += self.period
            changes |= {"paidThrough": paid_through, "payments": payments + 1, "paidAt": world.now}
        closed = invoice(
            charge.number,
            InvoiceState.PAID if paid else InvoiceState.VOID,
            period_end=paid_through,
            due=charge.due,
            settled=world.now,
        )
        remaining = world.open[:index] + world.open[index + 1 :]
        return self.with_charges(
            replace(world, closed=(*world.closed, closed)), remaining, **changes
        )

    def retrieve(self, world: World) -> World:
        provider = world.provider
        if provider["sub"] == "none":
            return replace(world, held=Held(provider, evidence(world.now), world.now))
        ended_at, reason = provider["endedAt"], provider["endReason"]
        assert isinstance(ended_at, int)
        open_invoices = [
            invoice(
                charge.number,
                failed=charge.state in ("failed", "retrying"),
                settling=charge.state in ("settling", "retrying"),
                period_end=charge.due,
                due=charge.due,
            )
            for charge in world.open
        ]
        facts = subscription(
            *world.closed,
            *open_invoices,
            ended=None if ended_at == self.never else ended_at,
            reason=None if reason == "none" else SubscriptionEnd(str(reason)),
        )
        return replace(world, held=Held(provider, evidence(world.now, facts), world.now))

    def write(self, world: World) -> World:
        held = world.held
        if held is None:
            return world
        account = self.module.value("Pass", world.account, held.provider, held.observed, world.now)
        assert isinstance(account, dict)
        billing = reconcile(world.billing, held.evidence, _instant(world.now), self.periods)
        self.observe(world, held, account)
        return replace(world, account=account, billing=billing, held=None)

    def observe(self, world: World, held: Held, account: dict[str, Value]) -> None:
        unpaid_at = world.account["unpaidAt"]
        states = {held.provider["debt"], held.provider["second"]}
        if held.observed < world.now:
            self.reached["late write"] += 1
        if account["stoppedAt"] != world.account["stoppedAt"]:
            before, after = world.account["stopKind"], account["stopKind"]
            self.reached[f"stop {before} to {after}"] += 1
        if unpaid_at == self.never or "settling" not in states:
            return
        paid_at = held.provider["paidAt"]
        assert isinstance(paid_at, int) and isinstance(unpaid_at, int)
        if paid_at == unpaid_at:
            self.reached["paid on the unpaid date"] += 1
        if paid_at > unpaid_at and account["unpaidAt"] == self.never:
            self.reached["cleared by an earlier payment"] += 1

    def notice(self, world: World) -> World:
        at = _instant(world.now)
        due = self.module.value("NoticeDue", world.account, world.now)
        assert due == notice_is_due(world.billing.facts, at, self.periods)
        if not due:
            return world
        return replace(
            world,
            account={**world.account, "noticeAt": world.now},
            billing=record_notice(world.billing, at, self.periods),
            held=None,
        )

    def compare(self, world: World, history: list[str]) -> None:
        facts = world.billing.facts
        modelled = {name: world.account[name] for name in COMPARED}
        actual = {
            name: self.never if value is None else (value - DAY_ZERO).days
            for name, value in ((name, getattr(facts, FIELDS[name])) for name in COMPARED)
        }
        modelled["stopKind"] = world.account["stopKind"]
        actual["stopKind"] = "none" if facts.stop_kind is None else facts.stop_kind.value
        modelled["status"] = self.module.value("Status", world.account, world.now)
        actual["status"] = effective_status(facts, _instant(world.now), self.periods).value
        assert modelled == actual, history


_OWING = ("confirm", "tick", "tick", "renew:overdue")
_SUSPENDED = (*_OWING, "pass", *("tick",) * 6, "notice", "tick", "pass")
_ENDED_WITH_TWO_CHARGES = (
    *("confirm", "tick", "tick", "renew:settling", "second:settling", "end:other"),
    *("tick", "tick", "tick", "pass", "fail:0", "fail:1", "pass"),
)
PREFIXES: tuple[tuple[str, ...], ...] = (
    (),
    (*_OWING, "second:overdue", "pass"),
    (*_OWING, "second:overdue", "pass", "tick", "pay:0", "pass"),
    (*_OWING, "second:overdue", "pass", "tick", "pay:0", "start:0", "pass"),
    (*_OWING, "second:overdue", "pass", "tick", "pay:0", "pass", "start:0", "pass"),
    (*_OWING, "second:overdue", "retrieve", "pay:0", "tick", "write"),
    (*_OWING, "retrieve", "tick", "tick", "write"),
    (*_OWING, "pass", *("tick",) * 6, "notice"),
    (*_OWING, "pass", "end:customer", "tick", "pay:0"),
    ("confirm", "end:customer", "tick", "tick", "tick", "pass"),
    (*_OWING, "second:overdue", "pass", "pay:0", "start:0", "pass"),
    (*_OWING, "second:overdue", "pass", "tick", "pay:0", "pass", "end:customer", "tick", "pass"),
    _SUSPENDED,
    (*_SUSPENDED, "tick", "pay:0", "end:customer"),
    (*_SUSPENDED, "end:customer", "tick", "pay:0"),
    _ENDED_WITH_TWO_CHARGES,
    (*_ENDED_WITH_TWO_CHARGES, "pay:0", "pass", "notice", "tick", "pass", "void:0"),
)
EVENTS = (
    *("tick",) * 6,
    *("pass",) * 6,
    *("retrieve", "write") * 2,
    *("notice",) * 2,
    "confirm",
    *(f"{kind}:{state}" for kind in ("renew", "second") for state in CHARGE_STATES),
    *(f"{kind}:{index}" for kind in (*ADVANCES, "pay", "void") for index in (0, 1)),
    *(f"end:{reason.value}" for reason in SubscriptionEnd),
)


def _run_histories(differential: Differential, *, examples: int, derandomize: bool) -> None:
    @settings(
        max_examples=examples,
        deadline=None,
        database=None,
        derandomize=derandomize,
        report_multiple_bugs=False,
        phases=[Phase.generate],
        suppress_health_check=list(HealthCheck),
    )
    @given(st.sampled_from(PREFIXES), st.lists(st.sampled_from(EVENTS), max_size=16))
    def check(prefix: tuple[str, ...], suffix: list[str]) -> None:
        differential.run([*prefix, *suffix, "pass"])

    check()


def _differential(text: str, constants: dict[str, str] | None = None) -> Differential:
    constants = constants or config_constants(SPEC)
    return Differential(TlaModule(text, constants), constants)


def test_reconcile_follows_the_pass_of_the_spec() -> None:
    differential = _differential(spec_text(SPEC), _distinct_constants())

    _run_histories(differential, examples=2000, derandomize=True)

    floors = {
        "late write": 100,
        "paid on the unpaid date": 8,
        "cleared by an earlier payment": 100,
        "stop none to suspended": 200,
        "stop none to canceled": 25,
        "stop suspended to canceled": 25,
    }
    for situation, floor in floors.items():
        assert differential.reached[situation] >= floor, differential.reached


STOPPED_ENDED_VOIDED = (
    *_OWING,
    "pass",
    "tick",
    "tick",
    "notice",
    "tick",
    "pass",
    "end:customer",
    "tick",
    "void:0",
    "pass",
)


def test_a_stopped_account_keeps_its_notice_when_the_ended_debt_is_voided() -> None:
    differential = _differential(spec_text(SPEC))

    differential.run(list(STOPPED_ENDED_VOIDED))


def test_a_notice_reset_by_the_kind_of_a_stop_that_is_not_due_is_noticed() -> None:
    original = "StopDue(folded) = Never \\/ StopKind(folded)"
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    differential = _differential(text.replace(original, "StopKind(folded)"))

    with pytest.raises(AssertionError):
        differential.run(list(STOPPED_ENDED_VOIDED))


SUSPENDED_PAID_AND_ENDED = (
    *_OWING,
    *("pass", "tick", "tick", "notice", "tick", "pass"),
    *("tick", "pay:0", "end:customer", "pass"),
)
PAID_BEFORE_THE_STOP_THEN_VOIDED = (
    *_ENDED_WITH_TWO_CHARGES,
    *("pay:0", "pass", "notice", "tick", "pass", "tick", "void:0", "pass"),
)


CLEARED_AFTER_THE_END_WITHOUT_A_SETTLEMENT = (
    *_OWING,
    *("second:overdue", "pass", "tick", "pay:0", "pass", "end:customer", "tick", "pass"),
    *("pay:1", "retrieve", "start:0", "pass", "pass"),
)


def _last_account(differential: Differential, history: tuple[str, ...]) -> dict[str, Value]:
    differential.run(list(history))
    world = differential.start()
    for event in history:
        world = differential.apply(world, event)
    return world.account


@pytest.mark.parametrize(
    ("history", "stopped_at", "kind"),
    [
        (SUSPENDED_PAID_AND_ENDED, 6, "canceled"),
        (PAID_BEFORE_THE_STOP_THEN_VOIDED, 6, "suspended"),
        (CLEARED_AFTER_THE_END_WITHOUT_A_SETTLEMENT, 1000, "none"),
    ],
)
def test_a_pinned_history_ends_in_the_stop_of_the_spec(
    history: tuple[str, ...], stopped_at: int, kind: str
) -> None:
    account = _last_account(_differential(spec_text(SPEC)), history)

    assert (account["stoppedAt"], account["stopKind"]) == (stopped_at, kind)


def test_a_payment_forgotten_before_the_stop_is_noticed() -> None:
    original = "!.paidThrough = s.paidThrough, !.payments = s.payments,"
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    differential = _differential(text.replace(original, "!.paidThrough = s.paidThrough,"))

    with pytest.raises(AssertionError):
        differential.run(list(PAID_BEFORE_THE_STOP_THEN_VOIDED))


def test_a_cancellation_after_arrears_is_noticed() -> None:
    original = "/\\ EarnedRestrictionGuard"
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    differential = _differential(text.replace(original, "/\\ FALSE"))

    with pytest.raises(AssertionError):
        differential.run(list(CLEARED_AFTER_THE_END_WITHOUT_A_SETTLEMENT))


@pytest.mark.parametrize(
    ("original", "planted"),
    [
        ("/\\ ~PaidSince(a, s)", "/\\ TRUE"),
        ("PaymentThatCounts(s) > a.unpaidAt", "PaymentThatCounts(s) >= a.unpaidAt"),
        ("!.noticeAt = b.noticeAt, !.stoppedAt = b.stoppedAt", "!.stoppedAt = b.stoppedAt"),
        ("THEN t ELSE b.settledAt", "THEN s.endedAt ELSE b.settledAt"),
        ("!.unpaidAt = b.unpaidAt,", "!.unpaidAt = observed,"),
        ("THEN observed ELSE s.paidThrough", "THEN t ELSE s.paidThrough"),
    ],
)
def test_a_planted_change_of_the_pass_is_noticed(original: str, planted: str) -> None:
    text = spec_text(SPEC)
    assert text.count(original) == 1, original

    with pytest.raises(AssertionError):
        _run_histories(
            _differential(text.replace(original, planted), _distinct_constants()),
            examples=1500,
            derandomize=True,
        )


_CANCELED_WITH_SETTLING_CHARGES = (
    *("confirm", "tick", "tick", "renew:settling", "second:settling", "end:customer"),
    *("tick", "pass"),
)
PAID_WHILE_ANOTHER_IS_OPEN_THEN_VOIDED = (
    *_CANCELED_WITH_SETTLING_CHARGES,
    *("pay:0", "fail:0", "pass", "void:0", "pass"),
)
PAID_AND_VOIDED_IN_ONE_PASS = (
    *_CANCELED_WITH_SETTLING_CHARGES,
    *("pay:0", "fail:0", "void:0", "pass"),
)
VOIDED_THEN_THE_OTHER_PAID = (
    *_CANCELED_WITH_SETTLING_CHARGES,
    *("fail:1", "void:1", "pass", "pay:0", "pass"),
)
VOIDED_WITHOUT_A_PAYMENT = (
    *_CANCELED_WITH_SETTLING_CHARGES,
    *("void:0", "fail:0", "pass", "void:0", "pass"),
)


@pytest.mark.parametrize(
    ("history", "stopped_at", "kind", "status"),
    [
        (PAID_WHILE_ANOTHER_IS_OPEN_THEN_VOIDED, 1000, "none", "active"),
        (PAID_AND_VOIDED_IN_ONE_PASS, 1000, "none", "active"),
        (VOIDED_THEN_THE_OTHER_PAID, 1000, "none", "active"),
        (VOIDED_WITHOUT_A_PAYMENT, 3, "canceled", "canceled"),
    ],
)
def test_a_payment_beside_an_open_charge_counts_once_that_charge_is_voided(
    history: tuple[str, ...], stopped_at: int, kind: str, status: str
) -> None:
    differential = _differential(spec_text(SPEC))

    account = _last_account(differential, history)

    assert (account["stoppedAt"], account["stopKind"]) == (stopped_at, kind)
    assert differential.module.value("Status", account, history.count("tick")) == status


def test_a_stopped_account_that_takes_the_payment_of_a_new_debt_is_noticed() -> None:
    original = "extended == IF b.stoppedAt # Never THEN b"
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    differential = _differential(text.replace(original, "extended == IF FALSE THEN b"))

    with pytest.raises(AssertionError):
        differential.run(list(PAID_WHILE_ANOTHER_IS_OPEN_THEN_VOIDED))
