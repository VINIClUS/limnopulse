import itertools
import re
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingPeriods,
    BillingStatus,
    StopKind,
    SubscriptionEnd,
    effective_status,
    notice_is_due,
    stop_is_allowed,
    stop_schedule,
)
from limnopulse_core.domain.sms_budget import SMS_RESERVATION_TRANSITIONS, SmsReservationState
from tests.formal.test_tla_conformance_credentials import FORMAL, pair_set, spec_text, string_set
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.billing_strategies import DAY_ZERO

SPEC = FORMAL / "BillingConvergence.tla"
SMS_SPEC = FORMAL / "SmsBudget.tla"
SPECS = {"BillingConvergence": 10, "QuotaCounter": 7, "SmsBudget": 6}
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


def _grid(never: int) -> Iterator[SimpleNamespace]:
    maybe = (never, 0, 2, 3)
    stops = [(never, "none"), (4, "suspended"), (4, "canceled")]
    for notice, (stopped, kind) in itertools.product((never, 1, 3), stops):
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
        for tick in range(9):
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
    constants = config_constants(SPEC)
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
    constants = config_constants(SPEC)
    text = spec_text(SPEC)
    assert text.count(original) == 1, original
    operators = spec_operators(text.replace(original, planted), constants)

    assert operator in _differences(operators, _periods(constants), 1000)


def test_the_spec_names_the_statuses_and_reasons_of_the_domain() -> None:
    assert string_set(SPEC, "Statuses") == {status.value for status in BillingStatus}
    assert string_set(SPEC, "Reasons") - {"none"} == {reason.value for reason in SubscriptionEnd}


def test_the_modelled_periods_keep_the_order_of_the_launch_periods() -> None:
    for path in sorted(FORMAL.glob("BillingConvergence*.cfg")):
        periods = _periods(config_constants(path))
        assert periods.notice < periods.restricted < periods.trial + periods.grace, path.name
        assert periods.settling <= periods.grace < periods.restricted, path.name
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
