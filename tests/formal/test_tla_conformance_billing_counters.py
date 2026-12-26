import itertools
import re
from collections.abc import Callable

import pytest

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    BillingBasis,
    BillingFacts,
    EnforcementMode,
    EntitlementSnapshot,
    UsageCounter,
    change_usage,
    recount_usage,
)
from limnopulse_core.domain.entitlement_decisions import (
    ResourceChange,
    TenantEntitlements,
    Verdict,
    decide_resource_change,
    tenant_limit,
)
from limnopulse_core.domain.plans import PlanVersion, catalog_plan_version
from limnopulse_core.domain.sms_budget import (
    SmsBudgetPeriod,
    SmsCountry,
    SmsLedger,
    SmsRequest,
    SmsReservation,
    SmsReservationState,
    check_sms,
    new_sms_budget_period,
    record_accepted,
    record_ambiguous,
    record_not_charged,
    release_before_call,
    reserve_sms,
    settle_cost,
    start_provider_call,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text
from tests.support.billing_strategies import TENANT, day

State = dict[str, object]
Step = Callable[[SmsLedger], SmsLedger]
States = SmsReservationState

DEVICES = QuotaDimension.DEVICES
PRICE = 2
SMS_TOTALS = {
    "callsReserved": "calls_reserved",
    "callsStarted": "calls_started",
    "moneyReserved": "monetary_reserved_minor",
    "moneySettled": "monetary_settled_minor",
    "moneyReleased": "monetary_released_minor",
}


def _python(text: str) -> str:
    chosen = re.fullmatch(r"\s*\(?IF (.+?) THEN (.+?) ELSE (.+?)\)?\s*", text)
    if chosen is not None:
        condition, value, other = map(_python, chosen.groups())
        return f"(({value}) if ({condition}) else ({other}))"
    nested = re.fullmatch(r"(.+?)(\(IF .+\))\s*", text)
    if nested is not None:
        return _python(nested.group(1) + "0").removesuffix("0") + _python(nested.group(2))
    guarded = re.fullmatch(r"\s*\w+Guard => (.+)", text)
    text = text if guarded is None else guarded.group(1)
    text = re.sub(r"(?<![<>#=])=(?![=>])", "==", text)
    for symbol, replacement in (("/\\", " and "), ("\\/", " or "), ("~", " not "), ("#", "!=")):
        text = text.replace(symbol, replacement)
    return text.strip()


def _evaluate(text: str, scope: State) -> object:
    guards = dict.fromkeys(re.findall(r"\w+Guard", text), True)
    return eval(_python(text), {"TRUE": True, "FALSE": False, **guards, **scope})


def _action(text: str, name: str) -> str:
    found = re.search(rf"^{name}(?:\([^)]*\))? ==\n(.*?)(?=^\S)", text, re.MULTILINE | re.DOTALL)
    assert found is not None, name
    return found.group(1)


def _after(text: str, name: str, scope: State, variables: set[str]) -> State:
    updates = dict(re.findall(r"/\\ (\w+)' = (.+)$", _action(text, name), re.MULTILINE))
    return {
        variable: _evaluate(updates[variable], scope) if variable in updates else scope[variable]
        for variable in variables
    }


def _line(text: str, name: str, pattern: str) -> str:
    found = re.search(pattern, _action(text, name), re.MULTILINE)
    assert found is not None, (name, pattern)
    return found.group(1)


def _farm() -> PlanVersion:
    plan = catalog_plan_version("farm@1")
    assert plan is not None
    return plan


def _counter(used: int, version: int, initialized: bool) -> UsageCounter | None:
    if version == 0:
        return None
    return UsageCounter(
        tenant_id=TENANT, dimension=DEVICES, used=used, initialized=initialized, version=version
    )


def _counter_state(counter: UsageCounter) -> State:
    return {
        "used": counter.used,
        "version": counter.version,
        "initialized": counter.initialized,
    }


def _admits(counter: UsageCounter | None, net: int) -> bool:
    plan = _farm()
    snapshot = EntitlementSnapshot(
        tenant_id=TENANT,
        snapshot_version=1,
        plan_version_id=plan.plan_version_id,
        facts=BillingFacts(basis=BillingBasis.INTERNAL, plan_assigned_at=day(0)),
        updated_at=day(0),
    )
    change = ResourceChange(DEVICES, net, counter)
    lookup = TenantEntitlements(snapshot, plan)
    decision = decide_resource_change([change], lookup, EnforcementMode.ENFORCE, day(1))
    return decision.verdict is Verdict.ALLOW


def _counter_differences(text: str) -> set[str]:
    found: set[str] = set()
    limit = tenant_limit(_farm().entitlements, DEVICES)
    assert limit is not None
    checked = _line(text, "Admitted", r"LimitGuard => (.+)$")
    fence = _line(text, "EndRecount", r"IF (.+)$")
    grid = itertools.product((0, 1, limit - 1, limit, limit + 1), (0, 1, 2, 7), (False, True))
    for used, version, initialized in grid:
        if version == 0 and (used != 0 or initialized):
            continue
        counter = _counter(used, version, initialized)
        scope: State = {"used": used, "version": version, "initialized": initialized}
        for net in (-1, 0, 1):
            changing: State = {**scope, "Net": lambda _, net=net: net, "w": None}
            expected = _after(text, "Commit", changing, set(scope))
            if _counter_state(change_usage(counter, TENANT, DEVICES, net)) != expected:
                found.add("Commit")
            limited = {**changing, "readLimit": {None: limit}}
            admitted = net <= 0 or bool(_evaluate(checked, limited))
            if _admits(counter, net) != admitted:
                found.add("Admitted")
        for lag, counted in itertools.product((0, 1), (0, 3)):
            read = version - lag
            counting: State = {**scope, "readVersion": read, "counted": counted}
            try:
                recounted = _counter_state(
                    recount_usage(
                        counter,
                        TENANT,
                        DEVICES,
                        read_version=None if read == 0 else read,
                        counted=counted,
                    )
                )
            except ConflictError:
                recounted = scope
            wins = _evaluate(fence, counting)
            expected = _after(text, "EndRecount", counting, set(scope)) if wins else scope
            if recounted != expected:
                found.add("EndRecount")
    return found


def test_the_usage_counter_follows_the_spec() -> None:
    assert _counter_differences(spec_text(FORMAL / "QuotaCounter.tla")) == set()


@pytest.mark.parametrize(
    ("original", "planted", "action"),
    [
        ("/\\ version' = version + 1\n", "/\\ version' = version\n", "EndRecount"),
        ("/\\ used' = counted\n", "/\\ used' = used\n", "EndRecount"),
        ("/\\ initialized' = TRUE\n", "/\\ initialized' = initialized\n", "EndRecount"),
        ("version = readVersion\n", "version # readVersion\n", "EndRecount"),
        ("used' = used + Net(w)", "used' = used - Net(w)", "Commit"),
        ("VersionGuard \\/ Net(w) # 0", "Net(w) # 0", "Commit"),
        ("used + Net(w) <= readLimit[w]", "used + Net(w) < readLimit[w]", "Admitted"),
        ("(InitializedGuard /\\ ~initialized) \\/ ", "", "Admitted"),
    ],
)
def test_a_planted_change_of_the_quota_spec_is_noticed(
    original: str, planted: str, action: str
) -> None:
    text = spec_text(FORMAL / "QuotaCounter.tla")
    assert text.count(original) == 1, original

    assert _counter_differences(text.replace(original, planted)) == {action}


def _period(totals: State) -> SmsBudgetPeriod:
    plan = _farm()
    return new_sms_budget_period(TENANT, "2027-01", plan).model_copy(
        update={
            "message_limit": 3,
            "monetary_limit_minor": 9,
            "max_price_per_message_minor": PRICE,
            **{field: totals[name] for name, field in SMS_TOTALS.items()},
        }
    )


def _totals(period: SmsBudgetPeriod) -> State:
    return {name: getattr(period, field) for name, field in SMS_TOTALS.items()}


def _sms_steps(cost: int) -> list[tuple[str, States, str | None, Step]]:
    started = States.PROVIDER_CALL_STARTED
    settled = [
        ("Settle", state, None, lambda ledger: settle_cost(ledger, cost))
        for state in (started, States.ACCEPTED, States.AMBIGUOUS)
    ]
    return [
        ("Start", States.RESERVED, None, start_provider_call),
        ("Release", States.RESERVED, None, release_before_call),
        ("Record", started, "accepted", record_accepted),
        ("Record", started, "ambiguous", record_ambiguous),
        ("Record", started, "not_charged", record_not_charged),
        *settled,
    ]


def _sms_differences(text: str) -> set[str]:
    found: set[str] = set()
    fits = [
        part.strip() for part in re.split(r"^ {4}/\\", _action(text, "Fits"), flags=re.MULTILINE)
    ]
    frees = _definition(text, "FreesMoney")
    request = SmsRequest(True, "BR", frozenset({SmsCountry.BR}), PRICE)
    for reserved, started, settled, cost in itertools.product(
        range(3), range(3), (0, 3, 5), range(4)
    ):
        scope: State = {
            "callsReserved": reserved,
            "callsStarted": started,
            "moneyReserved": PRICE * (reserved + started),
            "moneySettled": settled,
            "moneyReleased": 1,
            "Price": PRICE,
            "CallLimit": 3,
            "MoneyLimit": 9,
            "cost": {None: cost},
            "r": None,
        }
        period = _period(scope)
        admitted = all(_evaluate(part, scope) for part in fits if part)
        if (check_sms(period, request) is None) != admitted:
            found.add("Fits")
        ledger = reserve_sms(period, "reservation", request)
        if isinstance(ledger, SmsLedger) and _totals(ledger.period) != _after(
            text, "Reserve", scope, set(SMS_TOTALS)
        ):
            found.add("Reserve")
        for action, state, answer, step in _sms_steps(cost):
            if (reserved if state is States.RESERVED else started) == 0:
                continue
            before = SmsLedger(
                period,
                SmsReservation(
                    reservation_id="reservation",
                    tenant_id=TENANT,
                    period="2027-01",
                    amount_minor=PRICE,
                    state=state,
                ),
            )
            taken: State = {**scope, "next": answer}
            taken["FreesMoney"] = lambda _, taken=taken: _evaluate(frees, taken)
            expected = _after(text, action, taken, set(SMS_TOTALS))
            if _totals(step(before).period) != expected:
                found.add(action)
    return found


def _definition(text: str, name: str) -> str:
    found = re.search(rf"^{name}\(\w+\) == (.+)$", text, re.MULTILINE)
    assert found is not None, name
    return found.group(1)


def test_the_sms_budget_follows_the_spec() -> None:
    assert _sms_differences(spec_text(FORMAL / "SmsBudget.tla")) == set()


@pytest.mark.parametrize(
    ("original", "planted", "action"),
    [
        ("Fits ==\n    /\\ callsReserved + callsStarted", "Fits ==\n    /\\ callsReserved", "Fits"),
        ("Price <= MoneyLimit\n\n", "Price < MoneyLimit\n\n", "Fits"),
        ("moneyReserved' = moneyReserved + Price", "moneyReserved' = moneyReserved", "Reserve"),
        ("callsStarted' = callsStarted + 1", "callsStarted' = callsStarted", "Start"),
        ("moneyReleased' = moneyReleased + Price\n", "moneyReleased' = moneyReleased\n", "Release"),
        ("~CallCountGuard THEN", "CallCountGuard THEN", "Record"),
        ('FreesMoney(next) == next = "not_charged"', "FreesMoney(next) == FALSE", "Record"),
        (
            "moneySettled' = moneySettled + cost[r]",
            "moneySettled' = moneySettled + Price",
            "Settle",
        ),
        ("THEN Price - cost[r] ELSE 0", "THEN 0 ELSE 0", "Settle"),
    ],
)
def test_a_planted_change_of_the_sms_spec_is_noticed(
    original: str, planted: str, action: str
) -> None:
    text = spec_text(FORMAL / "SmsBudget.tla")
    assert text.count(original) == 1, original

    assert _sms_differences(text.replace(original, planted)) == {action}
