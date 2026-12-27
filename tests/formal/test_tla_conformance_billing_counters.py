import asyncio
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
    StopKind,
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
from tests.support.billing_fakes import InMemoryBillingStore
from tests.support.billing_strategies import TENANT, day

State = dict[str, object]
Step = Callable[[SmsLedger], SmsLedger]
States = SmsReservationState

DEVICES = QuotaDimension.DEVICES
PRICE = 2
AT = day(2)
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


def _entitlements(entitled: bool = True, version: int = 1) -> TenantEntitlements:
    plan = _farm()
    facts = (
        BillingFacts(basis=BillingBasis.INTERNAL, plan_assigned_at=day(0))
        if entitled
        else BillingFacts(
            basis=BillingBasis.TRIAL,
            trial_started_at=day(0),
            stopped_at=day(1),
            stop_kind=StopKind.SUSPENDED,
        )
    )
    snapshot = EntitlementSnapshot(
        tenant_id=TENANT,
        snapshot_version=version,
        plan_version_id=plan.plan_version_id,
        facts=facts,
        updated_at=day(0),
    )
    return TenantEntitlements(snapshot, plan)


def _period(totals: State) -> SmsBudgetPeriod:
    return new_sms_budget_period("2027-01", _entitlements()).model_copy(
        update={
            "message_limit": 3,
            "monetary_limit_minor": 9,
            "max_price_per_message_minor": PRICE,
            **{field: totals[name] for name, field in SMS_TOTALS.items()},
        }
    )


def _totals(period: SmsBudgetPeriod) -> State:
    return {name: getattr(period, field) for name, field in SMS_TOTALS.items()}


def _start(ledger: SmsLedger) -> SmsLedger:
    started = start_provider_call(ledger, _entitlements(), AT)
    assert isinstance(started, SmsLedger)
    return started


def _sms_steps(cost: int) -> list[tuple[str, States, str | None, Step]]:
    started = States.PROVIDER_CALL_STARTED
    settled = [
        ("Settle", state, None, lambda ledger: settle_cost(ledger, cost))
        for state in (started, States.ACCEPTED, States.AMBIGUOUS)
    ]
    return [
        ("Start", States.RESERVED, None, _start),
        ("Release", States.RESERVED, None, release_before_call),
        ("Record", started, "accepted", record_accepted),
        ("Record", started, "ambiguous", record_ambiguous),
        ("Record", started, "not_charged", record_not_charged),
        *settled,
    ]


def _conditions(text: str, name: str) -> list[str]:
    lines = re.findall(r"^ {4}/\\ (.+)$", _action(text, name), re.MULTILINE)
    return [
        line
        for line in lines
        if "'" not in line and not line.startswith(("UNCHANGED", "Read(", "Forget("))
    ]


def _holds(text: str, name: str, scope: State, about: str = "") -> bool:
    return all(_evaluate(line, scope) for line in _conditions(text, name) if about in line)


def _ledger(period: SmsBudgetPeriod, state: States) -> SmsLedger:
    return SmsLedger(
        period,
        SmsReservation(
            reservation_id="reservation",
            tenant_id=TENANT,
            period="2027-01",
            amount_minor=PRICE,
            state=state,
        ),
    )


def _entitlement_differences(text: str, period: SmsBudgetPeriod, request: SmsRequest) -> set[str]:
    found: set[str] = set()
    fits = check_sms(period, request, _entitlements(), AT) is None
    for entitled in (True, False):
        entitlements = _entitlements(entitled)
        checking: State = {
            "step": {None: "idle"},
            "w": None,
            "entitled": entitled,
            "Fits": fits,
        }
        if (check_sms(period, request, entitlements, AT) is None) != _holds(
            text, "Check", checking
        ):
            found.add("Check")
        starting: State = {
            "step": {None: "holding"},
            "state": {None: "reserved"},
            "r": None,
            "w": None,
            "version": 1,
            "seenVersion": {None: 1},
            "seenEntitled": {None: entitled},
        }
        held = _ledger(
            period.model_copy(update={"calls_reserved": 1, "monetary_reserved_minor": PRICE}),
            States.RESERVED,
        )
        started = start_provider_call(held, entitlements, AT)
        if isinstance(started, SmsLedger) != _holds(text, "Start", starting):
            found.add("Start")
    return found


async def _fenced(stored_version: int) -> tuple[bool, bool]:
    store = InMemoryBillingStore()
    read = _entitlements()
    request = SmsRequest("BR", frozenset({SmsCountry.BR}), PRICE)
    store.snapshots[TENANT] = read.snapshot
    held = await store.reserve_sms_budget(TENANT, "2027-01", "r1", read, request, at=AT)
    assert isinstance(held, SmsLedger)
    store.snapshots[TENANT] = _entitlements(version=stored_version).snapshot
    admitted = []
    try:
        await store.start_sms_call(held, read, at=AT)
        admitted.append(True)
    except ConflictError:
        admitted.append(False)
    try:
        await store.reserve_sms_budget(TENANT, "2027-01", "r2", read, request, at=AT)
        admitted.append(True)
    except ConflictError:
        admitted.append(False)
    return admitted[0], admitted[1]


def _fence_differences(text: str) -> set[str]:
    found: set[str] = set()
    for version in (1, 2):
        start, reservation = asyncio.run(_fenced(version))
        scope: State = {"w": None, "version": version, "seenVersion": {None: 1}}
        if start != _holds(text, "Start", scope, "seenVersion"):
            found.add("Start")
        if reservation != _holds(text, "Reserve", scope, "seenVersion"):
            found.add("Reserve")
    return found


def _late_differences(text: str, period: SmsBudgetPeriod) -> set[str]:
    found: set[str] = set()
    condition = _line(text, "Record", r"IF (state\[r\].+)$")
    used = period.model_copy(update={"calls_started": 1, "monetary_settled_minor": 1})
    before = _ledger(used, States.SETTLED)
    applies = _evaluate(condition, {"state": {None: "settled"}, "r": None})
    for record in (record_accepted, record_ambiguous):
        try:
            unchanged = record(before) == before
        except ConflictError:
            unchanged = False
        if unchanged == applies:
            found.add("LateRecord")
    return found


def _resolve_differences(text: str, period: SmsBudgetPeriod, scope: State) -> set[str]:
    found: set[str] = set()
    chosen = _line(text, "Resolve", r"LET next == (.+) IN$")
    frees = _definition(text, "FreesMoney")
    for outcome, record in (("charged", record_accepted), ("refused", record_not_charged)):
        taken: State = {**scope, "outcome": {None: outcome}}
        taken["next"] = _evaluate(chosen, taken)
        taken["FreesMoney"] = lambda _, taken=taken: _evaluate(frees, taken)
        expected = _after(text, "Resolve", taken, set(SMS_TOTALS))
        if _totals(record(_ledger(period, States.AMBIGUOUS)).period) != expected:
            found.add("Resolve")
    return found


def _sms_differences(text: str) -> set[str]:
    found = _fence_differences(text)
    fits = [
        part.strip() for part in re.split(r"^ {4}/\\", _action(text, "Fits"), flags=re.MULTILINE)
    ]
    frees = _definition(text, "FreesMoney")
    entitlements = _entitlements()
    request = SmsRequest("BR", frozenset({SmsCountry.BR}), PRICE)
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
            "limit": 3,
            "MoneyLimit": 9,
            "cost": {None: cost},
            "r": None,
        }
        period = _period(scope)
        admitted = all(_evaluate(part, scope) for part in fits if part)
        if (check_sms(period, request, entitlements, AT) is None) != admitted:
            found.add("Fits")
        found |= _entitlement_differences(text, period, request)
        found |= _late_differences(text, period)
        if started:
            found |= _resolve_differences(text, period, scope)
        ledger = reserve_sms(period, "reservation", request, entitlements, AT)
        if isinstance(ledger, SmsLedger) and _totals(ledger.period) != _after(
            text, "Reserve", scope, set(SMS_TOTALS)
        ):
            found.add("Reserve")
        for action, state, answer, step in _sms_steps(cost):
            if (reserved if state is States.RESERVED else started) == 0:
                continue
            taken: State = {**scope, "next": answer}
            taken["FreesMoney"] = lambda _, taken=taken: _evaluate(frees, taken)
            expected = _after(text, action, taken, set(SMS_TOTALS))
            if _totals(step(_ledger(period, state)).period) != expected:
                found.add(action)
    return found


def _definition(text: str, name: str) -> str:
    found = re.search(rf"^{name}\(\w+\) == (.+)$", text, re.MULTILINE)
    assert found is not None, name
    return found.group(1)


def test_the_sms_budget_follows_the_spec() -> None:
    assert _sms_differences(spec_text(FORMAL / "SmsBudget.tla")) == set()


@pytest.mark.parametrize(
    ("original", "planted", "actions"),
    [
        (
            "Fits ==\n    /\\ callsReserved + callsStarted",
            "Fits ==\n    /\\ callsReserved",
            {"Fits"},
        ),
        ("Price <= MoneyLimit\n\n", "Price < MoneyLimit\n\n", {"Fits"}),
        ("moneyReserved' = moneyReserved + Price", "moneyReserved' = moneyReserved", {"Reserve"}),
        ("callsStarted' = callsStarted + 1", "callsStarted' = callsStarted", {"Start"}),
        (
            "moneyReleased' = moneyReleased + Price\n",
            "moneyReleased' = moneyReleased\n",
            {"Release"},
        ),
        ("~CallCountGuard THEN", "CallCountGuard THEN", {"Record"}),
        (
            'FreesMoney(next) == next = "not_charged"',
            "FreesMoney(next) == FALSE",
            {"Record", "Resolve"},
        ),
        (
            "moneySettled' = moneySettled + cost[r]",
            "moneySettled' = moneySettled + Price",
            {"Settle"},
        ),
        ("THEN Price - cost[r] ELSE 0", "THEN 0 ELSE 0", {"Settle"}),
        ("    /\\ ReservationEntitlementGuard => entitled\n", "", {"Check"}),
        ("    /\\ StartEntitlementGuard => seenEntitled[w]\n", "", {"Start"}),
        ("    /\\ ReservationSnapshotGuard => seenVersion[w] = version\n", "", {"Reserve"}),
        ("    /\\ StartSnapshotGuard => seenVersion[w] = version\n", "", {"Start"}),
        ('IF state[r] = "provider_call_started"', 'IF state[r] # "released"', {"LateRecord"}),
        ('THEN "accepted" ELSE "not_charged"', 'THEN "not_charged" ELSE "accepted"', {"Resolve"}),
    ],
)
def test_a_planted_change_of_the_sms_spec_is_noticed(
    original: str, planted: str, actions: set[str]
) -> None:
    text = spec_text(FORMAL / "SmsBudget.tla")
    assert text.count(original) == 1, original

    assert _sms_differences(text.replace(original, planted)) == actions
