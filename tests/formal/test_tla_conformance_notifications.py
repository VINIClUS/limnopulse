import re
from pathlib import Path

import pytest

from limnopulse_workers.billing_notice_outbox import REACHED_STATES, SETTLED_STATES
from limnopulse_workers.services.billing_notices import RelayedNotices
from tests.formal.test_tla_conformance_credentials import FORMAL, pair_set, spec_text, string_set
from tests.formal.test_tla_conformance_provisioning import action_body, config_constants
from tests.support.billing_notice_stages import InMemoryNoticeOutbox
from tests.support.billing_strategies import TENANT, day, trial_account
from tests.support.billing_worker_world import RecordingBillingMetrics

SPEC = FORMAL / "NotificationHandoff.tla"
NOTIFICATIONS = Path(__file__).resolve().parents[2] / "internal" / "notifications"
PASSING = sorted(FORMAL.glob("NotificationHandoff*.cfg"))
UNITS = {"Second": 1, "Minute": 60, "Hour": 3600}


def go_source(name: str) -> str:
    return (NOTIFICATIONS / name).read_text(encoding="utf-8")


def go_function(name: str, source: str) -> str:
    match = re.search(rf"^func [^\n]*\b{name}\(.*?^}}", source, flags=re.MULTILINE | re.DOTALL)
    assert match is not None, name
    return match.group(0)


def go_strings(kind: str, source: str) -> dict[str, str]:
    return dict(re.findall(rf"^\s*(\w+)\s+{kind}\s*=\s*\"(\w+)\"", source, flags=re.MULTILINE))


def go_seconds(name: str, source: str) -> int:
    match = re.search(rf"^\s*{name}\s*=\s*(?:(\d+) \* )?time\.(\w+)$", source, flags=re.MULTILINE)
    assert match is not None, name
    return int(match.group(1) or 1) * UNITS[match.group(2)]


def go_transitions(source: str) -> set[tuple[str, str]]:
    names = go_strings("DeliveryState", source)
    table = re.search(r"^var deliveryTransitions = .*?^}", source, flags=re.MULTILINE | re.DOTALL)
    assert table is not None
    rows = re.findall(r"(DeliveryState\w+):\s+\{(.*?)\}", table.group(0), flags=re.DOTALL)
    assert {names[row] for row, _ in rows} == set(names.values())
    return {
        (names[row], names[following])
        for row, body in rows
        for following in re.findall(r"DeliveryState\w+", body)
        if following != row
    }


def test_delivery_states_and_transitions_match_the_spec() -> None:
    source = go_source("model.go")
    transitions = go_transitions(source)
    states = set(go_strings("DeliveryState", source).values())

    assert states == string_set(SPEC, "DeliveryStates")
    assert transitions == pair_set(SPEC, "DeliveryTransitions")
    assert states - {state for state, _ in transitions} == string_set(SPEC, "TerminalStates")
    reached = set(re.findall(r"DeliveryState\w+", go_function("ReachedTheProvider", source)))
    names = go_strings("DeliveryState", source)
    assert {names[name] for name in reached if name in names} == string_set(SPEC, "ReachedStates")


def test_attempt_and_run_outcomes_match_the_spec() -> None:
    attempts = set(go_strings("AttemptOutcome", go_source("model.go")).values())
    runs = set(go_strings("RunOutcome", go_source("handoff.go")).values())

    assert attempts == string_set(SPEC, "Outcomes")
    assert runs == string_set(SPEC, "RunStates") - {"none"}


def test_the_modelled_clock_keeps_the_order_of_the_real_budgets() -> None:
    config = go_source("relay/config/config.go")
    policy = go_source("handoff_policy.go")
    call = go_seconds("RequestTimeout", config) + 2 * go_seconds("RecordTimeout", config)
    lease = go_seconds("LeaseTTL", config)
    spacing = go_seconds("AttemptSpacing", policy)
    horizon = go_seconds("HandoffHorizon", policy)

    assert call < lease < spacing < horizon
    for path in PASSING:
        constants = config_constants(path)
        ticks = [int(constants[f"{name}Ticks"]) for name in ("Call", "Lease", "Spacing", "Horizon")]
        assert ticks == sorted(ticks) and len(set(ticks[:3])) == 3, path.name


def test_the_relay_records_the_attempt_between_the_plan_and_the_only_call() -> None:
    source = go_source("relay/delivery.go")
    hand_off = go_function("handOff", source)
    ordered = [
        hand_off.index(step)
        for step in (
            "Store.PlanHandoff(",
            "LeaseExpiresAt",
            "StartsAttempt: true",
            "Courier.Trigger(",
        )
    ]

    assert ordered == sorted(ordered)
    assert source.count("Courier.Trigger(") == 1
    assert "context.WithTimeout(itemCtx, run.config.RequestTimeout)" in hand_off
    assert 'step[p] = "planned"' in action_body(SPEC, "StartAttempt")
    assert 'step[p] = "started"' in action_body(SPEC, "Call")


def test_a_repeated_attempt_passes_through_the_lookup() -> None:
    source = go_source("relay/delivery.go")

    assert re.search(
        r"Delivery\.Attempts > 0 && !run\.mayResendAfterLookup\([^)]*\) "
        r"\{\s*return run\.result\s*\}\s*"
        r"run\.handOff\(",
        go_function("processDelivery", source),
    )
    assert "Courier.LookupRun(" in go_function("mayResendAfterLookup", source)
    assert source.count("run.handOff(") == 1
    assert "attempts[d] = 0" in action_body(SPEC, "Plan")


def test_the_plan_checks_the_opening_the_incident_and_then_the_membership() -> None:
    source = go_source("relay/dynamo/handoff.go")
    plan = go_function("planAlert", source) + go_function("planForMember", source)
    steps = ("openingState(", "StaleAfterResolution(", "planForMember(", "membershipActive(")
    guards = ("OpeningGuard", "ResolvedGuard", "MembershipGuard")
    body = action_body(SPEC, "Plan")

    assert [plan.index(step) for step in steps] == sorted(plan.index(step) for step in steps)
    assert [body.index(guard) for guard in guards] == sorted(body.index(guard) for guard in guards)


def test_every_kind_has_its_plan_and_an_unknown_one_has_none() -> None:
    plan = go_function("PlanHandoff", go_source("relay/dynamo/handoff.go"))
    kinds = go_strings("NotificationKind", go_source("model.go"))
    cases = re.findall(r"case ([^\n]+):\s+return store\.(\w+)\(", plan)
    planned = {
        kinds[name]: function
        for names, function in cases
        for name in re.findall(r"NotificationKind\w+", names)
    }

    assert planned == {
        "opening": "planAlert",
        "recovery": "planAlert",
        "billing": "planBilling",
    }
    assert set(planned) == set(kinds.values())
    assert "relay.ErrInvalidSource" in plan.split("default:")[1]


def test_a_billing_plan_reads_the_notice_again_and_the_membership_last() -> None:
    plan = go_function("planBilling", go_source("relay/dynamo/billing.go"))
    silenced = go_function("SilencedBy", go_source("billing.go"))
    steps = ("loadBillingNotice(", "SilencedBy(now)", "planForMember(")
    body = action_body(SPEC, "Plan")

    assert [plan.index(step) for step in steps] == sorted(plan.index(step) for step in steps)
    assert "getConsistent(" in go_function(
        "loadBillingNotice", go_source("relay/dynamo/billing.go")
    )
    assert silenced.index("CancelledAt") < silenced.index("SendUntil")
    guards = ("WithdrawnGuard", "ExpiredGuard", "MembershipGuard")
    assert [body.index(guard) for guard in guards] == sorted(body.index(guard) for guard in guards)


def test_the_worker_counts_and_retries_with_the_states_of_the_spec() -> None:
    assert string_set(SPEC, "ReachedStates") == REACHED_STATES
    assert string_set(SPEC, "TerminalStates") == SETTLED_STATES
    assert string_set(SPEC, "UnreachedStates") == SETTLED_STATES - REACHED_STATES


OUTCOMES = [
    (state, silenced)
    for state in SETTLED_STATES | {"pending", "accepted"}
    for silenced in ("", "withdrawn", "expired")
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("state", "silenced"), sorted(OUTCOMES))
async def test_the_worker_records_and_opens_a_round_only_where_the_spec_does(
    state: str, silenced: str
) -> None:
    stage = InMemoryNoticeOutbox()
    account = trial_account(customer=None)
    stage.set_account_version(TENANT, account.version)
    stage.set_member(TENANT, "ana", "active")
    notices = RelayedNotices(stage, RecordingBillingMetrics())
    assert await notices.announce(account, day(25), facts_are_current=True) is None
    (first,) = await stage.list_intents(TENANT)
    stage.expand(first.intent, ("ana",))
    accepted = day(25.1) if state in REACHED_STATES else None
    stage.set_delivery(first.intent, "ana", state, accepted)
    if silenced == "withdrawn":
        await stage.cancel_intent(first.intent, day(25.2), account_version=account.version)
    seen_at = first.intent.send_until if silenced == "expired" else day(25.5)

    recorded = await notices.announce(account, seen_at, facts_are_current=True)

    reached = state in string_set(SPEC, "ReachedStates")
    unreached = state in string_set(SPEC, "UnreachedStates")
    over = silenced == "withdrawn" or unreached or (silenced == "expired" and not reached)
    rounds = {found.intent.round for found in await stage.list_intents(TENANT)}
    assert (recorded is not None) == (reached and silenced != "withdrawn")
    assert rounds == ({1, 2} if over else {1})
    assert "NoticeGuard => state[d] \\in ReachedStates" in action_body(SPEC, "RecordNotice")
    assert "RoundGuard => FirstRoundIsOver" in action_body(SPEC, "OpenRetry")


def test_a_lease_is_taken_only_when_free_or_expired() -> None:
    claim = go_function("Claim", go_source("relay/dynamo/lease.go"))

    assert "(attribute_not_exists(#lease_expires) OR #lease_expires <= :now)" in claim
    assert "leaseLeft[d] = 0" in action_body(SPEC, "Claim")


@pytest.mark.parametrize("path", PASSING, ids=lambda path: path.stem)
def test_every_passing_configuration_enables_every_guard(path: Path) -> None:
    guards = set(re.findall(r"^\s+(\w+Guard),?$", spec_text(SPEC), flags=re.MULTILINE))
    constants = config_constants(path)

    assert len(guards) == 15
    assert {constants[guard] for guard in guards} == {"TRUE"}


def test_every_guard_has_a_mutant_that_removes_it() -> None:
    removed = {
        guard
        for path in (FORMAL / "expect-fail").glob("NotificationHandoff.*.cfg")
        for guard in re.findall(r"^\s*(\w+Guard) = FALSE$", path.read_text(), flags=re.MULTILINE)
    }

    assert removed == set(re.findall(r"^\s+(\w+Guard),?$", spec_text(SPEC), flags=re.MULTILINE))
