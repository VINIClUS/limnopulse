import asyncio
import re
from collections.abc import Iterator
from datetime import datetime, timedelta

import pytest

from limnopulse_api.services.billing import BillingAuthor
from limnopulse_api.services.billing_plan_changes import BillingPlanChangeService
from limnopulse_core.domain.plan_change_requests import (
    SOLD_PLAN_KEYS,
    PlanChange,
    PlanChangeTiming,
    change_timing,
    end_without_answer,
    is_in_effect,
    is_quiet,
    is_running,
    is_settled_by_reading,
    start_sending,
)
from limnopulse_core.domain.plans import PlanKey
from tests.formal.test_tla_conformance_credentials import FORMAL
from tests.support.billing_api_world import OWNER, SUMMARY, BillingWorld, open_world
from tests.support.billing_request_dynamo_subject import DynamoBillingRequestStore
from tests.support.billing_request_kits import (
    Scenario,
    an_answered_request_is_never_opened,
    no_answer_is_recorded_while_its_change_is_open,
    plan_change,
)
from tests.support.billing_strategies import DAY_ZERO, day
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

SPEC = (FORMAL / "PlanChange.tla").read_text(encoding="utf-8")
PLANS = ("base", "cheap", "middle", "dear")
SENT = "now-change"


def _definition(name: str, text: str = SPEC) -> str:
    match = re.search(rf"^{re.escape(name)} ==\n?(.*?)(?=^\S|\Z)", text, re.MULTILINE | re.DOTALL)
    assert match is not None, name
    return " ".join(match.group(1).split())


def test_what_is_in_effect_is_the_rule_of_the_spec() -> None:
    assert _definition("InEffect(r)") == (
        "IF Now(r) THEN plan = Target(r) "
        "ELSE Upcoming = Target(r) "
        '\\/ (Upcoming = "none" /\\ (Held \\/ attached = "none" \\/ passed) /\\ plan = Target(r))'
    )
    for plan in PLANS:
        for upcoming in (*PLANS, None):
            for target in PLANS:
                now = plan == target
                later = upcoming == target or (upcoming is None and plan == target)
                for timing, expected in (
                    (PlanChangeTiming.NOW, now),
                    (PlanChangeTiming.PERIOD_END, later),
                    (PlanChangeTiming.KEEP, later),
                ):
                    found = is_in_effect(target, timing, current=plan, scheduled=upcoming)
                    assert found is expected


def test_the_spec_settles_as_the_code_does() -> None:
    settle = _definition("Settle(r)")
    for clause in (
        "slot = r",
        'step[r] \\in {"lost", "refuse"}',
        "LeaseGuard => ~Stalled(r)",
        'IF InEffect(r) THEN step\' = [step EXCEPT ![r] = "done"]',
        "ELSE /\\ QuietGuard => Quiet(r)",
        'slot\' = "none"',
    ):
        assert clause in settle, clause
    assert '[] Held -> Free(r) /\\ slot \\in {"none", r}' in _definition("Admitted(r)")
    assert 'IF Outdated(r) THEN "outdated" ELSE IF Held /\\ InEffect(r) THEN "done"' in _definition(
        "Start(r)"
    )


def test_the_timing_of_a_change_is_the_rule_of_the_spec() -> None:
    assert _definition("Computed(r)") == (
        'IF Target(r) = plan THEN "keep" '
        'ELSE IF Price(Target(r)) > Price(plan) THEN "now" '
        'ELSE "period_end"'
    )
    assert _definition("Outdated(r)") == "TimingGuard /\\ Fresh(r) /\\ Computed(r) # Shown(r)"
    prices = [int(price) for price in re.findall(r"-> (\d+)", _definition("Price(p)"))]
    assert prices == list(range(len(prices)))
    for price, current in enumerate(SOLD_PLAN_KEYS):
        for other, target in enumerate(SOLD_PLAN_KEYS):
            computed = "keep" if other == price else "now" if other > price else "period_end"
            assert change_timing(f"{current.value}@1", target) == computed


@pytest.mark.parametrize("name", [SENT, "another-tab"])
def test_a_request_outdated_by_the_boundary_writes_nothing(name: str, world: BillingWorld) -> None:
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(minutes=1)
    world.provider.losses = [False]
    assert world.change("farm", SENT)[0] == 503
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(minutes=12)
    keep = PlanChangeTiming.KEEP
    assert world.change("farm", "third-tab", timing=keep)[0] == 409
    before = (world.held(), world.plan(), world.scheduled(), len(world.provider.sent))
    assert world.change("farm", name, timing=keep)[0] == 409
    assert (world.held(), world.plan(), world.scheduled(), len(world.provider.sent)) == before
    assert world.plan() == "starter@1"


def _reported(at: datetime) -> PlanChange:
    return end_without_answer(start_sending(plan_change(), DAY_ZERO), at)


@pytest.mark.parametrize("seconds", range(0, 1_200, 30))
def test_no_change_is_settled_while_a_worker_may_still_act(seconds: int) -> None:
    at = DAY_ZERO + timedelta(seconds=seconds)
    silent = start_sending(plan_change(), DAY_ZERO)
    assert not (is_running(silent, at) and is_settled_by_reading(silent, at))
    assert is_quiet(silent, at) is not is_running(silent, at)
    ended = _reported(DAY_ZERO)
    assert not is_running(ended, at)
    if is_settled_by_reading(ended, at):
        assert is_quiet(ended, at)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    for opened in open_world(monkeypatch):
        opened.subscribe()
        yield opened


TARGETS = {"down": "starter", "keep": "farm", "up": "pro"}


@pytest.mark.parametrize("reached", [True, False])
@pytest.mark.parametrize("landing", ["during the hold", "never"])
@pytest.mark.parametrize("second", TARGETS)
@pytest.mark.parametrize("first", TARGETS)
def test_a_confirmed_change_stays_whatever_happened_before(
    first: str, second: str, landing: str, reached: bool, world: BillingWorld
) -> None:
    if first == "keep":
        assert world.change(TARGETS["down"])[0] == 200
    world.provider.losses = [reached]
    outcome = world.change(TARGETS[first], SENT)[0]
    assert outcome == (200 if reached else 503)
    if not reached:
        assert world.change(TARGETS[second])[0] in {409, 200, 503}
        assert world.held() is not None
    if landing == "during the hold":
        world.provider.land_late_writes()
    world.wait(minutes=6)
    confirmed = world.change(TARGETS[second])[0] == 200
    after = (world.plan(), world.scheduled())
    world.ask("GET", SUMMARY)
    world.change(TARGETS[first], SENT)
    assert (world.plan(), world.scheduled()) == after
    if confirmed:
        key = TARGETS[second]
        assert f"{key}@1" == (after[1] or after[0])


def test_nothing_closes_a_change_while_a_late_write_may_still_land(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", SENT)[0] == 503
    world.wait(minutes=4)
    world.provider.losses = [False]
    assert world.change("pro", SENT)[0] == 503
    world.wait(minutes=1)
    assert world.change("starter")[0] == 409
    held = world.held()
    assert held is not None
    assert held.settled_at is None


def test_a_resume_while_the_lease_runs_sends_nothing(world: BillingWorld) -> None:
    def crash() -> None:
        raise RuntimeError("crash")

    world.provider.before["schedule_plan_change"] = crash
    with pytest.raises(RuntimeError):
        world.change("pro", SENT)
    world.wait(minutes=4)
    assert world.change("pro", SENT) == (409, {"detail": "plan_change_running"})
    assert len(world.provider.sent) == 1


def test_a_resume_after_a_lost_answer_sends_the_same_provider_key(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", SENT)[0] == 503
    assert world.change("pro", SENT)[0] == 200
    assert len(world.provider.sent) == 2
    assert len({sent.key for sent in world.provider.sent}) == 1


@pytest.mark.parametrize(
    "definition,guard,scenario",
    [
        ("MayOpen(r)", "AnswerGuard => ~AnsweredBefore(r)", an_answered_request_is_never_opened),
        (
            "Record(r)",
            "~RecordGuard \\/ ~IsOpen(r)",
            no_answer_is_recorded_while_its_change_is_open,
        ),
    ],
)
def test_the_store_guards_what_the_spec_guards(
    definition: str, guard: str, scenario: Scenario
) -> None:
    assert guard in _definition(definition)
    store = DynamoBillingRequestStore(
        "LimnopulseDomain", IngestionDynamoClient(), audit_table_name="LimnopulseAudit"
    )
    asyncio.run(scenario(store))


@pytest.mark.parametrize(
    "plan,timing", [("pro", PlanChangeTiming.NOW), ("starter", PlanChangeTiming.PERIOD_END)]
)
def test_only_the_same_request_joins_an_open_change(
    plan: str, timing: PlanChangeTiming, world: BillingWorld
) -> None:
    assert "Target(other) = Target(r)" in _definition("Join(r, other)")
    world.provider.losses = [False]
    assert world.change(plan, SENT, timing=timing)[0] == 503
    others = [(plan, other) for other in PlanChangeTiming if other is not timing]
    for target, shown in [*others, ("business", PlanChangeTiming.NOW), ("business", timing)]:
        answer = world.change(target, "another-tab", timing=shown)
        assert answer == (409, {"detail": "plan_change_open"})
    assert len(world.provider.sent) == 1


@pytest.mark.parametrize("target", ["starter", "farm"])
def test_nothing_for_the_period_end_is_sent_after_the_boundary(
    target: str, world: BillingWorld
) -> None:
    assert 'ELSE IF PassedGuard THEN "late, boundary passed"' in _definition("LateSituation(r)")
    if target == "farm":
        assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(minutes=1)
    world.provider.losses = [False]
    assert world.change(target, SENT)[0] == 503
    sent = len(world.provider.sent)
    world.provider.now = day(30)
    world.change(target, SENT)
    assert len(world.provider.sent) == sent


def test_a_duplicate_that_read_no_answer_writes_nothing(world: BillingWorld) -> None:
    service = BillingPlanChangeService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)
    assert world.change("starter")[0] == 200

    async def others() -> None:
        await service.change(PlanKey.FARM, PlanChangeTiming.KEEP, "a" * 64, author)
        await service.change(PlanKey.STARTER, PlanChangeTiming.PERIOD_END, "b" * 64, author)

    world.provider.before["read_plan_state"] = others
    asyncio.run(service.change(PlanKey.FARM, PlanChangeTiming.KEEP, "a" * 64, author))

    assert len(world.provider.sent) == 3
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")
