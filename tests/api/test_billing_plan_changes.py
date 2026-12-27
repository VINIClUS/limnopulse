import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from datetime import timedelta
from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from limnopulse_api.services.billing import (
    BillingAuthor,
    BillingDetail,
    BillingRefusal,
    BillingRefused,
)
from limnopulse_api.services.billing_plan_changes import BillingPlanChangeService
from limnopulse_core.core.errors import BillingProviderErrorCode, ConflictError
from limnopulse_core.domain.billing import InvoiceState, SubscriptionEnd
from limnopulse_core.domain.plan_change_requests import (
    SEND_LEASE,
    PlanChangeAnswer,
    PlanChangeFailure,
    PlanChangeState,
    PlanChangeTiming,
    settle,
    start_sending,
)
from limnopulse_core.domain.plans import PlanKey
from tests.support.billing_api_world import (
    CHANGES,
    OWNER,
    PREVIEW,
    SUMMARY,
    BillingWorld,
    open_world,
)
from tests.support.billing_strategies import DAY_ZERO, day, invoice, subscription
from tests.support.quota_farm import DEVICES

PAID = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
UNCONFIRMED = (503, {"detail": "plan_change_unconfirmed"})
KEY = "one-click-1"
NOW, PERIOD_END, KEEP = PlanChangeTiming
OUTDATED = (409, {"detail": "plan_change_outdated"})


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    for opened in open_world(monkeypatch):
        opened.subscribe()
        yield opened


def _refused(detail: str, status: int = 409) -> tuple[int, dict[str, str]]:
    return status, {"detail": detail}


def _keys(world: BillingWorld) -> list[str]:
    return [sent.key for sent in world.provider.sent]


def test_an_upgrade_applies_now(world: BillingWorld) -> None:
    status, previewed = world.preview("pro")
    assert (status, previewed["timing"], previewed["amount_due_minor"]) == (200, "now", 9_000)
    assert world.provider.sent == []

    status, answer = world.change("pro")

    assert (status, answer["timing"], answer["plan_version_id"]) == (200, "now", "pro@1")
    assert world.plan() == "pro@1"
    assert world.ask("GET", SUMMARY)[1]["open_plan_change"] is None
    held = world.held()
    assert held is not None and held.state is PlanChangeState.APPLIED
    actions = [action for action, _ in world.actions()]
    assert actions.count("billing.plan_change_requested") == 1
    assert actions.count("billing.plan_change_applied") == 1


def test_a_downgrade_waits_for_the_period_and_can_be_removed(world: BillingWorld) -> None:
    status, answer = world.change("starter")
    assert (status, answer["timing"]) == (200, "period_end")
    assert answer["effective_at"].startswith("2027-01-31T00:00:00")
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")

    assert world.preview("pro") == _refused("plan_change_scheduled")
    assert world.change("pro") == _refused("plan_change_scheduled")

    status, answer = world.change("farm")
    assert (status, answer["timing"], world.scheduled()) == (200, "keep", None)
    assert world.change("pro")[0] == 200


def test_the_preview_of_the_current_plan_has_nothing_to_show(world: BillingWorld) -> None:
    assert world.preview("farm") == _refused("plan_unchanged")
    assert world.change("farm")[0] == 200
    assert world.provider.sent == []


def test_a_repeated_click_is_one_request(world: BillingWorld) -> None:
    first = world.change("pro", KEY)
    assert world.change("pro", KEY) == first
    assert len(world.provider.sent) == 1


def test_an_old_request_is_answered_and_never_sent_again(world: BillingWorld) -> None:
    first = world.change("starter", KEY)
    assert world.change("farm")[0] == 200

    assert world.change("starter", KEY) == first

    assert world.scheduled() is None
    assert len(world.provider.sent) == 2


def test_a_key_names_one_plan(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED
    assert world.change("starter", KEY, timing=NOW) == _refused("idempotency_key_reused")
    world.provider.late.clear()
    assert world.change("pro", KEY)[0] == 200
    assert world.change("starter", KEY, timing=NOW) == _refused("idempotency_key_reused")


def test_a_lost_answer_of_an_applied_change_is_read_back(world: BillingWorld) -> None:
    world.provider.losses = [True]
    assert world.change("pro", KEY)[0] == 200
    assert world.plan() == "pro@1"


@pytest.mark.parametrize("key", [KEY, "another-tab-1"])
def test_the_same_change_resumes_with_the_same_key(key: str, world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED
    assert world.ask("GET", SUMMARY)[1]["open_plan_change"]["plan_version_id"] == "pro@1"

    status, answer = world.change("pro", key)

    assert (status, answer["timing"]) == (200, "now")
    assert len(set(_keys(world))) == 1
    assert world.change("pro", key) == (status, answer)
    assert len(world.provider.sent) == 2


@pytest.mark.parametrize("other", ["starter", "farm"])
def test_another_change_waits_for_the_answer(other: str, world: BillingWorld) -> None:
    world.provider.losses = [False]
    world.change("pro", KEY)

    assert world.change(other) == _refused("plan_change_open")
    assert world.preview(other) == _refused("plan_change_open")
    assert world.preview("pro") == _refused("plan_change_open")
    assert len(world.provider.sent) == 1


def test_a_late_write_lands_while_the_subscription_is_held(world: BillingWorld) -> None:
    world.provider.losses = [False]
    world.change("pro", KEY)
    world.wait(minutes=4)
    world.provider.land_late_writes()
    assert world.change("starter") == _refused("plan_change_open")
    world.wait(minutes=2)

    status, answer = world.change("starter")

    assert (status, answer["timing"]) == (200, "period_end")
    assert (world.plan(), world.scheduled()) == ("pro@1", "starter@1")
    assert world.change("pro", KEY)[1]["timing"] == "now"


def test_a_change_that_never_arrived_is_closed_by_reading(world: BillingWorld) -> None:
    world.provider.losses = [False]
    world.change("pro", KEY)
    world.wait(minutes=5)

    assert world.change("pro", KEY) == _refused("plan_change_not_applied")

    assert len(world.provider.sent) == 1
    world.provider.late.clear()
    assert world.change("pro")[0] == 200
    assert len(set(_keys(world))) == 2


def test_a_key_that_keeps_failing_is_closed_after_a_quiet_time(world: BillingWorld) -> None:
    world.provider.failures["schedule_plan_change"] = [
        BillingProviderErrorCode.PROVIDER_UNAVAILABLE
    ] * 9
    for _ in range(3):
        assert world.change("pro", KEY) == UNCONFIRMED
    assert world.change("pro", KEY) == UNCONFIRMED
    assert len(world.provider.sent) == 3
    world.wait(minutes=2)
    assert world.change("pro", KEY) == _refused("plan_change_not_applied")
    world.provider.failures.clear()
    assert world.change("pro")[0] == 200


def test_an_unreadable_state_settles_nothing(world: BillingWorld) -> None:
    world.provider.losses = [True]
    down = [BillingProviderErrorCode.CONNECTION_FAILED]
    world.provider.before["schedule_plan_change"] = lambda: world.provider.failures.update(
        read_plan_state=list(down)
    )
    assert world.change("pro", KEY) == UNCONFIRMED
    world.wait(minutes=5)
    world.provider.failures["read_plan_state"] = list(down)
    assert world.change("pro", KEY) == _refused("billing_provider_unavailable", 503)
    assert world.change("pro", KEY)[0] == 200
    assert len(world.provider.sent) == 1


@pytest.mark.parametrize("code", ["payment_failed", "payment_needs_customer"])
def test_a_declined_upgrade_is_final_for_its_request(code: str, world: BillingWorld) -> None:
    world.provider.declines = [BillingProviderErrorCode(code)]
    assert world.change("pro", KEY) == _refused(code, 402)
    assert world.change("pro", KEY) == _refused(code, 402)
    assert world.ask("GET", SUMMARY)[1]["open_plan_change"] is None
    assert (len(world.provider.sent), world.plan()) == (1, "farm@1")

    assert world.change("pro")[0] == 200
    assert len(set(_keys(world))) == 2


def test_a_decline_after_a_lost_answer_waits_until_it_is_quiet(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED
    world.provider.declines = [BillingProviderErrorCode.PAYMENT_FAILED]
    assert world.change("pro", KEY) == UNCONFIRMED
    world.wait(minutes=5)
    assert world.change("pro", KEY) == _refused("payment_failed", 402)


def test_every_stored_failure_has_an_answer() -> None:
    paid = {PlanChangeFailure.PAYMENT_FAILED, PlanChangeFailure.PAYMENT_NEEDS_CUSTOMER}
    assert BillingDetail.PLAN_CHANGE_NOT_APPLIED.value == PlanChangeFailure.NOT_APPLIED.value
    for failure in PlanChangeFailure:
        refusal = BillingRefused(BillingDetail(failure.value)).refusal
        assert (refusal is BillingRefusal.PAYMENT_REQUIRED) == (failure in paid)


@pytest.mark.parametrize("state", [InvoiceState.OPEN, InvoiceState.UNCOLLECTIBLE])
def test_a_debt_refuses_an_upgrade_and_not_a_downgrade(
    state: InvoiceState, world: BillingWorld
) -> None:
    owed = invoice(1, state, failed=True, period_end=30)
    world.subscribe(facts=subscription(PAID, owed))
    assert world.preview("pro") == _refused("subscription_owes")
    assert world.change("pro") == _refused("subscription_owes")
    assert world.held() is None
    assert world.change("starter")[0] == 200


def test_a_debt_that_appears_during_the_request_has_its_detail(world: BillingWorld) -> None:
    owed = invoice(1, InvoiceState.OPEN, failed=True, period_end=30)
    world.provider.before["schedule_plan_change"] = lambda: world.provider.subscriptions.update(
        cus_1=[subscription(PAID, owed)]
    )
    assert world.change("pro") == _refused("subscription_owes")
    held = world.held()
    assert held is not None and held.state is PlanChangeState.CLOSED


def test_a_subscription_that_ends_accepts_no_change(world: BillingWorld) -> None:
    world.provider.cancel_at_period_end("sub_a")
    for plan in ("pro", "starter"):
        assert world.preview(plan) == _refused("subscription_ending")
        assert world.change(plan) == _refused("subscription_ending")


def test_without_a_live_paid_subscription_nothing_changes(world: BillingWorld) -> None:
    for facts in (
        subscription(PAID, ended=1, reason=SubscriptionEnd.CUSTOMER),
        subscription(invoice(0, InvoiceState.OPEN, first=True, settling=True, period_end=30)),
    ):
        world.subscribe(facts=facts)
        assert world.change("pro") == _refused("no_active_subscription")


@pytest.mark.parametrize(
    ("plan", "detail"),
    [("business", "plan_not_offered"), ("trial", "plan_change_not_supported")],
)
def test_a_plan_that_is_not_sold_is_refused(plan: str, detail: str, world: BillingWorld) -> None:
    assert world.change(plan) == _refused(detail)


def test_two_clicks_at_once_send_one_change(world: BillingWorld) -> None:
    service = BillingPlanChangeService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)

    async def clicks() -> list[Any]:
        return list(
            await asyncio.gather(
                *(service.change(PlanKey.PRO, NOW, name * 64, author) for name in "aab"),
                return_exceptions=True,
            )
        )

    *twins, other = asyncio.run(clicks())

    assert len(set(_keys(world))) == 1
    assert world.plan() == "pro@1"
    held = world.held()
    assert held is not None
    winners, losers = (twins, [other]) if held.request_hash == "a" * 64 else ([other], twins)
    refused = {str(out) for out in winners if isinstance(out, Exception)}
    assert refused <= {"plan_change_running"}
    refused = {str(out) for out in losers if isinstance(out, Exception)}
    assert refused <= {"plan_change_running", "plan_change_outdated"}


@pytest.mark.parametrize("read", ["retrieve_evidence", "read_plan_state"])
def test_a_duplicate_that_reads_the_new_plan_takes_the_stored_answer(
    read: str, world: BillingWorld
) -> None:
    service, author = _service(world)

    async def original() -> None:
        await service.change(PlanKey.PRO, NOW, "a" * 64, author)

    world.provider.before[read] = original

    answer = asyncio.run(service.change(PlanKey.PRO, NOW, "a" * 64, author))

    assert (answer.target_plan_version_id, answer.timing) == ("pro@1", NOW)
    assert len(world.provider.sent) == 1


def test_a_duplicate_found_in_effect_before_the_renewal_keeps_its_answer(
    world: BillingWorld,
) -> None:
    assert world.change("starter")[0] == 200
    service, author = _service(world)

    async def original() -> None:
        await service.change(PlanKey.STARTER, PERIOD_END, "a" * 64, author)
        world.provider.start_next_period("cus_1", "sub_a")

    world.provider.before["read_plan_state"] = original

    answer = asyncio.run(service.change(PlanKey.STARTER, PERIOD_END, "a" * 64, author))

    assert (answer.target_plan_version_id, answer.timing) == ("starter@1", PERIOD_END)
    assert len(world.provider.sent) == 1


@pytest.mark.parametrize(("name", "answered"), [("a", True), ("a", False), ("b", False)])
def test_a_request_that_frees_the_subscription_after_its_twin_opened_waits_for_it(
    name: str, answered: bool, world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.provider.losses = [False]
    assert world.change("starter") == UNCONFIRMED
    world.wait(minutes=6)
    service, author = _service(world)
    settled = world.store.settle_plan_change

    async def crash(*_: Any, **__: Any) -> PlanChangeAnswer:
        raise RuntimeError("crash")

    async def overtaken(*args: Any, **kwargs: Any) -> PlanChangeAnswer:
        monkeypatch.setattr(world.store, "settle_plan_change", settled)
        stored = await settled(*args, **kwargs)
        if answered:
            await service.change(PlanKey.PRO, NOW, "a" * 64, author)
            return stored
        world.provider.before["schedule_plan_change"] = lambda: monkeypatch.setattr(
            world.store, "settle_plan_change", crash
        )
        with pytest.raises(RuntimeError):
            await service.change(PlanKey.PRO, NOW, "a" * 64, author)
        monkeypatch.setattr(world.store, "settle_plan_change", settled)
        return stored

    monkeypatch.setattr(world.store, "settle_plan_change", overtaken)

    outcome = asyncio.run(_outcome(service, PlanKey.PRO, name, author))

    assert outcome == ("pro@1" if answered else "plan_change_running")
    assert world.plan() == "pro@1"
    assert len(world.provider.sent) == 2


def test_a_duplicate_that_reads_the_new_plan_early_is_told_to_wait(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, author = _service(world)
    settled = world.store.settle_plan_change

    async def crash(*_: Any, **__: Any) -> PlanChangeAnswer:
        raise RuntimeError("crash")

    async def original() -> None:
        monkeypatch.setattr(world.store, "settle_plan_change", crash)
        with pytest.raises(RuntimeError):
            await service.change(PlanKey.PRO, NOW, "a" * 64, author)
        monkeypatch.setattr(world.store, "settle_plan_change", settled)

    world.provider.before["read_plan_state"] = original

    with pytest.raises(BillingRefused) as refused:
        asyncio.run(service.change(PlanKey.PRO, NOW, "a" * 64, author))

    assert refused.value.detail is BillingDetail.PLAN_CHANGE_RUNNING
    assert world.plan() == "pro@1"
    assert len(world.provider.sent) == 1


def test_a_click_that_opens_between_two_reads_is_joined(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = BillingPlanChangeService(world.store, world.state.billing_gateway, clock=world.now)
    author = BillingAuthor(world.tenant_id, OWNER)
    read = world.store.get_plan_change
    world.provider.before["schedule_plan_change"] = lambda: (_ for _ in ()).throw(
        RuntimeError("crash")
    )

    async def overtaken(tenant_id: str) -> Any:
        monkeypatch.setattr(world.store, "get_plan_change", read)
        held = await read(tenant_id)
        with pytest.raises(RuntimeError):
            await service.change(PlanKey.PRO, NOW, "a" * 64, author)
        return held

    monkeypatch.setattr(world.store, "get_plan_change", overtaken)

    with pytest.raises(BillingRefused) as refused:
        asyncio.run(service.change(PlanKey.PRO, NOW, "b" * 64, author))

    assert refused.value.detail is BillingDetail.PLAN_CHANGE_RUNNING


def test_a_crashed_worker_keeps_the_subscription_until_its_lease_ends(world: BillingWorld) -> None:
    world.provider.before["schedule_plan_change"] = lambda: (_ for _ in ()).throw(
        RuntimeError("crash")
    )
    with pytest.raises(RuntimeError):
        world.change("pro", KEY)
    world.wait(minutes=6)
    assert world.change("pro", KEY) == _refused("plan_change_running")
    assert world.change("starter") == _refused("plan_change_open")
    world.wait(seconds=SEND_LEASE.total_seconds())
    assert world.change("starter")[0] == 200


def test_a_worker_that_lost_its_lease_takes_the_stored_answer(world: BillingWorld) -> None:
    async def settled_elsewhere() -> None:
        held = await world.store.get_plan_change(world.tenant_id)
        assert held is not None
        await world.store.settle_plan_change(settle(held, None, world.now()))

    world.provider.before["schedule_plan_change"] = settled_elsewhere
    assert world.change("pro", KEY)[0] == 200


def test_a_twin_that_took_the_lease_is_reported(world: BillingWorld) -> None:
    world.provider.losses = [False]
    world.change("pro", KEY)
    held = world.held()
    assert held is not None
    asyncio.run(world.store.save_plan_change(start_sending(held, world.now())))
    assert world.change("pro", KEY) == _refused("plan_change_running")


def test_the_preflight_lists_what_exceeds_and_deletes_nothing(world: BillingWorld) -> None:
    for number in range(2):
        world.farm.made(DEVICES, {"name": f"device {number}"})
    row = world.farm.dynamo.items[(f"TENANT#{world.tenant_id}", "USAGE#devices")]
    row["used"] = 7
    status, previewed = world.preview("starter")
    fit = previewed["usage_fit"]
    assert (status, fit["fit"]) == (200, "exceeds")
    assert [item for item in fit["dimensions"] if item["fit"] == "exceeds"] == [
        {"dimension": "devices", "used": 7, "limit": 5, "fit": "exceeds"}
    ]
    assert world.change("starter")[1]["usage_fit"]["fit"] == "exceeds"
    assert (
        len(
            world.farm.http.get(
                DEVICES.replace("{t}", world.tenant_id), headers={"X-Dev-User-Sub": OWNER}
            ).json()["items"]
        )
        == 2
    )


def test_a_counter_that_is_not_initialized_never_fits(world: BillingWorld) -> None:
    key = (f"TENANT#{world.tenant_id}", "USAGE#sites")
    world.farm.dynamo.items[key]["initialized"] = False
    fit = world.preview("starter")[1]["usage_fit"]
    assert fit["fit"] == "unknown"
    assert {"dimension": "sites", "used": None, "limit": 1, "fit": "unknown"} in fit["dimensions"]
    del world.farm.dynamo.items[key]
    assert world.preview("starter")[1]["usage_fit"]["fit"] == "unknown"


def test_the_change_after_a_renewal_uses_the_new_period(world: BillingWorld) -> None:
    world.provider.now = day(30)
    world.provider.start_next_period("cus_1", "sub_a")
    assert world.now() > DAY_ZERO
    status, answer = world.change("starter")
    assert status == 200
    assert answer["effective_at"] > "2027-02"


def _service(world: BillingWorld) -> tuple[BillingPlanChangeService, BillingAuthor]:
    service = BillingPlanChangeService(world.store, world.state.billing_gateway, clock=world.now)
    return service, BillingAuthor(world.tenant_id, OWNER)


def _is_open(world: BillingWorld) -> bool:
    held = world.held()
    return held is not None and held.state is PlanChangeState.OPEN


def test_a_late_duplicate_of_a_declined_upgrade_is_not_sent(world: BillingWorld) -> None:
    service, author = _service(world)
    world.provider.declines = [BillingProviderErrorCode.PAYMENT_FAILED] * 2

    async def others() -> None:
        for name in "ab":
            with pytest.raises(BillingRefused):
                await service.change(PlanKey.PRO, NOW, name * 64, author)

    world.provider.before["read_plan_state"] = others

    with pytest.raises(BillingRefused) as refused:
        asyncio.run(service.change(PlanKey.PRO, NOW, "a" * 64, author))

    assert refused.value.detail is BillingDetail.PAYMENT_FAILED
    assert len(world.provider.sent) == 2
    assert world.plan() == "farm@1"
    assert not _is_open(world)


def test_a_late_duplicate_of_a_keep_leaves_a_later_downgrade(world: BillingWorld) -> None:
    service, author = _service(world)
    assert world.change("starter")[0] == 200

    async def others() -> None:
        await service.change(PlanKey.FARM, KEEP, "a" * 64, author)
        await service.change(PlanKey.STARTER, PERIOD_END, "b" * 64, author)

    world.provider.before["read_plan_state"] = others

    answer = asyncio.run(service.change(PlanKey.FARM, KEEP, "a" * 64, author))

    assert answer.target_plan_version_id == "farm@1"
    assert len(world.provider.sent) == 3
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")
    assert not _is_open(world)


async def _outcome(
    service: BillingPlanChangeService, target: PlanKey, name: str, author: BillingAuthor
) -> str:
    timing = NOW if target is PlanKey.PRO else PERIOD_END
    try:
        answer = await service.change(target, timing, name * 64, author)
    except BillingRefused as refused:
        return refused.detail.value
    return answer.target_plan_version_id


def _twin_opens_before_the_record(
    world: BillingWorld,
    monkeypatch: pytest.MonkeyPatch,
    target: PlanKey,
    *,
    lost: bool = False,
    before: Callable[[], Awaitable[object]] | None = None,
) -> tuple[str, str]:
    service, author = _service(world)
    record = world.store.record_plan_change_answer

    async def clicks() -> tuple[str, str]:
        sending, release = asyncio.Event(), asyncio.Event()
        twins: list[asyncio.Task[str]] = []

        async def held() -> None:
            sending.set()
            await release.wait()
            if lost:
                world.provider.losses = [False]

        async def overtaken(answer: PlanChangeAnswer) -> PlanChangeAnswer:
            monkeypatch.setattr(world.store, "record_plan_change_answer", record)
            if before is not None:
                await before()
            world.provider.before["schedule_plan_change"] = held
            twins.append(asyncio.create_task(_outcome(service, target, "b", author)))
            await sending.wait()
            return await record(answer)

        monkeypatch.setattr(world.store, "record_plan_change_answer", overtaken)
        original = await _outcome(service, target, "b", author)
        release.set()
        return original, await twins[0]

    return asyncio.run(clicks())


def _declined_change_that_b_settles(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro") == UNCONFIRMED
    world.provider.declines = [BillingProviderErrorCode.PAYMENT_FAILED]
    assert world.change("pro") == UNCONFIRMED
    world.wait(minutes=5)


def test_a_joined_request_is_not_answered_while_its_twin_sends(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    _declined_change_that_b_settles(world)

    original, twin = _twin_opens_before_the_record(world, monkeypatch, PlanKey.PRO)

    assert (original, twin) == ("plan_change_running", "pro@1")
    service, author = _service(world)
    for name, outcome in (("b", "pro@1"), ("c", "plan_change_outdated")):
        assert asyncio.run(_outcome(service, PlanKey.PRO, name, author)) == outcome
    assert world.plan() == "pro@1"
    assert len(world.provider.plan_changes) == 1
    assert len(world.provider.sent) == 3
    assert not _is_open(world)


def test_a_twin_that_lost_its_answer_is_resumed_with_the_truth(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    _declined_change_that_b_settles(world)

    original, twin = _twin_opens_before_the_record(world, monkeypatch, PlanKey.PRO, lost=True)

    assert (original, twin) == ("plan_change_running", "plan_change_unconfirmed")
    service, author = _service(world)
    for name in "cb":
        assert asyncio.run(_outcome(service, PlanKey.PRO, name, author)) == "pro@1"
    assert world.plan() == "pro@1"
    assert len(world.provider.plan_changes) == 1
    assert not _is_open(world)


def test_a_request_found_in_effect_is_not_answered_while_its_twin_sends(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert world.change("starter")[0] == 200
    service, author = _service(world)

    async def removed() -> None:
        await service.change(PlanKey.FARM, KEEP, "a" * 64, author)

    original, twin = _twin_opens_before_the_record(
        world, monkeypatch, PlanKey.STARTER, before=removed
    )

    assert (original, twin) == ("plan_change_running", "starter@1")
    assert asyncio.run(_outcome(service, PlanKey.STARTER, "b", author)) == "starter@1"
    assert world.scheduled() == "starter@1"


@pytest.mark.parametrize("late", [timedelta(0), timedelta(seconds=1)])
def test_a_keep_that_crosses_the_boundary_within_one_request_writes_nothing(
    late: timedelta, world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(seconds=1)
    opened = world.state.billing_store.open_plan_change

    async def renewed_after(*args: Any, **kwargs: Any) -> None:
        await opened(*args, **kwargs)
        world.provider.start_next_period("cus_1", "sub_a")
        world.provider.now += late

    monkeypatch.setattr(world.state.billing_store, "open_plan_change", renewed_after)

    assert world.change("farm", KEY) == _refused("billing_provider_refused")

    held = world.held()
    assert held is not None and held.timing is PlanChangeTiming.KEEP
    assert held.effective_at == day(30)
    assert world.now() == day(30) + late
    assert not _is_open(world)
    assert len(world.provider.sent) == 1
    assert world.plan() == "starter@1"


@pytest.mark.parametrize("key", [KEY, "another-tab-1"])
def test_a_keep_resumed_after_the_renewal_charges_nothing(key: str, world: BillingWorld) -> None:
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(minutes=1)
    world.provider.losses = [False]
    assert world.change("farm", KEY) == UNCONFIRMED
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(minutes=1)

    assert world.change("farm", key, timing=KEEP) == UNCONFIRMED

    assert len(world.provider.sent) == 2
    assert world.plan() == "starter@1"
    world.wait(minutes=5)
    refused = world.change("farm", key, timing=KEEP)
    assert refused == _refused("billing_provider_refused")
    assert not _is_open(world)
    assert len(world.provider.sent) == 2
    assert world.plan() == "starter@1"


def test_an_answer_stored_after_the_held_change_is_read_wins(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    service, author = _service(world)
    read = world.store.get_plan_change

    async def overtaken(tenant_id: str) -> Any:
        monkeypatch.setattr(world.store, "get_plan_change", read)
        await service.change(PlanKey.STARTER, PERIOD_END, "a" * 64, author)

        def lose() -> None:
            raise RuntimeError("crash")

        world.provider.before["schedule_plan_change"] = lose
        with pytest.raises(RuntimeError):
            await service.change(PlanKey.FARM, KEEP, "b" * 64, author)
        return await read(tenant_id)

    monkeypatch.setattr(world.store, "get_plan_change", overtaken)

    answer = asyncio.run(service.change(PlanKey.STARTER, PERIOD_END, "a" * 64, author))

    assert answer.target_plan_version_id == "starter@1"


@pytest.mark.parametrize("first", [KEY, "another-tab-1"])
def test_a_joined_keep_is_never_computed_as_an_upgrade(first: str, world: BillingWorld) -> None:
    second = "another-tab-1" if first == KEY else KEY
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(minutes=1)
    world.provider.losses = [False, False]
    assert world.change("farm", KEY) == UNCONFIRMED
    world.wait(seconds=45)
    assert world.change("farm", "another-tab-1") == UNCONFIRMED
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(minutes=12)

    answered = _refused("plan_change_not_applied")
    assert world.change("farm", first) == answered
    held = world.held()
    expected = OUTDATED if first == KEY else answered
    assert world.change("farm", second) == expected
    assert world.change("farm", first) == answered

    assert world.held() == held
    assert world.plan() == "starter@1"
    assert len(world.provider.sent) == 3


def test_a_downgrade_resumed_after_the_renewal_charges_nothing(world: BillingWorld) -> None:
    world.subscribe("pro@1")
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) - timedelta(minutes=1)
    world.provider.losses = [False]
    assert world.change("farm", KEY) == UNCONFIRMED
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(minutes=1)

    assert world.change("farm", KEY) == UNCONFIRMED

    assert world.plan() == "starter@1"
    assert len(world.provider.sent) == 2
    world.wait(minutes=5)
    assert world.change("farm", KEY) == _refused("billing_provider_refused")
    assert world.plan() == "starter@1"


@pytest.mark.parametrize(("plan", "timing"), [("farm", KEEP), ("starter", PERIOD_END)])
def test_a_choice_shown_before_the_renewal_is_outdated_after_it(
    plan: str, timing: PlanChangeTiming, world: BillingWorld
) -> None:
    assert world.change("starter")[0] == 200
    assert world.shown_timing(plan) is timing
    held = world.held()
    world.provider.start_next_period("cus_1", "sub_a")

    assert world.change(plan, KEY, timing=timing) == OUTDATED

    assert world.held() == held
    assert world.plan() == "starter@1"
    assert len(world.provider.sent) == 1


def test_a_downgrade_shown_before_a_renewal_waits_for_the_next_one(world: BillingWorld) -> None:
    assert world.preview("starter")[1]["timing"] == "period_end"
    world.provider.start_next_period("cus_1", "sub_a")
    status, answer = world.change("starter", timing=PERIOD_END)
    assert (status, answer["timing"]) == (200, "period_end")
    assert answer["effective_at"] > "2027-02"
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")


def test_an_upgrade_in_the_first_second_of_a_period_charges_nothing(world: BillingWorld) -> None:
    world.provider.start_next_period("cus_1", "sub_a")
    world.provider.now = day(30) + timedelta(milliseconds=500)

    assert world.change("pro", KEY) == _refused("billing_provider_refused")

    assert world.plan() == "farm@1"
    assert not _is_open(world)
    world.wait(seconds=1)
    assert world.change("pro")[0] == 200
    assert world.plan() == "pro@1"


@pytest.mark.parametrize("late", [timedelta(0), timedelta(milliseconds=900), timedelta(seconds=1)])
def test_an_upgrade_at_the_end_of_an_unrenewed_period_is_not_stored(
    late: timedelta, world: BillingWorld
) -> None:
    world.provider.now = day(30) + late

    assert world.preview("pro") == OUTDATED
    assert world.change("pro", KEY) == OUTDATED

    assert (world.plan(), world.scheduled()) == ("farm@1", None)
    assert not world.provider.sent
    assert world.held() is None
    assert set(world.actions()) == {
        ("billing.plan_change_preview.allowed", OWNER),
        ("billing.plan_change.allowed", OWNER),
    }
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(seconds=2)
    assert world.change("pro", KEY)[0] == 200
    assert world.plan() == "pro@1"


PAST_THE_PERIOD = [timedelta(0), timedelta(seconds=5)]


def _stored_answers(world: BillingWorld) -> int:
    return sum(
        str(item.get("entity_type", "")).endswith("plan_change_answer")
        for item in world.farm.dynamo.items.values()
    )


@pytest.mark.parametrize("late", PAST_THE_PERIOD)
def test_a_downgrade_at_the_end_of_an_unrenewed_period_is_not_stored(
    late: timedelta, world: BillingWorld
) -> None:
    world.provider.now = day(30) + late

    assert world.preview("starter") == OUTDATED
    assert world.change("starter", KEY) == OUTDATED

    assert (world.plan(), world.scheduled()) == ("farm@1", None)
    assert not world.provider.sent
    assert world.held() is None
    assert _stored_answers(world) == 0
    assert sorted(world.actions()) == [
        ("billing.plan_change.allowed", OWNER),
        ("billing.plan_change_preview.allowed", OWNER),
    ]
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(seconds=2)
    status, answer = world.change("starter", KEY)
    assert (status, answer["timing"]) == (200, "period_end")
    assert answer["effective_at"] > "2027-02"
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")


@pytest.mark.parametrize("late", PAST_THE_PERIOD)
def test_a_keep_at_the_end_of_an_unrenewed_period_is_not_stored(
    late: timedelta, world: BillingWorld
) -> None:
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) + late
    held, answers, actions = world.held(), _stored_answers(world), Counter(world.actions())

    assert world.preview("farm") == OUTDATED
    assert world.change("farm", KEY, timing=KEEP) == OUTDATED

    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")
    assert len(world.provider.sent) == 1
    assert world.held() == held
    assert _stored_answers(world) == answers
    assert Counter(world.actions()) - actions == Counter(
        [
            ("billing.plan_change_preview.allowed", OWNER),
            ("billing.plan_change.allowed", OWNER),
        ]
    )
    world.provider.start_next_period("cus_1", "sub_a")
    world.wait(seconds=2)
    assert world.change("farm", KEY, timing=KEEP) == OUTDATED
    assert (world.plan(), world.scheduled()) == ("starter@1", None)
    assert len(world.provider.sent) == 1


@pytest.mark.parametrize("late", PAST_THE_PERIOD)
def test_a_scheduled_plan_is_asked_for_again_at_the_end_of_an_unrenewed_period(
    late: timedelta, world: BillingWorld
) -> None:
    assert world.change("starter")[0] == 200
    world.provider.now = day(30) + late

    status, answer = world.change("starter", KEY, timing=PERIOD_END)

    assert (status, answer["timing"]) == (200, "period_end")
    assert (world.plan(), world.scheduled()) == ("farm@1", "starter@1")
    assert len(world.provider.sent) == 1


def test_an_upgrade_that_became_a_keep_removes_nothing(world: BillingWorld) -> None:
    assert world.preview("pro")[1]["timing"] == "now"
    assert world.change("pro")[0] == 200
    assert world.change("starter")[0] == 200

    assert world.change("pro", KEY, timing=NOW) == OUTDATED

    assert (world.plan(), world.scheduled()) == ("pro@1", "starter@1")
    assert len(world.provider.sent) == 2


@pytest.mark.parametrize(("plan", "timing"), [("pro", NOW), ("starter", PERIOD_END)])
def test_an_open_change_is_joined_only_with_its_timing(
    plan: str, timing: PlanChangeTiming, world: BillingWorld
) -> None:
    world.provider.losses = [False]
    assert world.change(plan, KEY, timing=timing) == UNCONFIRMED
    for other in set(PlanChangeTiming) - {timing}:
        assert world.change(plan, "another-tab-1", timing=other) == _refused("plan_change_open")
    assert len(world.provider.sent) == 1


def test_an_open_change_is_joined_only_with_its_target(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED

    other = world.change("business", "another-tab-1", timing=NOW)

    assert other == _refused("plan_change_open")
    assert len(world.provider.sent) == 1
    assert world.plan() == "farm@1"


def test_a_key_with_another_timing_is_another_request(world: BillingWorld) -> None:
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED
    assert world.change("pro", KEY, timing=KEEP) == _refused("plan_change_open")
    first = world.change("pro", KEY)
    assert first[0] == 200

    status, kept = world.change("pro", KEY, timing=KEEP)

    assert (status, kept["timing"]) == (200, "keep")
    assert world.change("pro", KEY) == first
    assert len(world.provider.sent) == 2


@pytest.mark.parametrize("body", [{}, {"timing": "later"}, {"timing": None}])
def test_a_change_names_the_timing_that_was_shown(
    body: dict[str, Any], world: BillingWorld
) -> None:
    assert world.ask("POST", CHANGES, {"plan_key": "pro", **body})[0] == 422
    assert world.ask("POST", PREVIEW, {"plan_key": "pro"})[0] == 200
    assert world.provider.sent == []


SOLD = ("starter", "farm", "pro")
TABS = (KEY, "another-tab-1")
CHOICES = [
    (current, scheduled, plan)
    for at, current in enumerate(SOLD)
    for scheduled in (None, *SOLD[:at])
    for plan in SOLD
]


@settings(max_examples=50, deadline=None)
@given(
    choice=st.sampled_from(CHOICES),
    timing=st.sampled_from((PERIOD_END, KEEP)),
    before=st.integers(min_value=0, max_value=600),
    losses=st.lists(st.booleans(), min_size=1, max_size=2),
    retries=st.lists(
        st.tuples(st.integers(min_value=0, max_value=720), st.sampled_from(TABS), st.booleans()),
        min_size=1,
        max_size=4,
    ),
)
@example(
    ("farm", "starter", "farm"), KEEP, 60, [False, False], [(720, KEY, True), (0, TABS[1], True)]
)
@example(("pro", "starter", "farm"), PERIOD_END, 60, [False], [(60, KEY, True)])
def test_a_request_that_did_not_say_now_never_charges(
    choice: tuple[str, str | None, str],
    timing: PlanChangeTiming,
    before: int,
    losses: list[bool],
    retries: list[tuple[int, str, bool]],
) -> None:
    current, scheduled, plan = choice
    with pytest.MonkeyPatch.context() as patch:
        for world in open_world(patch):
            world.subscribe(f"{current}@1")
            if scheduled is not None:
                assert world.change(scheduled)[0] == 200
            world.provider.now = day(30) - timedelta(seconds=before)
            for tab, reached in zip(TABS, losses, strict=False):
                world.provider.losses = [reached]
                world.change(plan, tab, timing=timing)
            assert world.plan() == f"{current}@1"
            world.provider.start_next_period("cus_1", "sub_a")
            renewed = world.plan()
            for seconds, tab, answered in retries:
                world.wait(seconds=seconds)
                world.provider.losses = [] if answered else [True]
                world.change(plan, tab, timing=timing)
                assert world.plan() == renewed


def test_an_answer_is_kept_with_a_numeric_ttl(world: BillingWorld) -> None:
    assert world.change("pro", KEY)[0] == 200
    (ttl,) = [
        item["expires_at"]
        for item in world.farm.dynamo.items.values()
        if str(item.get("entity_type", "")).endswith("plan_change_answer")
    ]
    assert isinstance(ttl, int)


def test_a_change_that_moved_while_unanswered_is_unconfirmed(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def moved(*_: object) -> None:
        raise ConflictError("the plan change moved")

    monkeypatch.setattr(world.state.billing_store, "save_plan_change", moved)
    world.provider.losses = [False]
    assert world.change("pro", KEY) == UNCONFIRMED
