import asyncio
from collections.abc import Iterator
from typing import Any

import pytest

from limnopulse_api.services.billing import (
    BillingAuthor,
    BillingDetail,
    BillingRefusal,
    BillingRefused,
)
from limnopulse_api.services.billing_plan_changes import BillingPlanChangeService
from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import InvoiceState, SubscriptionEnd
from limnopulse_core.domain.plan_change_requests import (
    SEND_LEASE,
    PlanChangeFailure,
    PlanChangeState,
    settle,
    start_sending,
)
from limnopulse_core.domain.plans import PlanKey
from tests.support.billing_api_world import OWNER, SUMMARY, BillingWorld, open_world
from tests.support.billing_strategies import DAY_ZERO, day, invoice, subscription
from tests.support.quota_farm import DEVICES

PAID = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
UNCONFIRMED = (503, {"detail": "plan_change_unconfirmed"})
KEY = "one-click-1"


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
    assert world.change("starter", KEY) == _refused("idempotency_key_reused")
    world.provider.late.clear()
    assert world.change("pro", KEY)[0] == 200
    assert world.change("starter", KEY) == _refused("idempotency_key_reused")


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
                *(service.change(PlanKey.PRO, name * 64, author) for name in "aab"),
                return_exceptions=True,
            )
        )

    outcomes = asyncio.run(clicks())

    assert len(set(_keys(world))) == 1
    assert world.plan() == "pro@1"
    assert {str(out) for out in outcomes if isinstance(out, Exception)} <= {"plan_change_running"}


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
            await service.change(PlanKey.PRO, "a" * 64, author)
        return held

    monkeypatch.setattr(world.store, "get_plan_change", overtaken)

    with pytest.raises(BillingRefused) as refused:
        asyncio.run(service.change(PlanKey.PRO, "b" * 64, author))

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
