from collections.abc import Iterator
from datetime import datetime, timedelta

import pytest
from hypothesis import given

from limnopulse_api.services.billing_overview import billing_dates
from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    InvoiceState,
    StopKind,
    SubscriptionEnd,
    effective_status,
    stop_is_allowed,
)
from limnopulse_core.domain.roles import TenantRole
from tests.support.billing_api_world import (
    ENTITLEMENTS,
    PLANS,
    SUBSCRIPTION,
    SUMMARY,
    BillingWorld,
    open_world,
)
from tests.support.billing_strategies import (
    DAY_ZERO,
    billing_facts,
    day,
    days,
    invoice,
    subscription,
)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch)


@pytest.fixture
def audited(monkeypatch: pytest.MonkeyPatch) -> Iterator[BillingWorld]:
    yield from open_world(monkeypatch, EnforcementMode.AUDIT)


PROVIDER_NAMES = ("cus_", "sub_a", "price_1", "price_id", "cs_", "stripe")
STOPPED = BillingFacts(
    basis=BillingBasis.TRIAL,
    trial_started_at=day(-60),
    notice_at=day(-35),
    stopped_at=day(-10),
    stop_kind=StopKind.SUSPENDED,
)


def test_the_summary_of_a_trial_explains_its_dates(world: BillingWorld) -> None:
    status, summary = world.ask("GET", SUMMARY)

    assert (status, summary["status"], summary["basis"]) == (200, "trial", "trial")
    assert (summary["enforcement"], summary["initialized"]) == ("enforce", True)
    assert summary["plan"]["plan_version_id"] == "trial@1"
    dates = summary["dates"]
    started, ends = (datetime.fromisoformat(dates[f"trial_{n}"]) for n in ("started_at", "ends_at"))
    assert ends - started == LAUNCH_PERIODS.trial
    assert datetime.fromisoformat(dates["stop_not_before"]) == ends + LAUNCH_PERIODS.restricted
    assert summary["monitoring_stopped_at"] is None
    assert {"dimension": "devices", "initialized": True, "used": 0, "limit": 2} in summary["usage"]


def test_the_summary_says_when_monitoring_stopped(world: BillingWorld) -> None:
    world.farm.save(facts=STOPPED)
    summary = world.ask("GET", SUMMARY)[1]
    assert (summary["status"], summary["stop_kind"]) == ("suspended", "suspended")
    assert datetime.fromisoformat(summary["monitoring_stopped_at"]) == day(-10)
    assert datetime.fromisoformat(summary["dates"]["history_readable_until"]) == day(20)


def test_monitoring_does_not_stop_in_audit_mode(audited: BillingWorld) -> None:
    audited.farm.save(facts=STOPPED)
    summary = audited.ask("GET", SUMMARY)[1]
    assert (summary["enforcement"], summary["monitoring_stopped_at"]) == ("audit", None)
    actions = audited.ask("GET", ENTITLEMENTS)[1]["actions"]
    verdicts = {item["action"]: (item["allowed"], item["enforced"]) for item in actions}
    assert verdicts["ingest_telemetry"] == (False, False)
    assert verdicts["critical_sms"] == (False, True)


@pytest.mark.parametrize("mode", list(EnforcementMode))
def test_the_history_closes_in_the_overview_when_it_closes_in_the_routes(
    mode: EnforcementMode, monkeypatch: pytest.MonkeyPatch
) -> None:
    def shown(world: BillingWorld) -> tuple[bool, bool, str]:
        actions = world.ask("GET", ENTITLEMENTS)[1]["actions"]
        (history,) = [item for item in actions if item["action"] == "read_history"]
        return history["allowed"], history["enforced"], history["reason"]

    enforced = mode is EnforcementMode.ENFORCE
    for world in open_world(monkeypatch, mode):
        world.farm.save(facts=STOPPED)
        closes = day(-10) + LAUNCH_PERIODS.history
        world.provider.now = closes - timedelta(seconds=1)
        assert shown(world) == (True, enforced, "allowed")
        world.provider.now = closes
        assert shown(world) == (False, enforced, "history_window_closed")


def test_usage_that_is_not_initialized_is_said_and_not_shown(world: BillingWorld) -> None:
    partition = f"TENANT#{world.tenant_id}"
    world.farm.dynamo.items[(partition, "USAGE#devices")].update(initialized=False, used=-3)
    del world.farm.dynamo.items[(partition, "USAGE#sites")]
    for path in (SUMMARY, ENTITLEMENTS):
        usage = {item["dimension"]: item for item in world.ask("GET", path)[1]["usage"]}
        for dimension in ("devices", "sites"):
            assert (usage[dimension]["initialized"], usage[dimension]["used"]) == (False, None)
        assert usage["components"]["initialized"] is True


def test_a_tenant_from_before_billing_has_no_status_yet(world: BillingWorld) -> None:
    partition = f"TENANT#{world.tenant_id}"
    for name in ("BILLING#ACCOUNT", "BILLING#ENTITLEMENTS"):
        del world.farm.dynamo.items[(partition, name)]
    status, summary = world.ask("GET", SUMMARY)
    assert status == 200
    assert (summary["initialized"], summary["status"], summary["plan"], summary["dates"]) == (
        False,
        None,
        None,
        None,
    )
    actions = world.ask("GET", ENTITLEMENTS)[1]["actions"]
    assert {item["reason"] for item in actions} == {"entitlement_snapshot_missing"}


def test_a_snapshot_with_an_unknown_plan_is_unavailable(world: BillingWorld) -> None:
    key = (f"TENANT#{world.tenant_id}", "BILLING#ENTITLEMENTS")
    world.farm.dynamo.items[key]["plan_version_id"] = "farm@9"
    assert world.ask("GET", SUMMARY)[0] == 503


def test_the_reads_name_no_provider_object(world: BillingWorld) -> None:
    world.subscribe()
    world.checkout()
    for path in (SUMMARY, ENTITLEMENTS, PLANS):
        text = str(world.ask("GET", path)[1])
        assert [name for name in PROVIDER_NAMES if name in text] == []


def test_each_date_comes_from_its_fact() -> None:
    facts = BillingFacts(
        basis=BillingBasis.SUBSCRIPTION,
        subscribed_at=day(0),
        last_payment_at=day(0),
        paid_through=day(30),
        ended_at=day(33),
        end_reason=SubscriptionEnd.NON_PAYMENT,
        unpaid_at=day(31),
        stopped_at=day(55),
        stop_kind=StopKind.SUSPENDED,
    )
    dates = billing_dates(facts, day(60))
    assert dates.trial_ends_at is None
    assert dates.subscription_ended_at == day(33)
    assert dates.grace_ends_at is not None
    assert dates.history_readable_until is not None
    assert day(33) <= dates.grace_ends_at < day(55) < dates.history_readable_until


def test_the_plans_list_what_is_offered(world: BillingWorld) -> None:
    items = world.ask("GET", PLANS)[1]["items"]
    assert [item["plan_key"] for item in items] == ["starter", "farm", "pro", "business"]
    assert [len(item["offers"]) for item in items] == [2, 2, 2, 0]
    assert items[1]["limits"]["devices_max"] == 25


@given(billing_facts(), days())
def test_the_dates_agree_with_the_status_and_the_stop(facts: BillingFacts, at: datetime) -> None:
    dates = billing_dates(facts, at)
    status = effective_status(facts, at)
    if facts.stopped_at is not None:
        assert dates.restricted_from is None and dates.stop_not_before is None
        return
    restricted = dates.restricted_from is not None and at >= dates.restricted_from
    assert (status is BillingStatus.RESTRICTED) is restricted
    if stop_is_allowed(facts, at, at, settling=False):
        assert dates.stop_not_before is not None and dates.stop_not_before <= at


def test_a_stop_is_never_announced_before_its_notice() -> None:
    facts = BillingFacts(basis=BillingBasis.TRIAL, trial_started_at=DAY_ZERO)
    assert billing_dates(facts, day(40)).stop_not_before == day(43)
    noticed = facts.model_copy(update={"notice_at": day(41)})
    assert billing_dates(noticed, day(50)).stop_not_before == day(41) + timedelta(days=3)


NOTHING_CHANGES = {"ends_at": None, "scheduled_plan": None}


def test_the_subscription_shows_a_scheduled_downgrade_and_its_date(world: BillingWorld) -> None:
    world.subscribe()
    assert world.change("starter")[0] == 200

    status, answer = world.ask("GET", SUBSCRIPTION)

    assert (status, answer["ends_at"]) == (200, None)
    assert answer["scheduled_plan"]["plan_version_id"] == "starter@1"
    assert datetime.fromisoformat(answer["scheduled_plan"]["effective_at"]) == day(30)
    assert [name for name in PROVIDER_NAMES if name in str(answer)] == []


def test_the_subscription_shows_a_cancellation_at_period_end(world: BillingWorld) -> None:
    world.subscribe()
    world.provider.cancel_at_period_end("sub_a")

    status, answer = world.ask("GET", SUBSCRIPTION)

    assert (status, answer["scheduled_plan"]) == (200, None)
    assert datetime.fromisoformat(answer["ends_at"]) == day(30)
    assert [name for name in PROVIDER_NAMES if name in str(answer)] == []


def test_a_subscription_with_nothing_scheduled_says_so(world: BillingWorld) -> None:
    world.subscribe()
    assert world.ask("GET", SUBSCRIPTION) == (200, NOTHING_CHANGES)


def test_an_open_plan_change_does_not_hide_the_subscription(world: BillingWorld) -> None:
    world.subscribe()
    world.provider.losses = [False]
    assert world.change("starter")[0] == 503

    assert world.ask("GET", SUBSCRIPTION) == (200, NOTHING_CHANGES)


@pytest.mark.parametrize("linked", [False, True])
def test_without_a_live_subscription_there_is_nothing_to_read(
    linked: bool, world: BillingWorld
) -> None:
    if linked:
        world.link()
    answer = world.ask("GET", SUBSCRIPTION)
    assert answer == (409, {"detail": "no_active_subscription"})


@pytest.mark.parametrize("operation", ["retrieve_evidence", "read_plan_state"])
def test_a_provider_that_is_down_is_not_read_as_nothing_scheduled(
    operation: str, world: BillingWorld, caplog: pytest.LogCaptureFixture
) -> None:
    world.subscribe()
    world.provider.failures[operation] = [BillingProviderErrorCode.CONNECTION_FAILED]

    answer = world.ask("GET", SUBSCRIPTION)

    assert answer == (503, {"detail": "billing_provider_unavailable"})
    assert "billing provider call failed" in caplog.text


def test_the_polled_reads_never_ask_the_provider(
    world: BillingWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.subscribe()
    asked: list[str] = []
    enter = world.provider._enter

    async def record(operation: str) -> None:
        asked.append(operation)
        await enter(operation)

    monkeypatch.setattr(world.provider, "_enter", record)
    for path in (SUMMARY, ENTITLEMENTS, PLANS):
        assert world.ask("GET", path)[0] == 200
    assert asked == []

    assert world.ask("GET", SUBSCRIPTION)[0] == 200
    assert asked == ["retrieve_evidence", "read_plan_state"]


def test_a_subscription_that_ended_is_not_read(world: BillingWorld) -> None:
    paid = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
    world.subscribe(facts=subscription(paid, ended=1, reason=SubscriptionEnd.CUSTOMER))
    assert world.ask("GET", SUBSCRIPTION) == (409, {"detail": "no_active_subscription"})


def test_a_subscription_that_ends_during_the_read_is_not_shown(world: BillingWorld) -> None:
    world.subscribe()
    world.provider.before["read_plan_state"] = lambda: world.provider.subscriptions.clear()
    assert world.ask("GET", SUBSCRIPTION) == (409, {"detail": "no_active_subscription"})


def test_an_outsider_or_a_removed_admin_does_not_read_the_subscription(
    world: BillingWorld,
) -> None:
    denied = (403, {"detail": "tenant access denied"})
    world.join("sub_2", TenantRole.ADMIN)
    assert world.ask("GET", SUMMARY, user="sub_2")[0] == 200
    world.join("sub_2", TenantRole.ADMIN, status="removed")
    assert world.ask("GET", SUBSCRIPTION, user="sub_2") == denied
    assert world.ask("GET", SUBSCRIPTION, user="outsider") == denied
    users = [user for action, user in world.actions() if action == "billing.subscription.denied"]
    assert sorted(users) == ["outsider", "sub_2"]


def test_without_a_provider_the_subscription_is_unavailable(world: BillingWorld) -> None:
    world.subscribe()
    world.state.billing_gateway = None
    assert world.ask("GET", SUBSCRIPTION) == (503, {"detail": "billing_unavailable"})


@pytest.mark.parametrize("role", list(TenantRole))
def test_only_an_owner_or_admin_reads_the_subscription_and_it_is_audited(
    role: TenantRole, world: BillingWorld
) -> None:
    world.subscribe()
    world.join("sub_2", role)

    status, answer = world.ask("GET", SUBSCRIPTION, user="sub_2")

    if role in {TenantRole.OWNER, TenantRole.ADMIN}:
        assert (status, answer) == (200, NOTHING_CHANGES)
        assert world.actions() == [("billing.subscription.allowed", "sub_2")]
    else:
        assert (status, answer) == (403, {"detail": "tenant access denied"})
        assert world.actions() == [("billing.subscription.denied", "sub_2")]


def test_the_subscription_declares_only_what_it_can_answer(world: BillingWorld) -> None:
    paths = world.farm.http.get("/openapi.json").json()["paths"]
    operation = paths["/v1/tenants/{tenant_id}/billing/subscription"]["get"]
    assert set(operation["responses"]) == {"200", "403", "409", "422", "503"}
