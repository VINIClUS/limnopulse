from collections.abc import Iterator
from datetime import datetime, timedelta

import pytest
from hypothesis import given

from limnopulse_api.services.billing_overview import billing_dates
from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    StopKind,
    SubscriptionEnd,
    effective_status,
    stop_is_allowed,
)
from tests.support.billing_api_world import (
    ENTITLEMENTS,
    PLANS,
    SUMMARY,
    BillingWorld,
    open_world,
)
from tests.support.billing_strategies import DAY_ZERO, billing_facts, day, days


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
