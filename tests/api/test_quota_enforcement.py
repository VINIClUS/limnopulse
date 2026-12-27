import asyncio
import logging
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.adapters.dynamodb_billing import DynamoBillingRepository
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingBasis,
    BillingFacts,
    EnforcementMode,
    StopKind,
)
from limnopulse_core.domain.entitlement_decisions import tenant_limit
from limnopulse_core.domain.plans import catalog_plan_version
from tests.support.counted_writes import is_usage
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_farm import (
    ACCOUNT,
    ACCOUNTS,
    DEVICES,
    HEADERS,
    LEGACY_DEVICES,
    OPERATIONS,
    PONDS,
    PROBE,
    RULES,
    SITES,
    Farm,
    components_of,
    open_farm,
    operate,
    rule_body,
)

FULL = {"detail": "quota_exceeded"}
DECISIONS = "limnopulse_core.adapters.entitlement_lookup"


@pytest.fixture
def trial(monkeypatch: pytest.MonkeyPatch) -> Iterator[Farm]:
    yield from open_farm(
        monkeypatch,
        Settings(app_env="test", billing_enforcement=EnforcementMode.ENFORCE),
        IngestionDynamoClient(),
    )


@pytest.fixture
def audited(monkeypatch: pytest.MonkeyPatch) -> Iterator[Farm]:
    yield from open_farm(monkeypatch, Settings(app_env="test"), IngestionDynamoClient())


def test_a_new_trial_tenant_starts_with_its_records_and_counters(trial: Farm) -> None:
    assert trial.usage() == {dimension.value: (0, True) for dimension in COUNTED_DIMENSIONS}
    account = asyncio.run(trial.store.get_billing_account(trial.tenant_id))
    snapshot = asyncio.run(trial.store.get_entitlement_snapshot(trial.tenant_id))
    tenants = asyncio.run(trial.store.list_billed_tenants(cursor=None, limit=5))
    assert account is not None and account.plan_version_id == "trial@1"
    assert snapshot is not None and snapshot.snapshot_version == 1
    assert trial.tenant_id in str(tenants)


def test_the_trial_limits_hold_on_every_v2_create(trial: Farm) -> None:
    trial.made(SITES, {"name": "North"})
    assert trial.call("POST", SITES, {"name": "South"}).status_code == 402
    device = trial.made(DEVICES, {"name": "One"}, "device-key-1")
    trial.made(DEVICES, {"name": "Two"})
    denied = trial.call("POST", DEVICES, {"name": "Three"})
    assert (denied.status_code, denied.json()) == (402, FULL)
    replayed = trial.call("POST", DEVICES, {"name": "One"}, "device-key-1")
    assert (replayed.status_code, replayed.json()) == (201, device)
    for _ in range(4):
        trial.made(components_of(device["device_id"]), PROBE)
    denied = trial.call("POST", components_of(device["device_id"]), PROBE)
    assert (denied.status_code, denied.json()) == (402, FULL)
    denied = trial.call("POST", ACCOUNTS, ACCOUNT)
    assert (denied.status_code, denied.json()) == (402, FULL)
    trial.save(plan="farm@1")
    trial.made(ACCOUNTS, ACCOUNT)

    assert trial.usage() == {
        "sites": (1, True),
        "devices": (2, True),
        "components": (4, True),
        "connector_accounts": (1, True),
        "active_alert_rules": (0, True),
    }


@pytest.mark.parametrize(
    ("path", "body", "earlier"),
    [(SITES, {"name": "N"}, 0), (DEVICES, {"name": "N"}, 1), (ACCOUNTS, ACCOUNT, 0)],
)
def test_a_twin_request_that_took_the_last_place_is_replayed(
    path: str, body: dict[str, Any], earlier: int, trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    trial.save(plan="farm@1" if path == ACCOUNTS else "trial@1")
    for _ in range(earlier):
        trial.made(path, body)
    read = trial.dynamo.get_item
    twins: list[Any] = []

    def interrupted(**request: Any) -> Any:
        if request["Key"]["SK"] == {"S": "BILLING#ENTITLEMENTS"}:
            monkeypatch.setattr(trial.dynamo, "get_item", read)
            twins.append(trial.made(path, body, "twin-key-1"))
        return read(**request)

    monkeypatch.setattr(trial.dynamo, "get_item", interrupted)
    created = trial.made(path, body, "twin-key-1")

    assert twins == [created]
    assert trial.call("POST", path, body).status_code == 402


def test_the_default_site_of_a_pond_is_checked_with_it(trial: Farm) -> None:
    trial.made(SITES, {"name": "North"})
    before = dict(trial.dynamo.items)

    denied = trial.call("POST", PONDS, {"name": "West"})

    assert (denied.status_code, denied.json()) == (402, FULL)
    assert trial.dynamo.items == before


def interposed(farm: Farm, monkeypatch: pytest.MonkeyPatch, other: Callable[[], Any]) -> list[Any]:
    read = farm.dynamo.get_item
    raced: list[Any] = []

    def interrupted(**request: Any) -> Any:
        if request["Key"]["SK"] == {"S": "BILLING#ENTITLEMENTS"} and request.get("ConsistentRead"):
            monkeypatch.setattr(farm.dynamo, "get_item", read)
            raced.append(other())
        return read(**request)

    monkeypatch.setattr(farm.dynamo, "get_item", interrupted)
    return raced


def test_a_first_pond_that_lost_the_default_site_is_planned_again(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    raced = interposed(trial, monkeypatch, lambda: trial.call("POST", PONDS, {"name": "A"}))

    outer = trial.call("POST", PONDS, {"name": "B"})

    assert [response.status_code for response in raced] == [201]
    assert outer.status_code == 201, outer.text
    assert trial.usage()["sites"] == (1, True)


def test_a_rename_that_lost_the_default_site_is_planned_again(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    ponds = [trial.made(PONDS, {"name": name}) for name in ("A", "B")]
    partition = f"TENANT#{trial.tenant_id}"
    for key in list(trial.dynamo.items):
        if key[1].startswith(("SITE#", "ASSET#")) or key[0].startswith("ASSET#"):
            del trial.dynamo.items[key]
        elif key[1].startswith("POND#"):
            links = {"v2_site_id", "v2_asset_id", "v2_projection_version"}
            row = trial.dynamo.items[key]
            trial.dynamo.items[key] = {n: v for n, v in row.items() if n not in links}
    counter = (partition, "USAGE#sites")
    trial.dynamo.items[counter] = {**trial.dynamo.items[counter], "used": 0}
    assert trial.usage()["sites"] == (0, True)

    def rename(pond: dict[str, Any]) -> Any:
        body = {"expected_version": 1, "name": f"{pond['name']}2"}
        return trial.call("PATCH", f"{PONDS}/{pond['pond_id']}", body)

    raced = interposed(trial, monkeypatch, lambda: rename(ponds[0]))

    outer = rename(ponds[1])

    assert [response.status_code for response in raced] == [200]
    assert outer.status_code == 200, outer.text
    assert trial.usage()["sites"] == (1, True)


def test_a_denial_that_outlives_the_second_plan_is_raised(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    trial.made(SITES, {"name": "North"})
    before = dict(trial.dynamo.items)
    read = trial.dynamo.get_item
    snapshots: list[Any] = []

    def counted(**request: Any) -> Any:
        if request["Key"]["SK"] == {"S": "BILLING#ENTITLEMENTS"}:
            snapshots.append(request)
        return read(**request)

    monkeypatch.setattr(trial.dynamo, "get_item", counted)

    denied = trial.call("POST", PONDS, {"name": "West"})

    assert (denied.status_code, denied.json()) == (402, FULL)
    assert len(snapshots) == 2
    assert trial.dynamo.items == before


def test_a_v1_device_is_denied_with_its_default_component(trial: Farm) -> None:
    pond = trial.made(PONDS, {"name": "West"})
    device = trial.made(DEVICES, {"name": "One"})
    for _ in range(4):
        trial.made(components_of(device["device_id"]), PROBE)
    before = dict(trial.dynamo.items)

    denied = trial.call("POST", LEGACY_DEVICES, {"pond_id": pond["pond_id"], "name": "Probe"})

    assert (denied.status_code, denied.json()) == (402, FULL)
    assert trial.dynamo.items == before
    assert trial.usage()["devices"] == (1, True)


def test_v1_creates_count_and_stop_at_the_limit(trial: Farm) -> None:
    pond = trial.made(PONDS, {"name": "West"})
    trial.made(PONDS, {"name": "East"})
    body = {"pond_id": pond["pond_id"], "name": "Probe"}
    device = trial.made(LEGACY_DEVICES, body)
    trial.made(LEGACY_DEVICES, body)
    assert trial.call("POST", LEGACY_DEVICES, body).status_code == 402
    renamed = trial.call(
        "PATCH", f"{LEGACY_DEVICES}/{device['device_id']}", {"expected_version": 1, "name": "N"}
    )
    assert renamed.status_code == 200

    usage = trial.usage()
    assert (usage["sites"], usage["devices"], usage["components"]) == (
        (1, True),
        (2, True),
        (2, True),
    )


def test_a_release_makes_room_again(trial: Farm) -> None:
    devices = [trial.made(DEVICES, {"name": name}) for name in ("One", "Two")]
    trial.stop()
    retired = trial.call(
        "PATCH",
        f"{DEVICES}/{devices[0]['device_id']}",
        {"expected_version": 1, "status": "decommissioned"},
    )
    assert retired.status_code == 200, retired.text
    denied = trial.call("POST", DEVICES, {"name": "Three"})
    assert (denied.status_code, denied.json()) == (402, {"detail": "billing_status_denies"})
    trial.save(plan="trial@1", facts=None)
    trial.made(DEVICES, {"name": "Three"})
    assert trial.usage()["devices"] == (2, True)


def test_alert_rules_count_when_they_are_enabled(trial: Farm) -> None:
    body = rule_body(trial)
    rules = [trial.made(RULES, body, f"rule-key-{number}") for number in range(3)]
    asleep = trial.made(RULES, {**body, "enabled": False})
    denied = trial.call("POST", RULES, body)
    assert (denied.status_code, denied.json()) == (402, FULL)
    wake = {"expected_version": 1, "enabled": True}
    denied = trial.call("PATCH", f"{RULES}/{asleep['rule_id']}", wake)
    assert (denied.status_code, denied.json()) == (402, FULL)
    replacement = {**body, "expected_version": 1, "threshold": 31}
    path = f"{RULES}/{rules[0]['rule_id']}/replace"
    replaced = trial.made(path, replacement, "replace-key-1")
    assert trial.made(path, replacement, "replace-key-1") == replaced
    woken_by_replace = trial.call(
        "POST", f"{RULES}/{asleep['rule_id']}/replace", {**replacement, "enabled": True}
    )
    assert (woken_by_replace.status_code, woken_by_replace.json()) == (402, FULL)
    slept = trial.call(
        "PATCH", f"{RULES}/{rules[1]['rule_id']}", {"expected_version": 1, "enabled": False}
    )
    assert slept.status_code == 200
    woken = trial.call("PATCH", f"{RULES}/{asleep['rule_id']}", wake)
    assert woken.status_code == 200, woken.text
    assert trial.usage()["active_alert_rules"] == (3, True)


@pytest.mark.parametrize("stale", ["toggle", "replace"])
def test_a_rule_write_that_lost_to_a_toggle_changes_no_counter(
    stale: str, trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = rule_body(trial)
    path = f"{RULES}/{trial.made(RULES, body)['rule_id']}"
    change = {"expected_version": 1, "enabled": False}
    send = trial.dynamo.transact_write_items
    winners: list[Any] = []

    def interrupted(**request: Any) -> Any:
        monkeypatch.setattr(trial.dynamo, "transact_write_items", send)
        winners.append(trial.call("PATCH", path, change))
        return send(**request)

    monkeypatch.setattr(trial.dynamo, "transact_write_items", interrupted)
    lost = (
        trial.call("PATCH", path, change)
        if stale == "toggle"
        else trial.call("POST", f"{path}/replace", {**body, **change})
    )

    assert [winner.status_code for winner in winners] == [200]
    assert lost.status_code == 409, lost.text
    assert trial.usage()["active_alert_rules"] == (0, True)


@pytest.mark.parametrize(("provider", "counted"), [("aws_iot", 1), ("mqtt_direct", 0)])
def test_a_revoked_account_releases_only_what_it_counted(
    provider: str, counted: int, trial: Farm
) -> None:
    trial.save(plan="farm@1")
    account = trial.made(ACCOUNTS, {**ACCOUNT, "provider_key": provider})
    assert trial.usage()["connector_accounts"] == (counted, True)

    path = f"{ACCOUNTS}/{account['integration_account_id']}/status"
    revoked = trial.call("POST", path, {"expected_version": 1, "status": "revoked"})

    assert revoked.status_code == 200, revoked.text
    assert trial.usage()["connector_accounts"] == (0, True)


def test_a_twin_replacement_that_took_the_last_place_is_replayed(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = rule_body(trial)
    for _ in range(2):
        trial.made(RULES, body)
    sleeping = trial.made(RULES, {**body, "enabled": False})
    path = f"{RULES}/{sleeping['rule_id']}/replace"
    replacement = {**body, "expected_version": 1}
    twins = interposed(trial, monkeypatch, lambda: trial.made(path, replacement, "twin-key-1"))

    created = trial.made(path, replacement, "twin-key-1")

    assert twins == [created]
    assert trial.usage()["active_alert_rules"] == (3, True)


def test_a_twin_replacement_between_the_reads_of_a_denial_is_replayed(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = rule_body(trial)
    live = [trial.made(RULES, body) for _ in range(3)]
    sleeping = trial.made(RULES, {**body, "enabled": False})
    rules = RULES.replace("{t}", trial.tenant_id)
    path = f"{rules}/{sleeping['rule_id']}/replace"
    replacement = {**body, "expected_version": 1}
    keyed = {**HEADERS, "Idempotency-Key": "twin-key-1"}
    second = TestClient(trial.http.app)
    read = trial.dynamo.get_item
    twins: list[Any] = []
    denied = False

    def interrupted(**request: Any) -> Any:
        nonlocal denied
        key = request["Key"]["SK"]["S"]
        denied = denied or key.startswith("USAGE#")
        if denied and key.startswith("ALERT_RULE#"):
            monkeypatch.setattr(trial.dynamo, "get_item", read)
            release = {"expected_version": 1, "enabled": False}
            released = f"{rules}/{live[0]['rule_id']}"
            twins.append(second.patch(released, json=release, headers=HEADERS))
            twins.append(second.post(path, json=replacement, headers=keyed))
        return read(**request)

    monkeypatch.setattr(trial.dynamo, "get_item", interrupted)

    outer = trial.call("POST", path, replacement, "twin-key-1")

    assert [twin.status_code for twin in twins] == [200, 201]
    assert outer.status_code == 201, outer.text
    assert outer.json() == twins[1].json()
    assert trial.usage()["active_alert_rules"] == (3, True)


def test_the_history_of_a_trial_ends_after_seven_days(trial: Farm) -> None:
    asset = rule_body(trial)["asset_id"]
    now = datetime.now(UTC)

    def read(days: float) -> Any:
        start = (now - timedelta(days=days)).isoformat().replace("+00:00", "Z")
        return trial.http.get(
            f"/v2/tenants/{trial.tenant_id}/observations",
            params={"asset_id": asset, "start": start},
            headers=HEADERS,
        )

    def summary(period: str) -> Any:
        return trial.http.get(
            f"/v2/tenants/{trial.tenant_id}/observations/summary",
            params={"asset_id": asset, "period": period},
            headers=HEADERS,
        )

    beyond = {"detail": "history_beyond_horizon"}
    assert read(6.9).status_code == 200
    assert (read(7.1).status_code, read(7.1).json()) == (402, beyond)
    assert [summary(period).status_code for period in ("24h", "7d", "30d")] == [200, 200, 402]
    latest = trial.http.get(
        f"/v2/tenants/{trial.tenant_id}/observations/latest",
        params={"asset_id": asset},
        headers=HEADERS,
    )
    assert latest.status_code == 200
    trial.dynamo.items.pop((f"TENANT#{trial.tenant_id}", "BILLING#ENTITLEMENTS"))
    assert read(20).status_code == 200


def close_history(farm: Farm) -> None:
    now = datetime.now(UTC)
    farm.save(
        facts=BillingFacts(
            basis=BillingBasis.TRIAL,
            trial_started_at=now - timedelta(days=120),
            stopped_at=now - timedelta(days=100),
            stop_kind=StopKind.SUSPENDED,
        )
    )


def latest_observations(farm: Farm, asset: str) -> Any:
    return farm.http.get(
        f"/v2/tenants/{farm.tenant_id}/observations/latest",
        params={"asset_id": asset},
        headers=HEADERS,
    )


def test_the_latest_observations_close_with_the_history(
    trial: Farm, caplog: pytest.LogCaptureFixture
) -> None:
    asset = rule_body(trial)["asset_id"]
    close_history(trial)

    with caplog.at_level(logging.INFO, logger=DECISIONS):
        latest = latest_observations(trial, asset)

    assert (latest.status_code, latest.json()) == (402, {"detail": "history_window_closed"})
    assert any("reason=history_window_closed" in record.getMessage() for record in caplog.records)


def test_a_slow_snapshot_read_does_not_hold_the_history(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    asset = rule_body(trial)["asset_id"]
    close_history(trial)
    read = DynamoBillingRepository.get_entitlement_snapshot

    async def slow(store: DynamoBillingRepository, tenant_id: str, *, consistent: bool) -> Any:
        await asyncio.sleep(0.2)
        return await read(store, tenant_id, consistent=consistent)

    monkeypatch.setattr(DynamoBillingRepository, "get_entitlement_snapshot", slow)
    monkeypatch.setattr(f"{DECISIONS}.LOOKUP_SECONDS", 0.01)

    assert latest_observations(trial, asset).status_code == 200


def test_a_create_reads_the_snapshot_consistently(
    trial: Farm, monkeypatch: pytest.MonkeyPatch
) -> None:
    read = trial.dynamo.get_item
    consistency: list[bool] = []

    def recorded(**request: Any) -> Any:
        if request["Key"]["SK"] == {"S": "BILLING#ENTITLEMENTS"}:
            consistency.append(request.get("ConsistentRead", False))
        return read(**request)

    monkeypatch.setattr(trial.dynamo, "get_item", recorded)
    trial.made(DEVICES, {"name": "One"})

    assert consistency == [True]


def test_a_snapshot_of_an_unknown_plan_version_never_admits_a_create(trial: Farm) -> None:
    snapshot = trial.dynamo.items[(f"TENANT#{trial.tenant_id}", "BILLING#ENTITLEMENTS")]
    snapshot["plan_version_id"] = "trial@99"

    denied = trial.call("POST", DEVICES, {"name": "One"})

    assert (denied.status_code, denied.json()) == (503, {"detail": "service unavailable"})


def test_an_unreadable_snapshot_never_admits_a_create(trial: Farm) -> None:
    snapshot = trial.dynamo.items.pop((f"TENANT#{trial.tenant_id}", "BILLING#ENTITLEMENTS"))
    missing = trial.call("POST", DEVICES, {"name": "One"})
    trial.dynamo.items[(snapshot["PK"], snapshot["SK"])] = {**snapshot, "facts": "broken"}
    broken = trial.call("POST", DEVICES, {"name": "One"})

    assert (missing.status_code, missing.json()["detail"]) == (402, "entitlement_snapshot_missing")
    assert (broken.status_code, broken.json()) == (503, {"detail": "service unavailable"})


def test_audit_counts_everything_and_denies_nothing(
    audited: Farm, caplog: pytest.LogCaptureFixture
) -> None:
    audited.save(plan="trial@1")
    audited.stop()
    with caplog.at_level(logging.INFO, logger=DECISIONS):
        pond = audited.made(PONDS, {"name": "West"})
        for number in range(3):
            audited.made(SITES, {"name": f"Site {number}"})
            audited.made(ACCOUNTS, {**ACCOUNT, "display_name": f"Cloud {number}"})
            audited.made(LEGACY_DEVICES, {"pond_id": pond["pond_id"], "name": "Probe"})
        for _ in range(4):
            audited.made(RULES, rule_body(audited))
    summary = audited.http.get(
        f"/v2/tenants/{audited.tenant_id}/observations/summary",
        params={"asset_id": pond["asset_id"], "period": "30d"},
        headers=HEADERS,
    )

    assert summary.status_code == 200
    assert audited.usage() == {
        "sites": (4, True),
        "devices": (3, True),
        "components": (3, True),
        "connector_accounts": (3, True),
        "active_alert_rules": (4, True),
    }
    denials = [record.getMessage() for record in caplog.records if "verdict=deny" in record.message]
    assert denials and all("applied=False" in message for message in denials)
    assert not any("sub_1" in message or "West" in message for message in denials)


def test_audit_logs_the_history_it_would_close(
    audited: Farm, caplog: pytest.LogCaptureFixture
) -> None:
    audited.save(plan="trial@1")
    pond = audited.made(PONDS, {"name": "West"})
    close_history(audited)
    with caplog.at_level(logging.INFO, logger=DECISIONS):
        latest = latest_observations(audited, pond["asset_id"])

    assert latest.status_code == 200
    logged = "action=read_history verdict=deny applied=False reason=history_window_closed"
    assert [r.levelno for r in caplog.records if logged in r.getMessage()] == [logging.WARNING]


def test_a_full_second_dimension_of_a_create_is_logged(
    audited: Farm, caplog: pytest.LogCaptureFixture
) -> None:
    audited.save(plan="trial@1")
    pond = audited.made(PONDS, {"name": "West"})
    device = audited.made(DEVICES, {"name": "One"})
    for _ in range(4):
        audited.made(components_of(device["device_id"]), PROBE)

    with caplog.at_level(logging.INFO, logger=DECISIONS):
        audited.made(LEGACY_DEVICES, {"pond_id": pond["pond_id"], "name": "Probe"})

    assert any(
        "verdict=deny" in message and "dimension=components" in message
        for message in (record.getMessage() for record in caplog.records)
    )


@settings(
    max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(
    plan=st.sampled_from(["trial@1", "farm@1"]),
    operations=st.lists(
        st.tuples(st.sampled_from(OPERATIONS), st.integers(0, 5)), min_size=5, max_size=25
    ),
)
def test_every_counter_follows_its_rows(
    trial: Farm, plan: str, operations: list[tuple[str, int]]
) -> None:
    created = trial.http.post("/v1/tenants", json={"name": "Next"}, headers=HEADERS)
    farm = Farm(trial.http, trial.dynamo, trial.store, created.json()["tenant_id"])
    farm.save(plan=plan)
    first = len(farm.dynamo.transactions)
    limits = catalog_plan_version(plan)
    assert limits is not None

    statuses = {operate(farm, *operation) for operation in operations}

    assert statuses <= {200, 201, 402, 404, 409}
    usage = farm.usage()
    for dimension in COUNTED_DIMENSIONS:
        limit = tenant_limit(limits.entitlements, dimension)
        assert limit is not None and usage[dimension.value][0] <= limit
    before = dict(farm.dynamo.items)
    for transaction in farm.dynamo.transactions[first:]:
        if any(is_usage(action) for action in transaction):
            with pytest.raises(ClientError):
                farm.dynamo.transact_write_items(TransactItems=transaction)
    assert farm.dynamo.items == before


@pytest.mark.parametrize("value", [None, "", "  ", "audit"])
def test_enforcement_is_off_unless_it_is_asked_for(
    value: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    if value is None:
        monkeypatch.delenv("BILLING_ENFORCEMENT", raising=False)
    else:
        monkeypatch.setenv("BILLING_ENFORCEMENT", value)
    assert Settings(_env_file=None).billing_enforcement is EnforcementMode.AUDIT
    monkeypatch.setenv("BILLING_ENFORCEMENT", "enforce")
    assert Settings(_env_file=None).billing_enforcement is EnforcementMode.ENFORCE
    monkeypatch.setenv("BILLING_ENFORCEMENT", "on")
    with pytest.raises(ValueError, match="billing_enforcement"):
        Settings(_env_file=None)


def test_a_402_is_declared_where_a_denial_is_possible() -> None:
    paths = create_app(Settings(app_env="test")).openapi()["paths"]
    declared = {
        (method.upper(), path.replace("{tenant_id}", "{t}"))
        for path, operations in paths.items()
        for method, operation in operations.items()
        if "402" in operation["responses"]
    }

    assert declared == {
        ("POST", SITES),
        ("POST", DEVICES),
        ("POST", components_of("{device_id}")),
        ("POST", ACCOUNTS),
        ("GET", "/v2/tenants/{t}/observations"),
        ("GET", "/v2/tenants/{t}/observations/latest"),
        ("GET", "/v2/tenants/{t}/observations/summary"),
        ("POST", PONDS),
        ("PATCH", f"{PONDS}/{{pond_id}}"),
        ("POST", LEGACY_DEVICES),
        ("PATCH", f"{LEGACY_DEVICES}/{{device_id}}"),
        ("POST", RULES),
        ("PATCH", f"{RULES}/{{rule_id}}"),
        ("POST", f"{RULES}/{{rule_id}}/replace"),
        ("POST", "/v1/tenants/{t}/billing/checkout-sessions"),
        ("POST", "/v1/tenants/{t}/billing/portal-sessions"),
        ("POST", "/v1/tenants/{t}/billing/plan-change-preview"),
        ("POST", "/v1/tenants/{t}/billing/plan-changes"),
    }
