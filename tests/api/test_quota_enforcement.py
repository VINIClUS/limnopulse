import asyncio
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import fakeredis.aioredis
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingBasis,
    BillingFacts,
    EnforcementMode,
    StopKind,
    assign_plan,
    project_snapshot,
)
from limnopulse_core.domain.entitlement_decisions import tenant_limit
from limnopulse_core.domain.plans import catalog_plan_version
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.counted_writes import is_usage
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

HEADERS = {"X-Dev-User-Sub": "sub_1"}
FULL = {"detail": "quota_exceeded"}


class _QueryApi:
    def query(self, query: str, org: str | None = None) -> list[Any]:
        return []


class _Influx:
    def __init__(self, **_: Any) -> None:
        pass

    def query_api(self) -> _QueryApi:
        return _QueryApi()

    def write_api(self, **_: Any) -> object:
        return object()

    def close(self) -> None:
        return None


@dataclass
class Farm:
    http: TestClient
    dynamo: IngestionDynamoClient
    store: DynamoBillingStore
    tenant_id: str
    sent: int = 0

    def call(self, method: str, path: str, body: Any = None, key: str | None = None) -> Any:
        self.sent += 1
        headers = {**HEADERS, "Idempotency-Key": key or f"request-{self.sent:04d}"}
        return self.http.request(
            method, path.replace("{t}", self.tenant_id), json=body, headers=headers
        )

    def made(self, path: str, body: Any, key: str | None = None) -> Any:
        response = self.call("POST", path, body, key)
        assert response.status_code == 201, response.text
        return response.json()

    def usage(self) -> dict[str, tuple[int, bool]]:
        async def read() -> dict[str, tuple[int, bool]]:
            found = {}
            for dimension in COUNTED_DIMENSIONS:
                measured = await self.store.measure_usage(self.tenant_id, dimension)
                assert measured.counter is not None
                assert measured.counter.used == measured.counted
                found[dimension.value] = (measured.counted, measured.counter.initialized)
            return found

        return asyncio.run(read())

    def save(self, plan: str | None = None, facts: BillingFacts | None = None) -> None:
        async def change() -> None:
            account = await self.store.get_billing_account(self.tenant_id)
            before = await self.store.get_entitlement_snapshot(self.tenant_id, consistent=True)
            assert account is not None
            now = datetime.now(UTC)
            moved = account if plan is None else assign_plan(account, plan, now)
            if facts is not None:
                moved = moved.model_copy(update={"facts": facts})
            await self.store.save_billing_account(
                moved, project_snapshot(moved, before, now), expected_version=account.version
            )

        asyncio.run(change())

    def stop(self) -> None:
        now = datetime.now(UTC)
        self.save(
            facts=BillingFacts(
                basis=BillingBasis.TRIAL,
                trial_started_at=now - timedelta(days=1),
                stopped_at=now,
                stop_kind=StopKind.SUSPENDED,
            )
        )


def _farm(monkeypatch: pytest.MonkeyPatch, config: Settings) -> Iterator[Farm]:
    dynamo = IngestionDynamoClient()
    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *_, **__: dynamo)
    monkeypatch.setattr(
        "limnopulse_api.main.redis.from_url", lambda url: fakeredis.aioredis.FakeRedis()
    )
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", _Influx)
    store = DynamoBillingStore(
        dynamo,
        domain_table=config.dynamodb_domain_table,
        audit_table=config.dynamodb_audit_table,
    )
    with TestClient(create_app(config)) as http:
        created = http.post("/v1/tenants", json={"name": "Farm"}, headers=HEADERS)
        assert created.status_code == 201, created.text
        yield Farm(http, dynamo, store, created.json()["tenant_id"])


@pytest.fixture
def trial(monkeypatch: pytest.MonkeyPatch) -> Iterator[Farm]:
    yield from _farm(
        monkeypatch, Settings(app_env="test", billing_enforcement=EnforcementMode.ENFORCE)
    )


@pytest.fixture
def audited(monkeypatch: pytest.MonkeyPatch) -> Iterator[Farm]:
    yield from _farm(monkeypatch, Settings(app_env="test"))


SITES = "/v2/tenants/{t}/sites"
DEVICES = "/v2/tenants/{t}/devices"
ACCOUNTS = "/v2/tenants/{t}/integration-accounts"
PONDS = "/v1/tenants/{t}/ponds"
LEGACY_DEVICES = "/v1/tenants/{t}/devices"
RULES = "/v1/tenants/{t}/alert-rules"
PROBE = {
    "kind": "probe",
    "name": "Probe",
    "probe_profile": {"measurement_metric_keys": ["water.temperature"]},
}
ACCOUNT = {"provider_key": "aws_iot", "display_name": "Cloud"}


def _components(device_id: str) -> str:
    return f"{DEVICES}/{device_id}/components"


def _rule(farm: Farm, *, enabled: bool = True) -> dict[str, Any]:
    ponds = farm.call("GET", PONDS).json()["items"]
    asset_id = ponds[0]["asset_id"] if ponds else farm.made(PONDS, {"name": "P"})["asset_id"]
    return {
        "asset_id": asset_id,
        "metric_key": "water.temperature",
        "name": "Hot",
        "operator": ">",
        "threshold": 30,
        "aggregation": "mean",
        "window": "15m",
        "duration": "15m",
        "severity": "warning",
        "cooldown_seconds": 600,
        "enabled": enabled,
    }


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
        trial.made(_components(device["device_id"]), PROBE)
    denied = trial.call("POST", _components(device["device_id"]), PROBE)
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


def test_a_v1_device_is_denied_with_its_default_component(trial: Farm) -> None:
    pond = trial.made(PONDS, {"name": "West"})
    device = trial.made(DEVICES, {"name": "One"})
    for _ in range(4):
        trial.made(_components(device["device_id"]), PROBE)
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
    body = _rule(trial)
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


def test_the_history_of_a_trial_ends_after_seven_days(trial: Farm) -> None:
    asset = _rule(trial)["asset_id"]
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
    with caplog.at_level(logging.INFO, logger="limnopulse_core.adapters.entitlement_lookup"):
        pond = audited.made(PONDS, {"name": "West"})
        for number in range(3):
            audited.made(SITES, {"name": f"Site {number}"})
            audited.made(ACCOUNTS, {**ACCOUNT, "display_name": f"Cloud {number}"})
            audited.made(LEGACY_DEVICES, {"pond_id": pond["pond_id"], "name": "Probe"})
        for _ in range(4):
            audited.made(RULES, _rule(audited))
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


OPERATIONS = (
    "site",
    "archive site",
    "rename site",
    "device",
    "retire device",
    "component",
    "retire component",
    "pond",
    "legacy device",
    "account",
    "revoke account",
    "rule",
    "sleeping rule",
    "toggle rule",
    "replace rule",
)


def _listed(farm: Farm, path: str) -> list[dict[str, Any]]:
    response = farm.call("GET", path)
    assert response.status_code == 200, response.text
    found: list[dict[str, Any]] = response.json()["items"]
    return found


def _operate(farm: Farm, operation: str, pick: int) -> int:
    def one(path: str) -> dict[str, Any] | None:
        rows = _listed(farm, path)
        return rows[pick % len(rows)] if rows else None

    def patch(path: str, key: str, change: dict[str, Any]) -> int:
        row = one(path)
        if row is None:
            return 404
        body = {"expected_version": row["version"], **change}
        return farm.call("PATCH", f"{path}/{row[key]}", body).status_code

    device = one(DEVICES)
    if operation == "site":
        return farm.call("POST", SITES, {"name": "S"}).status_code
    if operation == "archive site":
        return patch(SITES, "site_id", {"status": "archived"})
    if operation == "rename site":
        return patch(SITES, "site_id", {"name": f"S{pick}"})
    if operation == "device":
        return farm.call("POST", DEVICES, {"name": "D"}).status_code
    if operation == "retire device":
        return patch(DEVICES, "device_id", {"status": "decommissioned"})
    if operation == "component" and device is not None:
        return farm.call("POST", _components(device["device_id"]), PROBE).status_code
    if operation == "retire component" and device is not None:
        row = one(_components(device["device_id"]))
        if row is None:
            return 404
        body = {"expected_version": row["version"], "status": "decommissioned"}
        return farm.call(
            "PATCH", f"/v2/tenants/{{t}}/components/{row['component_id']}", body
        ).status_code
    if operation == "pond":
        return farm.call("POST", PONDS, {"name": "P"}).status_code
    pond = one(PONDS)
    if operation == "legacy device" and pond is not None:
        body = {"pond_id": pond["pond_id"], "name": "L"}
        return farm.call("POST", LEGACY_DEVICES, body).status_code
    if operation == "account":
        return farm.call("POST", ACCOUNTS, ACCOUNT).status_code
    if operation == "revoke account":
        row = one(ACCOUNTS)
        if row is None:
            return 404
        path = f"{ACCOUNTS}/{row['integration_account_id']}/status"
        body = {"expected_version": row["version"], "status": "revoked"}
        return farm.call("POST", path, body).status_code
    if "rule" not in operation or pond is None:
        return 404
    if operation in {"rule", "sleeping rule"}:
        return farm.call("POST", RULES, _rule(farm, enabled=operation == "rule")).status_code
    row = one(RULES)
    if row is None:
        return 404
    if operation == "toggle rule":
        return patch(RULES, "rule_id", {"enabled": not row["enabled"]})
    body = {**_rule(farm, enabled=bool(pick % 2)), "expected_version": row["version"]}
    return farm.call("POST", f"{RULES}/{row['rule_id']}/replace", body).status_code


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

    statuses = {_operate(farm, *operation) for operation in operations}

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
        ("POST", _components("{device_id}")),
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
    }
