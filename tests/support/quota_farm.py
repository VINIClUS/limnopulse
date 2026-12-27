import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import fakeredis.aioredis
import pytest
from fastapi.testclient import TestClient

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingBasis,
    BillingFacts,
    StopKind,
    assign_plan,
    project_snapshot,
)
from tests.support.billing_dynamo_subject import DynamoBillingStore

HEADERS = {"X-Dev-User-Sub": "sub_1"}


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
    dynamo: Any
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


def open_farm(monkeypatch: pytest.MonkeyPatch, config: Settings, dynamo: Any) -> Iterator[Farm]:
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


def components_of(device_id: str) -> str:
    return f"{DEVICES}/{device_id}/components"


def rule_body(farm: Farm, *, enabled: bool = True) -> dict[str, Any]:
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


def listed(farm: Farm, path: str) -> list[dict[str, Any]]:
    response = farm.call("GET", path)
    assert response.status_code == 200, response.text
    found: list[dict[str, Any]] = response.json()["items"]
    return found


def operate(farm: Farm, operation: str, pick: int) -> int:
    def one(path: str) -> dict[str, Any] | None:
        rows = listed(farm, path)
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
        return farm.call("POST", components_of(device["device_id"]), PROBE).status_code
    if operation == "retire component" and device is not None:
        row = one(components_of(device["device_id"]))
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
        return farm.call("POST", RULES, rule_body(farm, enabled=operation == "rule")).status_code
    row = one(RULES)
    if row is None:
        return 404
    if operation == "toggle rule":
        return patch(RULES, "rule_id", {"enabled": not row["enabled"]})
    body = {**rule_body(farm, enabled=bool(pick % 2)), "expected_version": row["version"]}
    return farm.call("POST", f"{RULES}/{row['rule_id']}/replace", body).status_code
