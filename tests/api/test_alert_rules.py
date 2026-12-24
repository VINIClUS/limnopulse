from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from limnopulse_api.core.config import Settings
from limnopulse_api.domain.alerts import (
    AlertAggregation,
    AlertOperator,
    AlertRule,
    AlertRuleReplacement,
    AlertSeverity,
)
from limnopulse_api.main import create_app
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.assets import Asset, AssetType, AssetWithPondProfile, PondProfile
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.deployments import Deployment
from limnopulse_core.domain.devices_v2 import ComponentKind, DeviceComponent, ProbeProfile
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.roles import TenantRole

NOW = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
SITE_ID = "site_1"
WEST_ASSET = "ast_west"
EAST_ASSET = "ast_east"
WEST_PROBE = "cmp_west_probe"
EAST_PROBE = "cmp_east_probe"
UNDEPLOYED_PROBE = "cmp_undeployed"


class FakeMembershipService:
    def __init__(self, role: TenantRole) -> None:
        self.membership = Membership(
            tenant_id="tnt_1",
            cognito_sub="sub_1",
            role=role,
            created_at=NOW,
            updated_at=NOW,
            version=1,
        )

    async def get_active_membership(
        self,
        cognito_sub: str,
        tenant_id: str,
    ) -> Membership | None:
        if cognito_sub != "sub_1" or tenant_id != "tnt_1":
            return None
        return self.membership


class FakeAlertTargets:
    def __init__(self) -> None:
        stamps: dict[str, Any] = {"created_at": NOW, "updated_at": NOW, "version": 1}
        self.assets = {
            asset_id: AssetWithPondProfile(
                asset=Asset(
                    tenant_id="tnt_1",
                    asset_id=asset_id,
                    site_id=SITE_ID,
                    asset_type=AssetType.POND,
                    name=asset_id,
                    **stamps,
                ),
                pond_profile=PondProfile(tenant_id="tnt_1", asset_id=asset_id, **stamps),
            )
            for asset_id in (WEST_ASSET, EAST_ASSET)
        }
        self.components = {
            component_id: DeviceComponent(
                tenant_id="tnt_1",
                component_id=component_id,
                device_id="dev_" + "0" * 32,
                kind=ComponentKind.PROBE,
                name=component_id,
                probe_profile=ProbeProfile(probe_profile_id=f"prb_{component_id}"),
                **stamps,
            )
            for component_id in (WEST_PROBE, EAST_PROBE, UNDEPLOYED_PROBE)
        }
        self.deployments = {
            component_id: Deployment(
                tenant_id="tnt_1",
                deployment_id=f"dep_{component_id}",
                component_id=component_id,
                site_id=SITE_ID,
                asset_id=asset_id,
                started_at=NOW,
                **stamps,
            )
            for component_id, asset_id in ((WEST_PROBE, WEST_ASSET), (EAST_PROBE, EAST_ASSET))
        }

    async def get_asset(self, tenant_id: str, asset_id: str) -> AssetWithPondProfile | None:
        return self.assets.get(asset_id) if tenant_id == "tnt_1" else None

    async def get_component(self, tenant_id: str, component_id: str) -> DeviceComponent | None:
        return self.components.get(component_id) if tenant_id == "tnt_1" else None

    async def get_current_deployment(
        self, tenant_id: str, component_id: str
    ) -> Deployment | None:
        return self.deployments.get(component_id) if tenant_id == "tnt_1" else None


class FakeAlertRuleRepository:
    def __init__(self) -> None:
        self.rules: dict[str, AlertRule] = {"rule_1": make_rule()}
        self.audits: list[AuditContext] = []
        self.idempotency: dict[str, tuple[str, AlertRuleReplacement]] = {}

    async def list_rules(self, tenant_id: str) -> list[AlertRule]:
        return [rule for rule in self.rules.values() if rule.tenant_id == tenant_id]

    async def create_rule(self, rule: AlertRule, audit: AuditContext) -> AlertRule:
        self.rules[rule.rule_id] = rule
        self.audits.append(audit)
        return rule

    async def update_rule(
        self,
        tenant_id: str,
        rule_id: str,
        expected_version: int,
        updates: dict[str, Any],
        audit: AuditContext,
    ) -> AlertRule:
        existing = self.rules.get(rule_id)
        if existing is None or existing.tenant_id != tenant_id:
            raise NotFoundError("not found")
        if existing.version != expected_version:
            raise ConflictError("version conflict")
        updated = AlertRule.model_validate(
            {
                **existing.model_dump(mode="python"),
                **updates,
                "updated_at": NOW,
                "version": expected_version + 1,
            }
        )
        self.rules[rule_id] = updated
        self.audits.append(audit)
        return updated

    async def get_replacement_replay(
        self,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
    ) -> AlertRuleReplacement | None:
        replay = self.idempotency.get(idempotency_key)
        if replay is None:
            return None
        stored_hash, stored_result = replay
        if stored_hash != request_hash:
            raise ConflictError("idempotency conflict")
        return stored_result

    async def replace_rule(
        self,
        tenant_id: str,
        rule_id: str,
        expected_version: int,
        replacement: AlertRule,
        idempotency_key: str,
        request_hash: str,
        audit: AuditContext,
    ) -> AlertRuleReplacement:
        replay = self.idempotency.get(idempotency_key)
        if replay is not None:
            stored_hash, stored_result = replay
            if stored_hash != request_hash:
                raise ConflictError("idempotency conflict")
            return stored_result
        existing = self.rules.get(rule_id)
        if existing is None or existing.tenant_id != tenant_id:
            raise NotFoundError("not found")
        if existing.version != expected_version:
            raise ConflictError("version conflict")
        replaced = AlertRule.model_validate(
            {
                **existing.model_dump(mode="python"),
                "enabled": False,
                "status": "replaced",
                "replaced_by_rule_id": replacement.rule_id,
                "updated_at": NOW,
                "version": expected_version + 1,
            }
        )
        result = AlertRuleReplacement(replaced=replaced, replacement=replacement)
        self.rules[rule_id] = replaced
        self.rules[replacement.rule_id] = replacement
        self.idempotency[idempotency_key] = (request_hash, result)
        self.audits.append(audit)
        return result


def make_rule() -> AlertRule:
    return AlertRule(
        tenant_id="tnt_1",
        rule_id="rule_1",
        asset_id=WEST_ASSET,
        component_id=WEST_PROBE,
        metric_key="water.dissolved_oxygen",
        name="Low oxygen",
        operator=AlertOperator.LESS_THAN,
        threshold=5.0,
        aggregation=AlertAggregation.MIN,
        window="15m",
        duration="3m",
        severity=AlertSeverity.CRITICAL,
        cooldown_seconds=1_800,
        enabled=True,
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


def create_payload(**updates: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "asset_id": WEST_ASSET,
        "component_id": WEST_PROBE,
        "metric_key": "water.dissolved_oxygen",
        "name": "Low oxygen",
        "operator": "<",
        "threshold": 5.0,
        "aggregation": "min",
        "window": "15m",
        "duration": "3m",
        "severity": "critical",
        "cooldown_seconds": 1_800,
        "enabled": True,
    }
    payload.update(updates)
    return payload


def app_for_role(
    role: TenantRole,
) -> tuple[Any, FakeAlertRuleRepository, FakeAlertTargets]:
    app = create_app(Settings(app_env="test", auth_mode="dev"))
    repository = FakeAlertRuleRepository()
    targets = FakeAlertTargets()
    app.state.site_asset_repository = targets
    app.state.device_component_repository = targets
    app.state.deployment_repository = targets
    app.state.alert_rule_repository = repository
    app.state.membership_service = FakeMembershipService(role)
    return app, repository, targets


def dev_headers(**updates: str) -> dict[str, str]:
    headers = {"X-Dev-User-Sub": "sub_1", "User-Agent": "limnopulse-tests"}
    headers.update(updates)
    return headers


@pytest.mark.parametrize("role", list(TenantRole))
def test_all_tenant_roles_can_list_alert_rules(role: TenantRole) -> None:
    app, _, _ = app_for_role(role)

    response = TestClient(app).get(
        "/v1/tenants/tnt_1/alert-rules",
        headers=dev_headers(),
    )

    assert response.status_code == 200
    assert response.json()["items"][0]["rule_id"] == "rule_1"
    assert "channels" not in response.json()["items"][0]


@pytest.mark.parametrize("role", [TenantRole.MEMBER, TenantRole.VIEWER])
def test_read_only_roles_cannot_mutate_alert_rules(role: TenantRole) -> None:
    app, _, _ = app_for_role(role)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules"

    assert client.post(path, json=create_payload(), headers=dev_headers()).status_code == 403
    assert (
        client.patch(
            f"{path}/rule_1",
            json={"expected_version": 1, "threshold": 4.5},
            headers=dev_headers(),
        ).status_code
        == 403
    )
    assert (
        client.post(
            f"{path}/rule_1/replace",
            json={"expected_version": 1, **create_payload(metric_key="water.ph")},
            headers=dev_headers(**{"Idempotency-Key": "replace-123"}),
        ).status_code
        == 403
    )


@pytest.mark.parametrize("role", [TenantRole.OWNER, TenantRole.ADMIN])
def test_write_roles_can_create_alert_rule_with_server_id(role: TenantRole) -> None:
    app, repository, _ = app_for_role(role)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(),
        headers=dev_headers(),
    )

    assert response.status_code == 201
    body = response.json()
    assert body["rule_id"].startswith("rule_")
    assert body["version"] == 1
    assert body["status"] == "active"
    assert "channels" not in body
    assert body["rule_id"] in repository.rules
    assert body["asset_id"] == WEST_ASSET
    assert body["component_id"] == WEST_PROBE
    assert body["metric_key"] == "water.dissolved_oxygen"
    assert {"pond_id", "device_id", "metric"}.isdisjoint(body)


def test_create_asset_wide_rule_without_component() -> None:
    app, repository, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(asset_id=EAST_ASSET, component_id=None, metric_key="water.ph"),
        headers=dev_headers(),
    )

    assert response.status_code == 201
    body = response.json()
    assert (body["asset_id"], body["component_id"], body["metric_key"]) == (
        EAST_ASSET,
        None,
        "water.ph",
    )
    assert repository.rules[body["rule_id"]].component_id is None


def test_create_device_metric_rule_on_a_component_deployed_on_the_asset() -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(
            asset_id=EAST_ASSET, component_id=EAST_PROBE, metric_key="device.rssi"
        ),
        headers=dev_headers(),
    )

    assert response.status_code == 201
    assert response.json()["metric_key"] == "device.rssi"


@pytest.mark.parametrize(
    ("updates", "expected_status"),
    [
        ({"unexpected": "value"}, 422),
        ({"window": "59s"}, 422),
        ({"window": "5m"}, 422),
        ({"window": "899s"}, 422),
        ({"duration": "25h"}, 422),
        ({"cooldown_seconds": 59}, 422),
        ({"channels": ["email"]}, 422),
        ({"metric_key": "unknown"}, 422),
        ({"metric_key": "do_mg_l"}, 422),
        ({"metric_key": "device.rssi", "component_id": None}, 422),
        ({"metric_key": "device.battery_voltage", "component_id": None}, 422),
        ({"asset_id": "bad id"}, 422),
        ({"component_id": "cmp/1"}, 422),
        ({"pond_id": "pond_1"}, 422),
        ({"device_id": "dev_1"}, 422),
        ({"metric": "do_mg_l"}, 422),
        ({"name": "Oxigênio baixo\r\nBcc: victim@example.test"}, 422),
    ],
)
def test_create_rejects_invalid_alert_rule_payloads(
    updates: dict[str, Any],
    expected_status: int,
) -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(**updates),
        headers=dev_headers(),
    )

    assert response.status_code == expected_status


@pytest.mark.parametrize(
    "updates",
    [
        {"asset_id": "ast_missing"},
        {"component_id": "cmp_missing"},
        {"component_id": EAST_PROBE},
        {"component_id": UNDEPLOYED_PROBE},
        {"asset_id": "ast_missing", "component_id": None},
    ],
)
def test_create_hides_missing_or_mismatched_targets(updates: dict[str, Any]) -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(**updates),
        headers=dev_headers(),
    )

    assert response.status_code == 404


@pytest.mark.parametrize("window", ["15m", "900s", "1h", "24h"])
def test_create_accepts_windows_that_hold_enough_readings(window: str) -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(window=window),
        headers=dev_headers(),
    )

    assert response.status_code == 201


def test_short_window_is_rejected_by_every_write_with_a_clear_message() -> None:
    app, repository, _ = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules"

    responses = [
        client.post(path, json=create_payload(window="14m"), headers=dev_headers()),
        client.patch(
            f"{path}/rule_1",
            json={"expected_version": 1, "window": "14m"},
            headers=dev_headers(),
        ),
        client.post(
            f"{path}/rule_1/replace",
            json={"expected_version": 1, **create_payload(window="14m")},
            headers=dev_headers(**{"Idempotency-Key": "replace-123"}),
        ),
    ]

    assert [response.status_code for response in responses] == [422, 422, 422]
    assert all("window must be at least 15 minutes" in response.text for response in responses)
    assert repository.rules["rule_1"].version == 1


def test_patch_updates_mutable_fields_and_increments_version() -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).patch(
        "/v1/tenants/tnt_1/alert-rules/rule_1",
        json={"expected_version": 1, "threshold": 4.5, "enabled": False},
        headers=dev_headers(),
    )

    assert response.status_code == 200
    assert response.json()["threshold"] == 4.5
    assert response.json()["enabled"] is False
    assert response.json()["version"] == 2
    assert "channels" not in response.json()


@pytest.mark.parametrize(
    "payload",
    [
        {"expected_version": 1},
        {"expected_version": 1, "metric_key": "water.ph"},
        {"expected_version": 1, "asset_id": WEST_ASSET},
        {"expected_version": 1, "component_id": WEST_PROBE},
        {"expected_version": 1, "threshold": None},
        {"expected_version": 1, "threshold": 4.5, "channels": ["email"]},
    ],
)
def test_patch_rejects_empty_immutable_or_null_changes(payload: dict[str, Any]) -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)

    response = TestClient(app).patch(
        "/v1/tenants/tnt_1/alert-rules/rule_1",
        json=payload,
        headers=dev_headers(),
    )

    assert response.status_code == 422


def test_patch_and_replace_reject_control_characters_in_rule_name() -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules/rule_1"

    patch_response = client.patch(
        path,
        json={"expected_version": 1, "name": "Linha\tquebrada"},
        headers=dev_headers(),
    )
    replace_response = client.post(
        f"{path}/replace",
        json={"expected_version": 1, **create_payload(name="Linha\nquebrada")},
        headers=dev_headers(**{"Idempotency-Key": "control-name"}),
    )

    assert patch_response.status_code == 422
    assert replace_response.status_code == 422


def test_replace_requires_valid_idempotency_key() -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules/rule_1/replace"
    payload = {"expected_version": 1, **create_payload(metric_key="water.ph")}

    assert client.post(path, json=payload, headers=dev_headers()).status_code == 422
    assert (
        client.post(
            path,
            json=payload,
            headers=dev_headers(**{"Idempotency-Key": "short"}),
        ).status_code
        == 422
    )


def test_replace_returns_old_and_new_rule_and_replays() -> None:
    app, repository, _ = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules/rule_1/replace"
    payload = {"expected_version": 1, **create_payload(metric_key="water.ph", threshold=6.5)}
    headers = dev_headers(**{"Idempotency-Key": "replace-123"})

    first = client.post(path, json=payload, headers=headers)
    replay = client.post(path, json=payload, headers=headers)

    assert first.status_code == 201
    assert replay.status_code == 201
    assert replay.json() == first.json()
    assert first.json()["replaced"]["status"] == "replaced"
    assert first.json()["replaced"]["enabled"] is False
    assert "channels" not in first.json()["replaced"]
    assert "channels" not in first.json()["replacement"]
    assert first.json()["replacement"]["metric_key"] == "water.ph"
    assert first.json()["replacement"]["replaces_rule_id"] == "rule_1"
    assert len(repository.idempotency) == 1


def test_replace_replay_does_not_depend_on_current_target_state() -> None:
    app, _, targets = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules/rule_1/replace"
    payload = {"expected_version": 1, **create_payload(metric_key="water.ph")}
    headers = dev_headers(**{"Idempotency-Key": "replace-123"})

    first = client.post(path, json=payload, headers=headers)
    targets.deployments.pop(WEST_PROBE)
    replay = client.post(path, json=payload, headers=headers)

    assert first.status_code == 201
    assert replay.status_code == 201
    assert replay.json() == first.json()


def test_replace_rejects_same_idempotency_key_with_other_payload() -> None:
    app, _, _ = app_for_role(TenantRole.ADMIN)
    client = TestClient(app)
    path = "/v1/tenants/tnt_1/alert-rules/rule_1/replace"
    headers = dev_headers(**{"Idempotency-Key": "replace-123"})

    first = client.post(
        path,
        json={"expected_version": 1, **create_payload(metric_key="water.ph")},
        headers=headers,
    )
    conflict = client.post(
        path,
        json={"expected_version": 1, **create_payload(metric_key="water.temperature")},
        headers=headers,
    )

    assert first.status_code == 201
    assert conflict.status_code == 409


def test_mutation_passes_redacted_request_context_to_repository() -> None:
    app, repository, _ = app_for_role(TenantRole.OWNER)

    response = TestClient(app).post(
        "/v1/tenants/tnt_1/alert-rules",
        json=create_payload(),
        headers=dev_headers(),
    )

    assert response.status_code == 201
    assert repository.audits[-1].actor_id == "sub_1"
    assert repository.audits[-1].ip is not None
    assert repository.audits[-1].user_agent == "limnopulse-tests"
