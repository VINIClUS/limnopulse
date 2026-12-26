import json
from datetime import datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from limnopulse_api.api.v2.telemetry_dependencies import get_clock
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.domain.devices_v2 import ComponentKind, ComponentStatus
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.v2_common import format_utc_timestamp
from tests.support.calibration_kit import (
    ACTOR,
    DOMAIN_TABLE,
    OTHER_COMPONENT,
    OTHER_TENANT,
    DynamoCalibrationSubject,
    PagedDynamoClient,
    a_component,
    a_device,
)
from tests.support.health_evidence import COMPONENT, DEVICE, NOW, OXYGEN, PROBE, SALINITY, TENANT

PATH = f"/v2/tenants/{TENANT}/components/{COMPONENT}/calibrations"
USER_AGENT = "calibration-test"
PERFORMED = NOW - timedelta(hours=1)
BODY: dict[str, Any] = {
    "metric_key": OXYGEN,
    "performed_at": PERFORMED.isoformat(),
    "performed_by": "Ana from the lab",
    "method": "two-point",
}
FULL: dict[str, Any] = {
    **BODY,
    "valid_until": (NOW + timedelta(days=30)).isoformat(),
    "reference_standard": "zero oxygen solution",
    "reference_value": 8.2,
    "before_value": 7.1,
    "after_value": 8.2,
    "notes": "membrane replaced",
}


class _Memberships:
    def __init__(self, role: TenantRole | None) -> None:
        self.role = role

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        if self.role is None or cognito_sub != ACTOR:
            return None
        return Membership(
            tenant_id=tenant_id,
            cognito_sub=cognito_sub,
            role=self.role,
            created_at=NOW,
            updated_at=NOW,
            version=1,
        )


class World:
    def __init__(self, role: TenantRole | None = TenantRole.OWNER) -> None:
        self.now = NOW
        self.store = PagedDynamoClient(page_size=50)
        self.subject = DynamoCalibrationSubject(self.store, clock=self.clock)
        self.subject.seed_device(a_device())
        self.subject.seed_component(a_component())
        self.app = create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))
        self.app.state.membership_service = _Memberships(role)
        self.app.state.calibration_repository = self.subject.repository
        self.app.state.device_component_repository = DynamoDeviceComponentRepository(
            DOMAIN_TABLE, self.store, clock=self.clock
        )
        self.app.dependency_overrides[get_clock] = lambda: self.clock
        self.http = TestClient(
            self.app,
            headers={"X-Dev-User-Sub": ACTOR, "User-Agent": USER_AGENT},
            raise_server_exceptions=False,
        )

    def clock(self) -> datetime:
        return self.now

    def post(self, body: dict[str, Any], key: str = "calibration-key-1", path: str = PATH) -> Any:
        return self.http.post(path, json=body, headers={"Idempotency-Key": key})

    def rows(self) -> int:
        return len(self.store.keys_with_sk_prefix("CALIBRATION#"))


@pytest.fixture
def world() -> World:
    return World()


def _locations(response: Any) -> list[list[str]]:
    assert response.status_code == 422, response.text
    return [error["loc"] for error in response.json()["detail"]]


def test_a_calibration_is_recorded_with_the_server_snapshot(world: World) -> None:
    response = world.post(FULL)

    assert response.status_code == 201
    body = response.json()
    assert body.pop("calibration_id").startswith("cal_")
    assert body == {
        **FULL,
        "tenant_id": TENANT,
        "component_id": COMPONENT,
        "device_id": DEVICE,
        "probe_profile_id": PROBE,
        "canonical_unit": "mg/L",
        "performed_at": format_utc_timestamp(PERFORMED),
        "recorded_at": format_utc_timestamp(NOW),
        "valid_until": format_utc_timestamp(NOW + timedelta(days=30)),
        "source": "manual",
        "model_profile_key": "probe-model@1",
        "firmware_version": "1.4.2",
    }
    assert world.http.get(PATH).json() == {"items": [response.json()], "truncated": False}


def test_the_actor_is_in_the_audit_row_and_not_in_the_record(world: World) -> None:
    response = world.post(BODY)

    (row,) = world.subject.audit_items()
    assert row["actor_id"] == ACTOR
    assert row["ip"] == "testclient"
    assert row["user_agent"] == USER_AGENT
    assert row["resource_id"] == response.json()["calibration_id"]
    assert ACTOR not in response.text
    ((_, sort_key),) = world.store.keys_with_sk_prefix("CALIBRATION#")
    assert ACTOR not in json.dumps(world.store.item(f"COMPONENT#{COMPONENT}", sort_key))


@pytest.mark.parametrize("role", list(TenantRole))
def test_only_owner_and_admin_record_and_every_role_reads(role: TenantRole) -> None:
    world = World(role)
    writes = role in {TenantRole.OWNER, TenantRole.ADMIN}

    assert world.post(BODY).status_code == (201 if writes else 403)
    assert world.rows() == int(writes)
    assert world.http.get(PATH).status_code == 200


def test_a_non_member_is_denied_even_without_a_repository() -> None:
    world = World(None)
    del world.app.state.calibration_repository

    assert world.post(BODY).status_code == 403
    assert world.http.get(PATH).status_code == 403


@pytest.mark.parametrize("name", ["calibration_repository", "device_component_repository"])
def test_a_missing_repository_is_503(world: World, name: str) -> None:
    delattr(world.app.state, name)

    assert world.post(BODY).status_code == 503
    assert world.http.get(PATH).status_code == 503


def test_a_store_failure_is_503_and_writes_nothing(world: World) -> None:
    error = ClientError({"Error": {"Code": "InternalServerError", "Message": "x"}}, "Transact")
    world.store.fail_next("transact_write_items", error)

    assert world.post(BODY).status_code == 503
    assert world.rows() == 0
    assert world.subject.audit_items() == []


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source", "manual"),
        ("recorded_at", NOW.isoformat()),
        ("calibration_id", "cal_" + "a" * 32),
        ("device_id", DEVICE),
        ("probe_profile_id", PROBE),
        ("firmware_version", "9"),
        ("canonical_unit", "mg/L"),
    ],
)
def test_server_owned_fields_are_refused(world: World, field: str, value: str) -> None:
    assert _locations(world.post({**BODY, field: value})) == [["body", field]]
    assert world.rows() == 0


@pytest.mark.parametrize(
    "changes",
    [
        {"performed_at": "2026-12-26T10:00:00"},
        {"performed_at": 1_700_000_000},
        {"performed_at": (NOW + timedelta(microseconds=1)).isoformat()},
        {"valid_until": PERFORMED.isoformat()},
        {"valid_until": "2027-12-26T10:00:00"},
        {"metric_key": "device.battery_voltage"},
        {"metric_key": "water.unknown"},
        {"performed_by": "  "},
        {"method": ""},
        {"notes": "x" * 2001},
        {"reference_value": "8.2"},
        {"before_value": True},
    ],
    ids=str,
)
def test_invalid_requests_are_422(world: World, changes: dict[str, Any]) -> None:
    response = world.http.post(
        PATH,
        content=json.dumps({**BODY, **changes}),
        headers={"Idempotency-Key": "calibration-key-1", "Content-Type": "application/json"},
    )

    assert response.status_code == 422, response.text
    assert world.rows() == 0
    assert world.subject.audit_items() == []


def test_a_calibration_performed_at_this_instant_is_accepted(world: World) -> None:
    assert world.post({**BODY, "performed_at": NOW.isoformat()}).status_code == 201


@pytest.mark.parametrize("key", [None, "short"])
def test_an_idempotency_key_is_required(world: World, key: str | None) -> None:
    headers = {} if key is None else {"Idempotency-Key": key}

    assert world.http.post(PATH, json=BODY, headers=headers).status_code == 422
    assert world.rows() == 0


@pytest.mark.parametrize("definition", metric_catalog(), ids=lambda item: item.metric_key)
def test_an_undeclared_probe_accepts_every_water_metric_in_its_canonical_unit(
    world: World, definition: Any
) -> None:
    response = world.post({**BODY, "metric_key": definition.metric_key})

    if definition.metric_key.startswith("water."):
        assert response.status_code == 201
        assert response.json()["canonical_unit"] == definition.canonical_unit
    else:
        assert response.status_code == 422


def test_a_declared_probe_accepts_only_its_metrics(world: World) -> None:
    world.subject.seed_component(a_component(metric_keys=(OXYGEN,)))

    assert world.post(BODY, "declared-key-1").status_code == 201
    refused = world.post({**BODY, "metric_key": SALINITY}, "declared-key-2")
    assert _locations(refused) == [["body", "metric_key"]]
    assert world.rows() == 1


@pytest.mark.parametrize(
    ("kind", "status", "expected"),
    [
        (ComponentKind.PROBE, ComponentStatus.ACTIVE, 201),
        (ComponentKind.HYBRID, ComponentStatus.ACTIVE, 201),
        (ComponentKind.ACTUATOR, ComponentStatus.ACTIVE, 409),
        (ComponentKind.PROBE, ComponentStatus.REPLACED, 409),
        (ComponentKind.PROBE, ComponentStatus.DECOMMISSIONED, 409),
    ],
)
def test_only_a_live_probe_is_calibrated(
    world: World, kind: ComponentKind, status: ComponentStatus, expected: int
) -> None:
    world.subject.seed_component(a_component(kind=kind, status=status))

    assert world.post(BODY).status_code == expected
    assert world.rows() == int(expected == 201)
    assert world.http.get(PATH).status_code == 200


def test_a_component_of_another_tenant_is_404(world: World) -> None:
    world.subject.seed_component(a_component(OTHER_COMPONENT, tenant_id=OTHER_TENANT))
    foreign = PATH.replace(COMPONENT, OTHER_COMPONENT)
    absent = PATH.replace(COMPONENT, "cmp_" + "0" * 32)

    for path in (foreign, absent):
        assert world.post(BODY, path=path).status_code == 404
        assert world.http.get(path).status_code == 404
    assert world.rows() == 0
    assert world.post(BODY, path=PATH.replace(COMPONENT, "cmp_1")).status_code == 422


def test_a_replay_returns_the_first_response_even_after_a_replacement(world: World) -> None:
    first = world.post(FULL)
    world.now = NOW + timedelta(hours=2)
    world.subject.seed_component(a_component(status=ComponentStatus.REPLACED, version=2))
    shifted = "2026-12-26T08:00:00-03:00"
    assert datetime.fromisoformat(shifted) == PERFORMED

    replay = world.post({**FULL, "performed_at": shifted})

    assert (replay.status_code, replay.json()) == (201, first.json())
    assert replay.json()["recorded_at"] == format_utc_timestamp(NOW)
    assert world.rows() == 1
    assert len(world.subject.audit_items()) == 1


def test_a_key_reused_with_another_request_is_409(world: World) -> None:
    assert world.post(BODY).status_code == 201
    assert world.post({**BODY, "method": "one-point"}).status_code == 409
    assert world.rows() == 1


def test_a_key_reused_on_another_component_is_409(world: World) -> None:
    world.subject.seed_component(a_component(OTHER_COMPONENT))
    assert world.post(BODY).status_code == 201

    assert world.post(BODY, path=PATH.replace(COMPONENT, OTHER_COMPONENT)).status_code == 409
    assert world.rows() == 1
    assert len(world.subject.audit_items()) == 1


def test_a_correction_is_a_new_record_listed_first(world: World) -> None:
    first = world.post(BODY, "correction-key-1").json()
    world.now = NOW + timedelta(minutes=1)
    correction = world.post({**BODY, "after_value": 8.0}, "correction-key-2").json()

    assert world.http.get(PATH).json()["items"] == [correction, first]


def test_the_history_is_bounded_and_newest_first(world: World) -> None:
    for hours in (3, 1, 2):
        performed = (NOW - timedelta(hours=hours)).isoformat()
        assert world.post({**BODY, "performed_at": performed}, f"history-key-{hours}")

    page = world.http.get(PATH, params={"limit": 2}).json()

    assert page["truncated"] is True
    assert [item["performed_at"] for item in page["items"]] == [
        format_utc_timestamp(NOW - timedelta(hours=hours)) for hours in (1, 2)
    ]
    assert world.http.get(PATH, params={"limit": 3}).json()["truncated"] is False
    for limit in (0, 201, "x"):
        assert world.http.get(PATH, params={"limit": limit}).status_code == 422


@pytest.mark.parametrize("value", [1.7976931348623157e308, 5e-324, -0.1, 8])
def test_every_finite_value_is_kept(world: World, value: float) -> None:
    assert world.post({**BODY, "reference_value": value}).status_code == 201
    assert world.http.get(PATH).json()["items"][0]["reference_value"] == value
