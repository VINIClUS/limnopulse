from datetime import datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from limnopulse_api.api.v2.telemetry_dependencies import get_clock
from limnopulse_api.services.health import DEVICE_CLOCK_AHEAD, window_row_limit
from limnopulse_core.core.errors import TelemetryQueryError
from limnopulse_core.domain.devices_v2 import (
    CapabilityOperation,
    ComponentStatus,
    DeviceStatus,
)
from limnopulse_core.domain.health import CURRENT_HEALTH_POLICY
from limnopulse_core.domain.ingestion import IngressFenceReason
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.telemetry_v2 import QualityState, QuarantineReason, StoredObservation
from limnopulse_core.repositories.telemetry_v2 import ObservationSelector
from tests.support.health_evidence import (
    ACCOUNT,
    CADENCE,
    COMPONENT,
    DEVICE,
    NOW,
    OXYGEN,
    SALINITY,
    TENANT,
    calibration,
    capability,
    reading,
    series,
    verdict_series,
    with_observed_at,
)
from tests.support.health_evidence_kits import OTHER_COMPONENT, OTHER_TENANT
from tests.support.health_world import HEADERS, HealthWorld

COMPONENT_HEALTH = f"/components/{COMPONENT}/health"
DEVICE_HEALTH = f"/devices/{DEVICE}/health"
ACCOUNT_HEALTH = f"/integration-accounts/{ACCOUNT}/health"
HEALTH_PATHS = (COMPONENT_HEALTH, DEVICE_HEALTH, ACCOUNT_HEALTH)
READINGS = 24


@pytest.fixture
def world() -> HealthWorld:
    world = HealthWorld()
    world.add_device()
    world.mark_device()
    world.add_component(expected=(OXYGEN,))
    world.add_account()
    world.observe(series([6.0] * READINGS))
    world.add_calibration(calibration())
    return world


def ok(world: HealthWorld, path: str) -> dict[str, Any]:
    response = world.get(path)
    assert response.status_code == 200, response.text
    body: dict[str, Any] = response.json()
    return body


def codes(body: dict[str, Any]) -> set[str]:
    return {reason["code"] for reason in body["reasons"]}


def test_a_component_with_good_evidence_is_healthy(world: HealthWorld) -> None:
    world.add_capability(capability())

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["degradation_score"], body["reasons"]) == ("healthy", 0, [])
    assert (body["component_id"], body["device_id"]) == (COMPONENT, DEVICE)
    assert body["policy_version"] == CURRENT_HEALTH_POLICY.version
    assert body["evaluated_at"] == "2026-12-26T12:00:00.000000Z"
    assert body["completeness"] == "complete"
    assert {"dimension": "telemetry_freshness", "status": "ok"} in body["dimensions"]
    assert [(item["metric_key"], item["status"]) for item in body["calibrations"]] == [
        (OXYGEN, "current")
    ]
    assert body["capabilities"] == [
        {
            "capability_id": "cap_" + "9" * 32,
            "capability_key": "measurement.oxygen",
            "operation": "read",
            "availability": "available",
        }
    ]


def test_a_device_reports_one_summary_per_component(world: HealthWorld) -> None:
    world.add_component(OTHER_COMPONENT, marked_at=None)

    body = ok(world, DEVICE_HEALTH)

    assert body["device_id"] == DEVICE
    assert body["policy_version"] == CURRENT_HEALTH_POLICY.version
    states = {item["component_id"]: item["state"] for item in body["components"]}
    assert states == {COMPONENT: "healthy", OTHER_COMPONENT: "unknown"}
    assert body["state"] == "unknown"
    assert [(item["code"], item["component_id"]) for item in body["reasons"]] == [
        ("component_unknown", OTHER_COMPONENT)
    ]


def test_an_account_reports_its_connector_health(world: HealthWorld) -> None:
    body = ok(world, ACCOUNT_HEALTH)

    assert body["integration_account_id"] == ACCOUNT
    assert (body["state"], body["reasons"]) == ("healthy", [])
    assert body["policy_version"] == CURRENT_HEALTH_POLICY.version


@pytest.mark.parametrize("path", HEALTH_PATHS)
def test_one_request_reads_the_clock_once(world: HealthWorld, path: str) -> None:
    ok(world, path)

    assert world.clock_reads == 1


def test_a_recorded_calibration_changes_the_health_answer(world: HealthWorld) -> None:
    world.memberships.role = TenantRole.OWNER
    world.add_component(expected=(SALINITY,))
    world.observe(series([20.0] * READINGS, metric_key=SALINITY))
    before = ok(world, COMPONENT_HEALTH)
    client = TestClient(world.app, headers={**HEADERS, "Idempotency-Key": "health-key-0001"})

    created = client.post(
        f"/v2/tenants/{TENANT}/components/{COMPONENT}/calibrations",
        json={
            "metric_key": SALINITY,
            "performed_at": "2026-12-20T12:00:00Z",
            "performed_by": "Operator",
            "method": "two-point",
        },
    )

    assert created.status_code == 201, created.text
    after = ok(world, COMPONENT_HEALTH)
    statuses = [
        {item["metric_key"]: item["status"] for item in body["calibrations"]}
        for body in (before, after)
    ]
    assert [found[SALINITY] for found in statuses] == ["unknown", "current"]


@pytest.mark.parametrize("path", HEALTH_PATHS)
def test_the_evaluation_time_follows_the_durable_reads(world: HealthWorld, path: str) -> None:
    clock = world._clock
    seen: list[tuple[int, int]] = []

    def record() -> datetime:
        seen.append((len(world.dynamo.reads), len(world.observations.calls)))
        return clock()

    world.app.dependency_overrides[get_clock] = lambda: record

    ok(world, path)

    assert seen == [(len(world.dynamo.reads), 0)]


@pytest.mark.parametrize("role", list(TenantRole))
@pytest.mark.parametrize("path", HEALTH_PATHS)
def test_every_member_role_reads_health(world: HealthWorld, path: str, role: TenantRole) -> None:
    world.memberships.role = role

    ok(world, path)


@pytest.mark.parametrize("path", HEALTH_PATHS)
def test_a_non_member_is_denied_before_any_dependency(world: HealthWorld, path: str) -> None:
    del world.app.state.health_evidence_reader

    assert world.get(path, tenant_id=OTHER_TENANT).status_code == 403
    assert world.dynamo.reads == []


@pytest.mark.parametrize("path", HEALTH_PATHS)
def test_an_entity_of_another_tenant_is_not_found(path: str) -> None:
    world = HealthWorld()
    world.add_device(tenant_id=OTHER_TENANT)
    world.add_component(tenant_id=OTHER_TENANT)
    world.add_account(tenant_id=OTHER_TENANT)

    response = world.get(path)

    assert (response.status_code, response.json()) == (404, {"detail": "not found"})
    assert world.observations.calls == []


@pytest.mark.parametrize(
    "path",
    ["/components/cmp_bad/health", "/devices/bad%20id/health", "/integration-accounts/x/health"],
)
def test_a_malformed_id_is_rejected_without_an_echo(world: HealthWorld, path: str) -> None:
    response = world.get(path)

    assert response.status_code == 422
    assert all("input" not in error for error in response.json()["detail"])


@pytest.mark.parametrize("components", [1, 3, 12])
def test_a_device_request_makes_a_bounded_number_of_calls(components: int) -> None:
    world = HealthWorld()
    world.add_device()
    ids = [f"cmp_{index:032x}" for index in range(components)]
    for component_id in ids:
        world.add_component(component_id)

    ok(world, DEVICE_HEALTH)

    selector = ObservationSelector("device", DEVICE)
    limit = window_row_limit(components)
    assert sorted(world.observations.calls, key=lambda call: call[0]) == [
        ("latest", selector, None),
        ("window", selector, limit),
    ]
    assert [name for name, _, _ in world.dynamo.reads] == [
        "get_item",
        "query",
        *["get_item"] * (1 + 2 * components),
        *["query"] * components,
    ]
    assert sorted(world.calibration_queries) == ids


def test_a_component_request_reads_only_its_own_observations(world: HealthWorld) -> None:
    ok(world, COMPONENT_HEALTH)

    selector = ObservationSelector("component", COMPONENT)
    assert {(name, chosen) for name, chosen, _ in world.observations.calls} == {
        ("window", selector),
        ("latest", selector),
    }


def test_the_durable_rows_are_read_before_the_observations(world: HealthWorld) -> None:
    original = world.observations._record
    durable: list[int] = []

    def record(*args: Any) -> None:
        durable.append(len(world.dynamo.reads))
        original(*args)

    world.observations._record = record  # type: ignore[method-assign]

    ok(world, DEVICE_HEALTH)

    assert durable == [len(world.dynamo.reads)] * 2


@pytest.mark.parametrize("failing", [None, "window", "latest"])
@pytest.mark.parametrize("path", [COMPONENT_HEALTH, DEVICE_HEALTH])
def test_a_failed_observation_store_leaves_the_durable_answer(
    world: HealthWorld, path: str, failing: str | None
) -> None:
    world.observations.error = TelemetryQueryError("observation query failed")
    world.observations.failing = failing

    body = ok(world, path)

    assert (body["state"], body["completeness"]) == ("unknown", "unavailable")
    component = body["components"][0] if "components" in body else body
    assert "evidence_unavailable" in codes(component)
    assert {"dimension": "telemetry_freshness", "status": "inconclusive"} in component["dimensions"]


def test_an_unconfigured_observation_store_leaves_the_durable_answer(world: HealthWorld) -> None:
    world.app.state.observation_reader = None

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("unknown", "unavailable")


def test_an_offline_device_is_seen_without_the_observation_store() -> None:
    world = HealthWorld()
    world.add_device()
    world.mark_device(NOW - timedelta(hours=3))
    world.add_component(marked_at=NOW - timedelta(hours=3))
    world.observations.error = TelemetryQueryError("observation query failed")

    body = ok(world, DEVICE_HEALTH)

    assert body["state"] == "failed"
    assert "device_offline" in codes(body)


@pytest.mark.parametrize(
    ("path", "operation", "partition"),
    [
        (COMPONENT_HEALTH, "get_item", "DEVICE#"),
        (DEVICE_HEALTH, "get_item", "COMPONENT#"),
        (DEVICE_HEALTH, "query", None),
        (ACCOUNT_HEALTH, "get_item", None),
    ],
)
def test_a_failed_durable_store_is_unavailable(
    world: HealthWorld, path: str, operation: str, partition: str | None
) -> None:
    error = ClientError({"Error": {"Code": "InternalServerError"}}, operation)
    world.dynamo.fail_next(operation, error, pk_prefix=partition)

    response = world.get(path)

    assert (response.status_code, response.json()) == (503, {"detail": "service unavailable"})


@pytest.mark.parametrize(("missing_rows", "state"), [(0, "unknown"), (1, "healthy")])
def test_a_page_as_long_as_the_limit_is_truncated(
    world: HealthWorld, monkeypatch: pytest.MonkeyPatch, missing_rows: int, state: str
) -> None:
    limit = READINGS + missing_rows
    monkeypatch.setattr("limnopulse_api.services.health.window_row_limit", lambda *_: limit)

    body = ok(world, COMPONENT_HEALTH)

    assert body["state"] == state
    assert body["completeness"] == ("complete" if missing_rows else "truncated")
    assert ("evidence_truncated" in codes(body)) is (missing_rows == 0)


def test_a_device_clock_ahead_is_still_complete_evidence() -> None:
    world = HealthWorld()
    world.add_component()
    ahead = DEVICE_CLOCK_AHEAD - timedelta(minutes=1)
    world.observe(
        with_observed_at(item, item.observed_at + ahead) for item in series([6.0] * READINGS)
    )

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("healthy", "complete")


@pytest.mark.parametrize("bad", [3, 6, 12, 23])
@pytest.mark.parametrize(
    ("behind", "state", "completeness"),
    [
        (timedelta(0), "unreliable", "complete"),
        (timedelta(hours=3), "unreliable", "complete"),
        (timedelta(hours=30), "unreliable", "complete"),
        (CURRENT_HEALTH_POLICY.metric_memory - CADENCE, "unreliable", "complete"),
        (
            CURRENT_HEALTH_POLICY.metric_memory + CURRENT_HEALTH_POLICY.evidence_window + CADENCE,
            "unknown",
            "truncated",
        ),
    ],
)
def test_a_clock_set_back_never_hides_bad_readings(
    bad: int, behind: timedelta, state: str, completeness: str
) -> None:
    world = HealthWorld()
    world.add_component()
    readings = verdict_series("g" * (READINGS - bad) + "b" * bad)
    split = READINGS - bad
    world.observe(readings[:split])
    world.observe(with_observed_at(item, item.observed_at - behind) for item in readings[split:])

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == (state, completeness)


@pytest.mark.parametrize("good_after", [0, 1, 2])
@pytest.mark.parametrize(
    ("shift", "state", "completeness"),
    [
        (timedelta(0), "unreliable", "complete"),
        (-timedelta(hours=15), "unreliable", "complete"),
        (-timedelta(hours=30), "unreliable", "complete"),
        (-timedelta(days=6), "unreliable", "complete"),
        (timedelta(days=1), "unreliable", "complete"),
        (timedelta(days=3), "unknown", "truncated"),
        (timedelta(days=400), "unknown", "truncated"),
    ],
)
def test_a_corrected_clock_never_hides_the_bad_readings_before_it(
    good_after: int, shift: timedelta, state: str, completeness: str
) -> None:
    world = HealthWorld()
    world.add_component()
    bad = 3
    first_bad = READINGS - bad - good_after
    readings = verdict_series("g" * first_bad + "b" * bad + "g" * good_after)
    wrong = readings[first_bad : first_bad + bad]
    world.observe([*readings[:first_bad], *readings[first_bad + bad :]])
    world.observe(with_observed_at(item, item.observed_at + shift) for item in wrong)

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == (state, completeness)


@pytest.mark.parametrize(
    ("cadence", "state"), [(CADENCE, "degraded"), (timedelta(minutes=1), "healthy")]
)
def test_a_corrected_clock_older_than_the_metric_memory_is_not_detected(
    cadence: timedelta, state: str
) -> None:
    world = HealthWorld()
    world.add_component()
    verdicts = [QualityState.VALID] * 20 + [QualityState.OUT_OF_RANGE] * 3 + [QualityState.VALID]
    readings = [
        reading(cadence * (len(verdicts) - 1 - index), state=verdict)
        for index, verdict in enumerate(verdicts)
    ]
    world.observe([*readings[:20], readings[-1]])
    world.observe(
        with_observed_at(item, item.observed_at - timedelta(hours=200)) for item in readings[20:23]
    )

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == (state, "complete")
    assert "values_out_of_range" not in codes(body)


@pytest.mark.parametrize(
    ("status", "state", "code"),
    [
        (DeviceStatus.SUSPENDED, "unknown", "device_suspended"),
        (DeviceStatus.DECOMMISSIONED, "unknown", "device_decommissioned"),
    ],
)
def test_a_device_out_of_service_is_not_healthy_with_fresh_readings(
    world: HealthWorld, status: DeviceStatus, state: str, code: str
) -> None:
    world.add_device(status=status)

    body = ok(world, DEVICE_HEALTH)

    assert (body["state"], codes(body)) == (state, {code})
    assert [item["state"] for item in body["components"]] == ["healthy"]


def test_only_the_truncated_component_is_truncated(world: HealthWorld) -> None:
    world.add_component(OTHER_COMPONENT)
    far_ahead = reading(timedelta(0), component_id=OTHER_COMPONENT)
    world.observe([with_observed_at(far_ahead, NOW + DEVICE_CLOCK_AHEAD + CADENCE)])

    body = ok(world, DEVICE_HEALTH)

    assert body["completeness"] == "truncated"
    assert {item["component_id"]: item["completeness"] for item in body["components"]} == {
        COMPONENT: "complete",
        OTHER_COMPONENT: "truncated",
    }


@pytest.mark.parametrize("days_ahead", [1, 3, 400])
def test_a_stopped_metric_dated_ahead_is_stale(world: HealthWorld, days_ahead: int) -> None:
    stopped = reading(timedelta(hours=3), metric_key=SALINITY)
    world.observe([with_observed_at(stopped, NOW + timedelta(days=days_ahead))])

    body = ok(world, COMPONENT_HEALTH)

    stale = [item["metric_key"] for item in body["reasons"] if item["code"] == "telemetry_stale"]
    assert (body["state"], stale) == ("degraded", [SALINITY])


def test_a_replay_far_ahead_is_not_evidence(world: HealthWorld) -> None:
    replay = reading(timedelta(minutes=30), metric_key=SALINITY, replay=True)
    world.observe([with_observed_at(replay, NOW + DEVICE_CLOCK_AHEAD + CADENCE)])

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("healthy", "complete")


@pytest.mark.parametrize("bad", [1, 3, READINGS])
def test_a_clock_further_ahead_than_the_query_is_truncated_evidence(bad: int) -> None:
    world = HealthWorld()
    world.add_component()
    readings = verdict_series("g" * (READINGS - bad) + "b" * bad)
    split = READINGS - bad
    ahead = DEVICE_CLOCK_AHEAD + CADENCE * READINGS
    world.observe(readings[:split])
    world.observe(with_observed_at(item, item.observed_at + ahead) for item in readings[split:])

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("unknown", "truncated")
    assert "evidence_truncated" in codes(body)


def test_a_clock_that_is_always_behind_is_complete_evidence() -> None:
    world = HealthWorld()
    world.add_component()
    behind = timedelta(hours=3)
    world.observe(
        with_observed_at(item, item.observed_at - behind) for item in series([6.0] * READINGS)
    )

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("healthy", "complete")


def test_a_reset_device_clock_is_truncated_evidence(world: HealthWorld) -> None:
    world.observations.rows.clear()
    old = NOW - timedelta(days=400)
    world.observe(with_observed_at(item, old) for item in [reading(timedelta(0))])

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("unknown", "truncated")
    assert "evidence_truncated" in codes(body)


def test_a_replay_does_not_hide_a_metric_that_stopped(world: HealthWorld) -> None:
    stopped = reading(timedelta(hours=30), metric_key=SALINITY)
    replay = reading(timedelta(hours=3), metric_key=SALINITY, replay=True)
    world.observe([stopped, replay])

    body = ok(world, COMPONENT_HEALTH)

    stale = [item for item in body["reasons"] if item["code"] == "telemetry_stale"]
    assert [(item["metric_key"], item["last_at"]) for item in stale] == [
        (SALINITY, "2026-12-25T06:00:00.000000Z")
    ]
    assert body["state"] == "degraded"


@pytest.mark.parametrize("first_in_latest", [True, False])
def test_every_copy_of_a_redelivered_reading_reaches_the_domain(
    world: HealthWorld, monkeypatch: pytest.MonkeyPatch, first_in_latest: bool
) -> None:
    readings = series([6.0] * READINGS, latest=timedelta(minutes=1))
    first = readings[-1]
    again = first.model_copy(update={"received_at": NOW})
    latest, last = (first, again) if first_in_latest else (again, first)

    async def window(**_: object) -> list[StoredObservation]:
        return [*readings[:-1], last]

    async def newest(**_: object) -> list[StoredObservation]:
        return [latest]

    monkeypatch.setattr(world.observations, "query_received_observations", window)
    monkeypatch.setattr(world.observations, "query_latest_live_observations", newest)

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["completeness"]) == ("healthy", "complete")


def test_the_metrics_come_from_the_probe_profile(world: HealthWorld) -> None:
    world.add_component(expected=(OXYGEN, "farm.custom_metric"))

    body = ok(world, COMPONENT_HEALTH)

    missing = [item for item in body["reasons"] if item["code"] == "metric_not_reported"]
    assert [item["metric_key"] for item in missing] == ["farm.custom_metric"]


def test_marks_planted_by_another_tenant_are_not_evidence() -> None:
    world = HealthWorld()
    world.add_device()
    world.add_component(marked_at=None, deployed=False)
    own = dict(world.dynamo.items)
    world.add_component(tenant_id=OTHER_TENANT)
    world.dynamo.items |= own

    body = ok(world, COMPONENT_HEALTH)

    assert codes(body) == {"component_not_deployed"}


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (ComponentStatus.REPLACED, "component_replaced"),
        (ComponentStatus.DECOMMISSIONED, "component_decommissioned"),
    ],
)
def test_a_component_out_of_service_has_no_available_capability(
    world: HealthWorld, status: ComponentStatus, code: str
) -> None:
    world.add_component(status=status)
    world.add_capability(capability())

    body = ok(world, COMPONENT_HEALTH)

    assert (body["state"], body["evaluated"], codes(body)) == ("unknown", False, {code})
    assert [item["availability"] for item in body["capabilities"]] == ["unavailable"]


def test_a_command_capability_is_never_assumed_available(world: HealthWorld) -> None:
    world.add_capability(capability(CapabilityOperation.COMMAND))

    body = ok(world, COMPONENT_HEALTH)

    assert [item["availability"] for item in body["capabilities"]] == ["unknown"]


def test_a_device_without_components_makes_no_observation_query() -> None:
    world = HealthWorld()
    world.add_device(status=DeviceStatus.ACTIVE)
    world.mark_device()

    body = ok(world, DEVICE_HEALTH)

    assert (body["state"], codes(body)) == ("unknown", {"no_component_evidence"})
    assert world.observations.calls == []


@pytest.mark.parametrize("reason", [*QuarantineReason, *IngressFenceReason])
def test_a_known_refusal_is_reported(world: HealthWorld, reason: str) -> None:
    world.add_account(last_quarantined_at=NOW, last_quarantine_reason=str(reason))

    body = ok(world, ACCOUNT_HEALTH)

    assert [(item["code"], item["source_reason"]) for item in body["reasons"]] == [
        ("readings_refused", str(reason))
    ]


def test_an_internal_refusal_text_stays_out_of_the_response(world: HealthWorld) -> None:
    leaked = "arn:aws:iot:cert/abc aws_iot limnopulse-telemetry-ingress"
    world.add_account(last_fenced_at=NOW, last_fence_reason=leaked)

    response = world.get(ACCOUNT_HEALTH)

    assert response.json()["reasons"][0]["source_reason"] is None
    for text in ("arn:", "aws", "ingress", "mqtt", "secret-reference", "public-identifier"):
        assert text not in response.text


def test_the_provider_implementation_of_a_capability_stays_out(world: HealthWorld) -> None:
    declared = capability().model_copy(update={"provider_implementation_key": "aws-iot-shadow"})
    world.add_capability(declared)

    assert "aws" not in world.get(COMPONENT_HEALTH).text


def test_a_revoked_account_is_not_healthy(world: HealthWorld) -> None:
    world.add_account(status=IntegrationAccountStatus.REVOKED)

    body = ok(world, ACCOUNT_HEALTH)

    assert (body["state"], codes(body)) == ("unknown", {"account_revoked"})


def normal_rows(components: int) -> int:
    metrics = 7
    return components * metrics * (CURRENT_HEALTH_POLICY.evidence_window // CADENCE)


@pytest.mark.parametrize(
    ("components", "rows", "limit"),
    [(1, 168, 840), (4, 672, 3360), (11, 1848, 9240), (30, 5040, 10_000)],
)
def test_a_normal_device_is_far_from_the_row_limit(components: int, rows: int, limit: int) -> None:
    assert normal_rows(components) == rows
    assert window_row_limit(components) == limit


def test_the_health_schemas_never_name_an_unprefixed_component(world: HealthWorld) -> None:
    schemas = world.app.openapi()["components"]["schemas"]

    health = [name for name in schemas if "Health" in name]
    assert health and all(name.startswith("V2") for name in health if name != "HealthResponse")


def test_the_observed_rows_belong_to_the_tenant(world: HealthWorld) -> None:
    foreign: list[StoredObservation] = [reading(timedelta(0), value=99.0, metric_key=SALINITY)]
    world.observations.add(OTHER_TENANT, foreign)

    body = ok(world, COMPONENT_HEALTH)

    assert SALINITY not in {item["metric_key"] for item in body["calibrations"]}
