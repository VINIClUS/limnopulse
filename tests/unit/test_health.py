from dataclasses import replace
from datetime import timedelta

import pytest
from pydantic import ValidationError

from limnopulse_core.domain.devices_v2 import (
    CapabilityAvailability,
    CapabilityDeclaration,
    CapabilityOperation,
    CapabilityProvenance,
    CapabilitySupport,
    CommandRiskClass,
    ComponentKind,
    ComponentStatus,
    DeviceStatus,
)
from limnopulse_core.domain.health import (
    CURRENT_HEALTH_POLICY,
    HEALTH_POLICIES,
    HEALTH_POLICY_VERSION,
    ComponentHealthAssessment,
    ConnectorHealthAssessment,
    ConnectorHealthEvidence,
    DeviceHealthAssessment,
    DeviceHealthEvidence,
    DimensionStatus,
    EvidenceCompleteness,
    HealthConditionKey,
    HealthDimension,
    HealthReasonCode,
    HealthSeverity,
    HealthState,
    assess_component,
    assess_connector,
    assess_device,
    derive_capability_availability,
)
from limnopulse_core.domain.ingestion import ConnectorHealth
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import QualityState
from tests.support.health_evidence import (
    CADENCE,
    COMPONENT,
    DEVICE,
    NOW,
    OXYGEN,
    SALINITY,
    TENANT,
    assessed,
    calibration,
    codes,
    component_evidence,
    dimension,
    reading,
    series,
    verdict_series,
)

SECOND = timedelta(seconds=1)
ACCOUNT = "ia_" + "8" * 32
STEADY = series([6.0] * 6)
FRESHNESS = HealthDimension.TELEMETRY_FRESHNESS


def minutes(value: float) -> timedelta:
    return timedelta(minutes=value)


def device(
    *components: ComponentHealthAssessment,
    status: DeviceStatus = DeviceStatus.ACTIVE,
    silent_for: timedelta | None = timedelta(0),
) -> DeviceHealthAssessment:
    evidence = DeviceHealthEvidence(
        device_id=DEVICE,
        status=status,
        last_received_at=None if silent_for is None else NOW - silent_for,
        components=components,
    )
    return assess_device(evidence, evaluated_at=NOW)


def connector(
    status: IntegrationAccountStatus = IntegrationAccountStatus.ACTIVE,
    **ages: timedelta,
) -> ConnectorHealthAssessment:
    marks = ConnectorHealth(
        tenant_id=TENANT,
        integration_account_id=ACCOUNT,
        last_quarantine_reason="metric_unknown" if "last_quarantined_at" in ages else None,
        last_fence_reason="integration_inactive" if "last_fenced_at" in ages else None,
        **{name: NOW - age for name, age in ages.items()},
    )
    evidence = ConnectorHealthEvidence(
        integration_account_id=ACCOUNT, account_status=status, marks=marks
    )
    return assess_connector(evidence, evaluated_at=NOW)


def capability(
    operation: CapabilityOperation = CapabilityOperation.READ,
    support: CapabilitySupport = CapabilitySupport.SUPPORTED,
    availability: CapabilityAvailability = CapabilityAvailability.AVAILABLE,
    component_id: str = COMPONENT,
) -> CapabilityDeclaration:
    return CapabilityDeclaration(
        tenant_id=TENANT,
        component_id=component_id,
        capability_id="cap_" + "9" * 32,
        capability_key="measurement.oxygen",
        operation=operation,
        support=support,
        availability=availability,
        provenance=CapabilityProvenance.MODEL_PROFILE,
        risk_class=CommandRiskClass.R1 if operation is CapabilityOperation.COMMAND else None,
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


def test_the_frozen_policy_values() -> None:
    policy = HEALTH_POLICIES[HEALTH_POLICY_VERSION]

    assert policy is CURRENT_HEALTH_POLICY
    assert policy.version == "health-policy@1"
    assert policy.freshness_limit == minutes(15)
    assert policy.offline_limit == minutes(20)
    assert policy.evidence_window == timedelta(hours=2)
    assert (policy.enter_run, policy.exit_run, policy.regain_receipts) == (3, 3, 2)
    assert {limit.metric_key for limit in policy.change_limits} == {
        "water.temperature",
        "water.ph",
        "water.dissolved_oxygen",
    }
    assert all(metric_definition(limit.metric_key) for limit in policy.change_limits)
    assert set(policy.reason_rules) == set(HealthReasonCode)


def test_the_frozen_condition_keys() -> None:
    assert {key.name: key.value for key in HealthConditionKey} == {
        HealthConditionKey.TELEMETRY_STALE.name: "health.telemetry_stale",
        HealthConditionKey.DEVICE_OFFLINE.name: "health.device_offline",
        HealthConditionKey.COMPONENT_DEGRADED.name: "health.component_degraded",
        HealthConditionKey.CALIBRATION_OVERDUE.name: "health.calibration_overdue",
        HealthConditionKey.SYNC_FAILED.name: "integration.sync_failed",
    }


def test_steady_readings_with_a_current_calibration_are_healthy() -> None:
    result = assessed(STEADY, calibrations=[calibration()])

    assert (result.state, result.degradation_score) == (HealthState.HEALTHY, 0)
    assert result.reasons == ()
    assert result.policy_version == HEALTH_POLICY_VERSION
    assert (result.evaluated_at, result.evaluated) == (NOW, True)
    assert {item.dimension: item.status for item in result.dimensions} == {
        FRESHNESS: DimensionStatus.OK,
        HealthDimension.VALUE_RANGE: DimensionStatus.OK,
        HealthDimension.RATE_OF_CHANGE: DimensionStatus.OK,
        HealthDimension.CALIBRATION: DimensionStatus.OK,
        HealthDimension.NOISE: DimensionStatus.NOT_EVALUATED,
        HealthDimension.PROBE_REDUNDANCY: DimensionStatus.NOT_EVALUATED,
    }


@pytest.mark.parametrize(
    ("age", "state"),
    [
        (minutes(15), HealthState.HEALTHY),
        (minutes(15) + SECOND, HealthState.DEGRADED),
        (timedelta(hours=2) - SECOND, HealthState.DEGRADED),
        (timedelta(hours=2), HealthState.FAILED),
        (timedelta(days=30), HealthState.FAILED),
    ],
)
def test_the_age_of_the_last_reading(age: timedelta, state: HealthState) -> None:
    readings = series([6.0] * 6, latest=age)

    result = assessed(readings, last_received_at=NOW - age)

    assert result.state is state
    assert (HealthReasonCode.TELEMETRY_STALE in codes(result)) == (age > minutes(15))


def test_freshness_returns_after_two_receipts_within_the_limit() -> None:
    old = [reading(minutes(60 + 5 * index)) for index in range(4)]

    def after(receipts: int) -> ComponentHealthAssessment:
        return assessed([*old, *(reading(CADENCE * index) for index in range(receipts))])

    assert after(1).state is HealthState.DEGRADED
    assert after(2).state is HealthState.DEGRADED
    assert after(3).state is HealthState.HEALTHY


def test_a_batch_received_at_once_is_one_receipt() -> None:
    batch = [reading(CADENCE * index, received_age=timedelta(0)) for index in range(12)]

    result = assessed(batch)

    assert result.state is HealthState.UNKNOWN
    assert codes(result) >= {HealthReasonCode.FRESHNESS_INCONCLUSIVE}


def test_a_metric_that_stops_while_another_continues_is_stale() -> None:
    result = assessed([*STEADY, *series([5.0] * 6, metric_key=SALINITY, latest=minutes(20))])

    stale = [item for item in result.reasons if item.code is HealthReasonCode.TELEMETRY_STALE]
    assert result.state is HealthState.DEGRADED
    assert [(item.metric_key, item.last_at) for item in stale] == [(SALINITY, NOW - minutes(20))]


def test_an_expected_metric_without_readings_is_never_healthy() -> None:
    result = assessed(STEADY, expected=(OXYGEN, SALINITY, "device.rssi"))

    missing = [item for item in result.reasons if item.code is HealthReasonCode.METRIC_NOT_REPORTED]
    assert result.state is HealthState.UNKNOWN
    assert [item.metric_key for item in missing] == [SALINITY]


def test_device_metrics_are_not_component_evidence() -> None:
    result = assessed(series([-70.0] * 6, metric_key="device.rssi"))

    assert result.state is HealthState.UNKNOWN
    assert HealthReasonCode.NO_READINGS in codes(result)
    assert result.calibrations == ()


def test_three_rejected_readings_enter_and_three_good_ones_leave() -> None:
    assert assessed(verdict_series("ggggbb")).state is HealthState.HEALTHY
    entered = assessed(verdict_series("ggggbbb"))
    assert entered.state is HealthState.UNRELIABLE
    assert assessed(verdict_series("gbbbgg")).state is HealthState.UNRELIABLE
    assert assessed(verdict_series("gbbbggg")).state is HealthState.HEALTHY

    [found] = [
        item for item in entered.reasons if item.code is HealthReasonCode.VALUES_OUT_OF_RANGE
    ]
    assert (found.occurrences, found.metric_key) == (3, OXYGEN)
    assert found.severity is HealthSeverity.UNRELIABLE
    assert (found.first_at, found.last_at) == (NOW - minutes(10), NOW)
    assert found.event_ids == tuple(reading(minutes(age)).event_id for age in (10, 5, 0))


def test_a_reading_neither_valid_nor_out_of_range_settles_nothing() -> None:
    result = assessed([reading(CADENCE * age, state=QualityState.SUSPECT) for age in range(6)])

    assert result.state is HealthState.UNKNOWN
    assert HealthReasonCode.RANGE_INCONCLUSIVE in codes(result)


@pytest.mark.parametrize(
    "values", [[6.0] * 5 + [12.0] + [6.0] * 4, [6.0] * 5 + [1.0] * 5], ids=["spike", "step"]
)
def test_an_isolated_jump_is_information(values: list[float]) -> None:
    result = assessed(series(values), calibrations=[calibration()])

    assert (result.state, result.degradation_score) == (HealthState.HEALTHY, 0)
    assert codes(result) == {HealthReasonCode.ISOLATED_JUMP}
    assert result.reasons[0].severity is HealthSeverity.INFORMATION


def test_repeated_jumps_are_a_warning() -> None:
    result = assessed(series([6.0] * 4 + [12.0, 6.0, 12.0]))

    assert result.state is HealthState.WARNING
    assert HealthReasonCode.REPEATED_JUMPS in codes(result)
    assert HealthReasonCode.ISOLATED_JUMP not in codes(result)


def test_near_simultaneous_noise_is_not_a_jump() -> None:
    values = [6.0, 6.2, 5.9, 6.1, 6.0]
    close = [reading(SECOND * index, value=value) for index, value in enumerate(values)]

    result = assessed(close)

    assert dimension(result, HealthDimension.RATE_OF_CHANGE) == DimensionStatus.OK


def test_a_metric_without_a_change_limit_is_not_judged_by_jumps() -> None:
    result = assessed(series([5.0, 60.0] * 4, metric_key=SALINITY))

    assert result.state is HealthState.HEALTHY
    assert dimension(result, HealthDimension.RATE_OF_CHANGE) == DimensionStatus.NOT_EVALUATED


def test_overdue_calibration_warns_and_unknown_calibration_does_not() -> None:
    overdue = assessed(STEADY, calibrations=[calibration(performed_age=timedelta(days=91))])
    unknown = assessed(STEADY)

    assert overdue.state is HealthState.WARNING
    assert codes(overdue) == {HealthReasonCode.CALIBRATION_OVERDUE}
    assert unknown.state is HealthState.HEALTHY
    assert codes(unknown) == {HealthReasonCode.CALIBRATION_UNKNOWN}
    assert dimension(unknown, HealthDimension.CALIBRATION) == DimensionStatus.INCONCLUSIVE
    assert [item.status.value for item in unknown.calibrations] == ["unknown"]


@pytest.mark.parametrize(
    ("completeness", "code"),
    [
        (EvidenceCompleteness.TRUNCATED, HealthReasonCode.EVIDENCE_TRUNCATED),
        (EvidenceCompleteness.UNAVAILABLE, HealthReasonCode.EVIDENCE_UNAVAILABLE),
    ],
)
def test_incomplete_evidence_is_unknown_but_silence_is_still_seen(
    completeness: EvidenceCompleteness, code: HealthReasonCode
) -> None:
    result = assessed(STEADY, completeness=completeness, last_received_at=NOW)
    silent = assessed(STEADY, completeness=completeness, last_received_at=NOW - minutes(16))

    assert (result.state, result.degradation_score) == (HealthState.UNKNOWN, None)
    assert code in codes(result)
    assert dimension(result, HealthDimension.VALUE_RANGE) == DimensionStatus.INCONCLUSIVE
    assert silent.state is HealthState.DEGRADED


def test_a_warning_does_not_hide_missing_evidence() -> None:
    result = assessed(
        calibrations=[calibration(performed_age=timedelta(days=91))], last_received_at=NOW
    )

    assert result.state is HealthState.UNKNOWN
    assert HealthReasonCode.CALIBRATION_OVERDUE in codes(result)


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"status": ComponentStatus.REPLACED}, HealthReasonCode.COMPONENT_REPLACED),
        ({"status": ComponentStatus.DECOMMISSIONED}, HealthReasonCode.COMPONENT_DECOMMISSIONED),
        ({"deployed": False}, HealthReasonCode.COMPONENT_NOT_DEPLOYED),
        ({"kind": ComponentKind.ACTUATOR}, HealthReasonCode.COMPONENT_NOT_MEASURING),
    ],
)
def test_a_component_outside_the_evaluation_is_unknown(
    change: dict[str, object], code: HealthReasonCode
) -> None:
    result = assessed(STEADY, **change)

    assert (result.state, result.evaluated) == (HealthState.UNKNOWN, False)
    assert codes(result) == {code}
    assert {item.status for item in result.dimensions} == {DimensionStatus.NOT_EVALUATED}


def test_a_late_copy_of_a_reading_does_not_refresh_it() -> None:
    age = timedelta(hours=2, minutes=5)
    original = reading(age)
    copy = reading(age, received_age=minutes(5), value=9.0)

    assert assessed([original, copy]) == assessed([original])


def test_a_silent_metric_nobody_expects_is_forgotten_after_the_window() -> None:
    def with_silence(age: timedelta) -> ComponentHealthAssessment:
        return assessed([*STEADY, *series([5.0] * 6, metric_key=SALINITY, latest=age)])

    assert with_silence(timedelta(hours=1)).state is HealthState.DEGRADED
    assert with_silence(timedelta(hours=2)).state is HealthState.HEALTHY
    forgotten = [*STEADY, *series([5.0] * 6, metric_key=SALINITY, latest=timedelta(hours=2))]
    assert assessed(forgotten, expected=(SALINITY,)).state is HealthState.UNKNOWN


def test_spikes_apart_from_each_other_stay_information() -> None:
    result = assessed(series([6.0, 12.0, 6.0, 6.0, 6.0] * 4), calibrations=[calibration()])

    assert result.state is HealthState.HEALTHY
    assert [(item.code, item.occurrences) for item in result.reasons] == [
        (HealthReasonCode.ISOLATED_JUMP, 8)
    ]


def test_the_policy_decides_the_default_calibration_validity() -> None:
    evidence = component_evidence(
        STEADY, calibrations=[calibration(performed_age=timedelta(days=9))]
    )
    strict = replace(CURRENT_HEALTH_POLICY, calibration_validity=timedelta(days=8))

    assert CURRENT_HEALTH_POLICY.calibration_validity == timedelta(days=90)
    assert assess_component(evidence, evaluated_at=NOW).state is HealthState.HEALTHY
    assert assess_component(evidence, evaluated_at=NOW, policy=strict).state is HealthState.WARNING


def test_receipts_from_the_future_are_not_evidence() -> None:
    ahead = CURRENT_HEALTH_POLICY.clock_tolerance

    within = assessed(series([6.0] * 6, latest=-ahead), last_received_at=NOW + ahead)
    beyond = assessed(last_received_at=NOW + ahead + SECOND)

    assert within.state is HealthState.HEALTHY
    assert beyond.state is HealthState.UNKNOWN


def test_evidence_of_another_owner_is_refused() -> None:
    other = "cmp_" + "0" * 32
    with pytest.raises(ValidationError):
        component_evidence([reading(timedelta(0), component_id=other)])
    with pytest.raises(ValidationError):
        component_evidence(calibrations=[calibration(component_id=other)])
    with pytest.raises(ValidationError):
        DeviceHealthEvidence(
            device_id="dev_" + "0" * 32,
            status=DeviceStatus.ACTIVE,
            last_received_at=NOW,
            components=(assessed(STEADY),),
        )
    with pytest.raises(ValidationError):
        ConnectorHealthEvidence(
            integration_account_id="ia_" + "0" * 32,
            account_status=IntegrationAccountStatus.ACTIVE,
            marks=ConnectorHealth(tenant_id=TENANT, integration_account_id=ACCOUNT),
        )


def test_a_naive_evaluation_time_is_refused() -> None:
    with pytest.raises(ValueError):
        assess_component(component_evidence(STEADY), evaluated_at=NOW.replace(tzinfo=None))


@pytest.mark.parametrize(
    ("age", "state"),
    [(minutes(20), HealthState.HEALTHY), (minutes(20) + SECOND, HealthState.FAILED)],
)
def test_a_device_is_offline_after_twenty_minutes(age: timedelta, state: HealthState) -> None:
    result = device(assessed(STEADY), silent_for=age)

    assert (result.state, result.device_id) == (state, DEVICE)
    assert (HealthReasonCode.DEVICE_OFFLINE in codes(result)) == (state is HealthState.FAILED)
    assert dimension(result, HealthDimension.CONNECTIVITY) == (
        DimensionStatus.OK if state is HealthState.HEALTHY else DimensionStatus.ATTENTION
    )


def test_a_device_reports_what_it_does_not_evaluate() -> None:
    result = device(assessed(STEADY))

    assert {
        item.dimension for item in result.dimensions if item.status is DimensionStatus.NOT_EVALUATED
    } == {
        HealthDimension.BATTERY,
        HealthDimension.SIGNAL,
        HealthDimension.FIRMWARE,
        HealthDimension.REBOOT,
        HealthDimension.COMMAND_REACHABILITY,
    }


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (DeviceStatus.PROVISIONING, HealthReasonCode.DEVICE_PROVISIONING),
        (DeviceStatus.SUSPENDED, HealthReasonCode.DEVICE_SUSPENDED),
        (DeviceStatus.DECOMMISSIONED, HealthReasonCode.DEVICE_DECOMMISSIONED),
    ],
)
def test_a_device_out_of_service_is_unknown(status: DeviceStatus, code: HealthReasonCode) -> None:
    result = device(assessed(STEADY), status=status)

    assert (result.state, codes(result)) == (HealthState.UNKNOWN, {code})


@pytest.mark.parametrize(
    ("component", "state", "code"),
    [
        (assessed(verdict_series("bbbb")), HealthState.DEGRADED, "component_degraded"),
        (assessed(series([6.0, 12.0] * 3)), HealthState.WARNING, "component_warning"),
        (assessed(last_received_at=NOW), HealthState.UNKNOWN, "component_unknown"),
    ],
    ids=["unreliable", "warning", "unknown"],
)
def test_a_device_reflects_its_worst_component(
    component: ComponentHealthAssessment, state: HealthState, code: str
) -> None:
    healthy = assessed(STEADY)

    result = device(healthy, component)

    assert result.state is state
    assert [(item.code.value, item.component_id) for item in result.reasons] == [(code, COMPONENT)]


def test_components_outside_the_evaluation_do_not_decide_the_device() -> None:
    replaced = assessed(status=ComponentStatus.REPLACED)
    actuator = assessed(kind=ComponentKind.ACTUATOR)

    assert device(assessed(STEADY), replaced, actuator).state is HealthState.HEALTHY
    alone = device(replaced, actuator)
    assert (alone.state, codes(alone)) == (
        HealthState.UNKNOWN,
        {HealthReasonCode.NO_COMPONENT_EVIDENCE},
    )


def test_a_device_that_never_reported_is_unknown() -> None:
    result = device(assessed(STEADY), silent_for=None)

    assert (result.state, codes(result)) == (
        HealthState.UNKNOWN,
        {HealthReasonCode.DEVICE_NEVER_REPORTED},
    )


@pytest.mark.parametrize(
    ("ages", "state", "code"),
    [
        ({"last_accepted_at": minutes(20)}, HealthState.HEALTHY, None),
        ({"last_accepted_at": minutes(21)}, HealthState.UNKNOWN, "connector_silent"),
        ({}, HealthState.UNKNOWN, "connector_silent"),
        (
            {"last_accepted_at": minutes(1), "last_quarantined_at": minutes(119)},
            HealthState.WARNING,
            "readings_refused",
        ),
        (
            {"last_accepted_at": minutes(1), "last_quarantined_at": minutes(121)},
            HealthState.HEALTHY,
            None,
        ),
        (
            {"last_accepted_at": minutes(30), "last_fenced_at": minutes(1)},
            HealthState.FAILED,
            "nothing_accepted",
        ),
    ],
)
def test_the_connector_marks(
    ages: dict[str, timedelta], state: HealthState, code: str | None
) -> None:
    result = connector(**ages)

    assert (result.state, result.integration_account_id) == (state, ACCOUNT)
    assert [item.code.value for item in result.reasons] == ([] if code is None else [code])


def test_a_connector_does_not_toggle_with_the_newest_mark() -> None:
    states = {
        connector(last_accepted_at=minutes(age), last_fenced_at=minutes(5 - age)).state
        for age in range(6)
    }

    assert states == {HealthState.WARNING}


def test_a_refusal_keeps_the_reason_recorded_by_ingestion() -> None:
    result = connector(last_accepted_at=minutes(1), last_quarantined_at=minutes(2))

    assert result.reasons[0].source_reason == "metric_unknown"


@pytest.mark.parametrize(
    ("status", "state", "code"),
    [
        (IntegrationAccountStatus.PENDING, HealthState.UNKNOWN, "account_pending"),
        (IntegrationAccountStatus.REVOKED, HealthState.UNKNOWN, "account_revoked"),
        (IntegrationAccountStatus.ERROR, HealthState.FAILED, "account_error"),
    ],
)
def test_the_account_status_decides_first(
    status: IntegrationAccountStatus, state: HealthState, code: str
) -> None:
    result = connector(status, last_accepted_at=minutes(1))

    assert (result.state, [item.code.value for item in result.reasons]) == (state, [code])


def test_a_connector_without_marks_is_unknown() -> None:
    evidence = ConnectorHealthEvidence(
        integration_account_id=ACCOUNT, account_status=IntegrationAccountStatus.ACTIVE, marks=None
    )

    assert assess_connector(evidence, evaluated_at=NOW).state is HealthState.UNKNOWN


@pytest.mark.parametrize(
    ("component", "expected"),
    [
        (assessed(STEADY), CapabilityAvailability.AVAILABLE),
        (assessed(series([6.0, 12.0] * 3)), CapabilityAvailability.AVAILABLE),
        (assessed(last_received_at=NOW), CapabilityAvailability.UNKNOWN),
        (assessed(last_received_at=NOW - minutes(16)), CapabilityAvailability.UNAVAILABLE),
        (assessed(verdict_series("bbbb")), CapabilityAvailability.UNAVAILABLE),
        (assessed(STEADY, deployed=False), CapabilityAvailability.UNAVAILABLE),
        (assessed(kind=ComponentKind.ACTUATOR), CapabilityAvailability.UNKNOWN),
    ],
    ids=["healthy", "warning", "unknown", "stale", "unreliable", "undeployed", "actuator"],
)
def test_a_read_capability_follows_the_component_health(
    component: ComponentHealthAssessment, expected: CapabilityAvailability
) -> None:
    assert derive_capability_availability(capability(), component) is expected


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        (
            capability(support=CapabilitySupport("unsupported")),
            CapabilityAvailability.UNAVAILABLE,
        ),
        (
            capability(availability=CapabilityAvailability.UNAVAILABLE),
            CapabilityAvailability.UNAVAILABLE,
        ),
        (capability(support=CapabilitySupport.UNKNOWN), CapabilityAvailability.UNKNOWN),
        (capability(availability=CapabilityAvailability.UNKNOWN), CapabilityAvailability.UNKNOWN),
        (capability(CapabilityOperation.COMMAND), CapabilityAvailability.UNKNOWN),
        (capability(CapabilityOperation.WRITE), CapabilityAvailability.UNKNOWN),
        (capability(CapabilityOperation.CALIBRATION), CapabilityAvailability.UNKNOWN),
    ],
)
def test_health_never_grants_what_the_declaration_does_not(
    declared: CapabilityDeclaration, expected: CapabilityAvailability
) -> None:
    assert derive_capability_availability(declared, assessed(STEADY)) is expected


def test_a_capability_of_another_component_is_refused() -> None:
    with pytest.raises(ValueError, match="another component"):
        derive_capability_availability(capability(component_id="cmp_" + "0" * 32), assessed(STEADY))
