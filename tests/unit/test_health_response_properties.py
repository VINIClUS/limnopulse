from datetime import timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from pydantic import BaseModel

from limnopulse_api.api.v2.schemas.health import (
    PUBLIC_SOURCE_REASONS,
    V2ComponentHealthResponse,
    V2ConnectorHealthResponse,
    V2DeviceHealthResponse,
    V2HealthReasonResponse,
)
from limnopulse_api.services.health import (
    CapabilityHealth,
    ComponentHealth,
    ComponentHealthReport,
    DeviceHealthReport,
)
from limnopulse_core.domain.devices_v2 import DeviceStatus
from limnopulse_core.domain.health import (
    ConnectorHealthEvidence,
    DeviceHealthEvidence,
    EvidenceCompleteness,
    HealthAssessment,
    HealthReason,
    HealthReasonCode,
    HealthSeverity,
    assess_connector,
    assess_device,
    derive_capability_availability,
)
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from tests.support.health_evidence import (
    ACCOUNT,
    COMPONENT,
    DEVICE,
    NOW,
    OXYGEN,
    SALINITY,
    assessed,
    calibration,
    capability,
    simulated_readings,
)
from tests.support.health_evidence_kits import connector_mark
from tests.support.sensor_sim_strategies import disturbed, health_windows

SHARED_FIELDS = ("policy_version", "evaluated_at", "state", "degradation_score")
COMPONENT_FIELDS = (*SHARED_FIELDS, "component_id", "device_id", "evaluated")
CALIBRATION_FIELDS = (
    "metric_key",
    "status",
    "evidence",
    "calibration_id",
    "performed_at",
    "valid_until",
    "validity_basis",
)
REASON_FIELDS = (
    "code",
    "severity",
    "metric_key",
    "component_id",
    "occurrences",
    "first_at",
    "last_at",
)
recent = st.integers(0, 10 * 60).map(lambda seconds: NOW - timedelta(seconds=seconds))
times = (
    st.none()
    | recent
    | st.integers(0, 3 * 3600).map(lambda seconds: NOW - timedelta(seconds=seconds))
)
source_reasons = st.none() | st.sampled_from(sorted(PUBLIC_SOURCE_REASONS)) | st.text()
reasons = st.builds(
    HealthReason,
    code=st.sampled_from(HealthReasonCode),
    severity=st.sampled_from(HealthSeverity),
    metric_key=st.none() | st.sampled_from([OXYGEN, SALINITY]),
    component_id=st.none() | st.just(COMPONENT),
    occurrences=st.integers(0, 10_000),
    first_at=times,
    last_at=times,
    event_ids=(health_windows(NOW) | disturbed(health_windows(NOW))).map(
        lambda config: tuple(item.event_id for item in simulated_readings(config)[:5])
    ),
    source_reason=source_reasons,
)
components = st.builds(
    lambda config, mark, completeness, calibrated: ComponentHealth(
        assessment=assessed(
            simulated_readings(config),
            last_received_at=mark,
            completeness=completeness,
            calibrations=[calibration()] if calibrated else [],
        ),
        completeness=completeness,
    ),
    health_windows(NOW) | disturbed(health_windows(NOW)),
    times,
    st.sampled_from(EvidenceCompleteness),
    st.booleans(),
)


def fields(item: object, names: tuple[str, ...]) -> dict[str, Any]:
    return {name: getattr(item, name) for name in names}


def assert_round_trip(response: BaseModel) -> None:
    assert type(response).model_validate_json(response.model_dump_json()) == response


def assert_reason_kept(response: V2HealthReasonResponse, reason: HealthReason) -> None:
    assert fields(response, REASON_FIELDS) == fields(reason, REASON_FIELDS)
    assert response.event_ids == list(reason.event_ids)
    public = reason.source_reason in PUBLIC_SOURCE_REASONS
    assert response.source_reason == (reason.source_reason if public else None)


def assert_findings_kept(response: Any, assessment: HealthAssessment) -> None:
    assert [(item.dimension, item.status) for item in response.dimensions] == [
        (item.dimension, item.status) for item in assessment.dimensions
    ]
    for shown, reason in zip(response.reasons, assessment.reasons, strict=True):
        assert_reason_kept(shown, reason)


@given(reasons)
def test_a_reason_keeps_its_evidence_and_hides_unknown_source_reasons(reason: HealthReason) -> None:
    response = V2HealthReasonResponse.from_domain(reason)

    assert_reason_kept(response, reason)
    assert_round_trip(response)


@given(components)
def test_a_component_response_keeps_the_assessment(component: ComponentHealth) -> None:
    declaration = capability()
    availability = derive_capability_availability(declaration, component.assessment)

    response = V2ComponentHealthResponse.from_report(
        ComponentHealthReport(component, (CapabilityHealth(declaration, availability),))
    )

    assert fields(response, COMPONENT_FIELDS) == fields(component.assessment, COMPONENT_FIELDS)
    assert response.completeness == component.completeness
    assert_findings_kept(response, component.assessment)
    assert [fields(item, CALIBRATION_FIELDS) for item in response.calibrations] == [
        fields(item, CALIBRATION_FIELDS) for item in component.assessment.calibrations
    ]
    (shown,) = response.capabilities
    identity = ("capability_id", "capability_key", "operation")
    assert fields(shown, identity) == fields(declaration, identity)
    assert shown.availability == availability
    assert_round_trip(response)


@given(
    st.none() | components,
    st.sampled_from(DeviceStatus),
    times,
    st.sampled_from(EvidenceCompleteness),
)
def test_a_device_response_keeps_the_assessment_and_each_summary(
    component: ComponentHealth | None,
    status: DeviceStatus,
    mark: Any,
    completeness: EvidenceCompleteness,
) -> None:
    found = () if component is None else (component,)
    assessment = assess_device(
        DeviceHealthEvidence(
            device_id=DEVICE,
            status=status,
            last_received_at=mark,
            components=tuple(item.assessment for item in found),
        ),
        evaluated_at=NOW,
    )

    response = V2DeviceHealthResponse.from_report(
        DeviceHealthReport(assessment, completeness, found)
    )

    names = (*SHARED_FIELDS, "device_id")
    assert fields(response, names) == fields(assessment, names)
    assert response.completeness == completeness
    assert_findings_kept(response, assessment)
    summary = ("component_id", "evaluated", "state", "degradation_score")
    for shown, item in zip(response.components, found, strict=True):
        assert fields(shown, summary) == fields(item.assessment, summary)
        assert shown.completeness == item.completeness
        assert_findings_kept(shown, item.assessment)
    assert_round_trip(response)


@given(
    st.sampled_from(IntegrationAccountStatus), times, recent, times, source_reasons, source_reasons
)
def test_an_account_response_keeps_the_assessment(
    status: IntegrationAccountStatus,
    accepted: Any,
    quarantined: Any,
    fenced: Any,
    quarantine_reason: str | None,
    fence_reason: str | None,
) -> None:
    mark = connector_mark(
        last_accepted_at=accepted,
        last_quarantined_at=quarantined,
        last_quarantine_reason=quarantine_reason,
        last_fenced_at=fenced,
        last_fence_reason=fence_reason,
    )
    assessment = assess_connector(
        ConnectorHealthEvidence(integration_account_id=ACCOUNT, account_status=status, marks=mark),
        evaluated_at=NOW,
    )

    response = V2ConnectorHealthResponse.from_domain(assessment)

    names = (*SHARED_FIELDS, "integration_account_id")
    assert fields(response, names) == fields(assessment, names)
    assert_findings_kept(response, assessment)
    assert_round_trip(response)
