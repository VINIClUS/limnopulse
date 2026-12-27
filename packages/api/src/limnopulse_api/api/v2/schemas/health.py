from pydantic import BaseModel

from limnopulse_api.api.v2.schemas.common import UtcTimestamp
from limnopulse_api.services.health import (
    CapabilityHealth,
    ComponentHealth,
    ComponentHealthReport,
    DeviceHealthReport,
)
from limnopulse_core.domain.calibrations import CalibrationAssessment
from limnopulse_core.domain.health import (
    ConnectorHealthAssessment,
    DimensionAssessment,
    HealthReason,
)
from limnopulse_core.domain.ingestion import IngressFenceReason
from limnopulse_core.domain.telemetry_v2 import QuarantineReason

PUBLIC_SOURCE_REASONS = frozenset(
    str(reason) for reason in (*QuarantineReason, *IngressFenceReason)
)


class V2HealthDimensionResponse(BaseModel):
    dimension: str
    status: str

    @classmethod
    def from_domain(cls, item: DimensionAssessment) -> "V2HealthDimensionResponse":
        return cls(dimension=item.dimension, status=item.status)


class V2HealthReasonResponse(BaseModel):
    code: str
    severity: str
    metric_key: str | None
    component_id: str | None
    occurrences: int
    first_at: UtcTimestamp | None
    last_at: UtcTimestamp | None
    event_ids: list[str]
    source_reason: str | None

    @classmethod
    def from_domain(cls, item: HealthReason) -> "V2HealthReasonResponse":
        return cls(
            code=item.code,
            severity=item.severity,
            metric_key=item.metric_key,
            component_id=item.component_id,
            occurrences=item.occurrences,
            first_at=item.first_at,
            last_at=item.last_at,
            event_ids=list(item.event_ids),
            source_reason=(
                item.source_reason if item.source_reason in PUBLIC_SOURCE_REASONS else None
            ),
        )


class V2HealthCalibrationResponse(BaseModel):
    metric_key: str
    status: str
    evidence: str
    calibration_id: str | None
    performed_at: UtcTimestamp | None
    valid_until: UtcTimestamp | None
    validity_basis: str | None

    @classmethod
    def from_domain(cls, item: CalibrationAssessment) -> "V2HealthCalibrationResponse":
        return cls(
            metric_key=item.metric_key,
            status=item.status,
            evidence=item.evidence,
            calibration_id=item.calibration_id,
            performed_at=item.performed_at,
            valid_until=item.valid_until,
            validity_basis=item.validity_basis,
        )


class V2HealthCapabilityResponse(BaseModel):
    capability_id: str
    capability_key: str
    operation: str
    availability: str

    @classmethod
    def from_domain(cls, item: CapabilityHealth) -> "V2HealthCapabilityResponse":
        return cls(
            capability_id=item.declaration.capability_id,
            capability_key=item.declaration.capability_key,
            operation=item.declaration.operation,
            availability=item.availability,
        )


class V2ComponentHealthSummaryResponse(BaseModel):
    component_id: str
    evaluated: bool
    state: str
    degradation_score: int | None
    completeness: str
    dimensions: list[V2HealthDimensionResponse]
    reasons: list[V2HealthReasonResponse]
    calibrations: list[V2HealthCalibrationResponse]

    @classmethod
    def from_domain(cls, item: ComponentHealth) -> "V2ComponentHealthSummaryResponse":
        assessment = item.assessment
        return cls(
            component_id=assessment.component_id,
            evaluated=assessment.evaluated,
            state=assessment.state,
            degradation_score=assessment.degradation_score,
            completeness=item.completeness,
            dimensions=[V2HealthDimensionResponse.from_domain(d) for d in assessment.dimensions],
            reasons=[V2HealthReasonResponse.from_domain(r) for r in assessment.reasons],
            calibrations=[
                V2HealthCalibrationResponse.from_domain(c) for c in assessment.calibrations
            ],
        )


class V2ComponentHealthResponse(V2ComponentHealthSummaryResponse):
    device_id: str
    policy_version: str
    evaluated_at: UtcTimestamp
    capabilities: list[V2HealthCapabilityResponse]

    @classmethod
    def from_report(cls, report: ComponentHealthReport) -> "V2ComponentHealthResponse":
        assessment = report.component.assessment
        summary = V2ComponentHealthSummaryResponse.from_domain(report.component)
        return cls(
            **dict(summary),
            device_id=assessment.device_id,
            policy_version=assessment.policy_version,
            evaluated_at=assessment.evaluated_at,
            capabilities=[
                V2HealthCapabilityResponse.from_domain(item) for item in report.capabilities
            ],
        )


class V2DeviceHealthResponse(BaseModel):
    device_id: str
    policy_version: str
    evaluated_at: UtcTimestamp
    state: str
    degradation_score: int | None
    completeness: str
    dimensions: list[V2HealthDimensionResponse]
    reasons: list[V2HealthReasonResponse]
    components: list[V2ComponentHealthSummaryResponse]

    @classmethod
    def from_report(cls, report: DeviceHealthReport) -> "V2DeviceHealthResponse":
        assessment = report.assessment
        return cls(
            device_id=assessment.device_id,
            policy_version=assessment.policy_version,
            evaluated_at=assessment.evaluated_at,
            state=assessment.state,
            degradation_score=assessment.degradation_score,
            completeness=report.completeness,
            dimensions=[V2HealthDimensionResponse.from_domain(d) for d in assessment.dimensions],
            reasons=[V2HealthReasonResponse.from_domain(r) for r in assessment.reasons],
            components=[
                V2ComponentHealthSummaryResponse.from_domain(item) for item in report.components
            ],
        )


class V2ConnectorHealthResponse(BaseModel):
    integration_account_id: str
    policy_version: str
    evaluated_at: UtcTimestamp
    state: str
    degradation_score: int | None
    dimensions: list[V2HealthDimensionResponse]
    reasons: list[V2HealthReasonResponse]

    @classmethod
    def from_domain(cls, assessment: ConnectorHealthAssessment) -> "V2ConnectorHealthResponse":
        return cls(
            integration_account_id=assessment.integration_account_id,
            policy_version=assessment.policy_version,
            evaluated_at=assessment.evaluated_at,
            state=assessment.state,
            degradation_score=assessment.degradation_score,
            dimensions=[V2HealthDimensionResponse.from_domain(d) for d in assessment.dimensions],
            reasons=[V2HealthReasonResponse.from_domain(r) for r in assessment.reasons],
        )
