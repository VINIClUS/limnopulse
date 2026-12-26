from collections.abc import Iterable
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from limnopulse_core.domain.telemetry_v2 import (
    ComponentId,
    FiniteFloat,
    MetricKey,
    ProbeId,
    TelemetryDatetime,
    canonical_id_validator,
    require_telemetry_time,
)
from limnopulse_core.domain.v2_common import DeviceId, SafeId

DEFAULT_CALIBRATION_VALIDITY = timedelta(days=90)
MAX_DECLARED_METRIC_KEY_LENGTH = 128


def _require_visible_text(value: str) -> str:
    if not value.strip():
        raise ValueError("value must not be blank")
    return value


DeclaredMetricKey = Annotated[str, Field(min_length=1, max_length=MAX_DECLARED_METRIC_KEY_LENGTH)]
CalibrationId = Annotated[str, canonical_id_validator("cal")]
CalibrationText = Annotated[
    str, Field(min_length=1, max_length=256), AfterValidator(_require_visible_text)
]
CalibrationNotes = Annotated[
    str, Field(min_length=1, max_length=2000), AfterValidator(_require_visible_text)
]


class CalibrationSource(StrEnum):
    MANUAL = "manual"


class CalibrationStatus(StrEnum):
    UNKNOWN = "unknown"
    CURRENT = "current"
    OVERDUE = "overdue"


class CalibrationValidityBasis(StrEnum):
    DECLARED = "declared"
    POLICY_DEFAULT = "policy_default"


class CalibrationEvidenceLabel(StrEnum):
    OPERATOR_RECORDED = "operator_recorded"
    NO_CURRENT_EVIDENCE = "no_current_evidence"


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class CalibrationRecord(_Frozen):
    calibration_id: CalibrationId
    tenant_id: SafeId
    component_id: ComponentId
    device_id: DeviceId
    probe_profile_id: ProbeId
    metric_key: MetricKey
    performed_at: TelemetryDatetime
    recorded_at: TelemetryDatetime
    valid_until: TelemetryDatetime | None = None
    performed_by: CalibrationText
    method: CalibrationText
    reference_standard: CalibrationText | None = None
    reference_value: FiniteFloat | None = None
    before_value: FiniteFloat | None = None
    after_value: FiniteFloat | None = None
    notes: CalibrationNotes | None = None
    source: Literal[CalibrationSource.MANUAL] = CalibrationSource.MANUAL
    model_profile_key: str | None = None
    firmware_version: str | None = None

    @model_validator(mode="after")
    def validate_instants(self) -> "CalibrationRecord":
        if self.recorded_at < self.performed_at:
            raise ValueError("recorded_at must not be before performed_at")
        if self.valid_until is not None and self.valid_until <= self.performed_at:
            raise ValueError("valid_until must be after performed_at")
        return self


class CalibrationAssessment(_Frozen):
    metric_key: DeclaredMetricKey
    status: CalibrationStatus
    evidence: CalibrationEvidenceLabel
    calibration_id: CalibrationId | None = None
    performed_at: TelemetryDatetime | None = None
    valid_until: TelemetryDatetime | None = None
    validity_basis: CalibrationValidityBasis | None = None


def assess_calibration(
    records: Iterable[CalibrationRecord],
    *,
    metric_key: str,
    evaluated_at: datetime,
    default_validity: timedelta = DEFAULT_CALIBRATION_VALIDITY,
) -> CalibrationAssessment:
    now = require_telemetry_time(evaluated_at)
    performed = [
        record
        for record in records
        if record.metric_key == metric_key and record.performed_at <= now
    ]
    if not performed:
        return CalibrationAssessment(
            metric_key=metric_key,
            status=CalibrationStatus.UNKNOWN,
            evidence=CalibrationEvidenceLabel.NO_CURRENT_EVIDENCE,
        )
    latest = max(
        performed,
        key=lambda record: (record.performed_at, record.recorded_at, record.calibration_id),
    )
    declared = latest.valid_until is not None
    valid_until = latest.valid_until or latest.performed_at + default_validity
    current = now < valid_until
    return CalibrationAssessment(
        metric_key=metric_key,
        status=CalibrationStatus.CURRENT if current else CalibrationStatus.OVERDUE,
        evidence=(
            CalibrationEvidenceLabel.OPERATOR_RECORDED
            if current
            else CalibrationEvidenceLabel.NO_CURRENT_EVIDENCE
        ),
        calibration_id=latest.calibration_id,
        performed_at=latest.performed_at,
        valid_until=valid_until,
        validity_basis=(
            CalibrationValidityBasis.DECLARED
            if declared
            else CalibrationValidityBasis.POLICY_DEFAULT
        ),
    )
