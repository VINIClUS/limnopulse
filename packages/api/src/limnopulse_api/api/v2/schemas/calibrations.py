from pydantic import BaseModel

from limnopulse_api.api.v2.schemas.common import UtcTimestamp
from limnopulse_api.services.calibrations import CalibrationCreateCommand
from limnopulse_core.domain.calibrations import CalibrationRecord, CalibrationSource
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.repositories.calibrations import CalibrationHistory


class V2CalibrationCreateRequest(CalibrationCreateCommand):
    pass


class V2CalibrationResponse(BaseModel):
    calibration_id: str
    tenant_id: str
    component_id: str
    device_id: str
    probe_profile_id: str
    metric_key: str
    canonical_unit: str
    performed_at: UtcTimestamp
    recorded_at: UtcTimestamp
    valid_until: UtcTimestamp | None = None
    performed_by: str
    method: str
    reference_standard: str | None = None
    reference_value: float | None = None
    before_value: float | None = None
    after_value: float | None = None
    notes: str | None = None
    source: CalibrationSource
    model_profile_key: str | None = None
    firmware_version: str | None = None

    @classmethod
    def from_domain(cls, record: CalibrationRecord) -> "V2CalibrationResponse":
        definition = metric_definition(record.metric_key)
        if definition is None:
            raise ValueError(f"metric is not in the catalog: {record.metric_key}")
        return cls(canonical_unit=definition.canonical_unit, **record.model_dump())


class V2CalibrationListResponse(BaseModel):
    items: list[V2CalibrationResponse]
    truncated: bool

    @classmethod
    def from_history(cls, history: CalibrationHistory) -> "V2CalibrationListResponse":
        return cls(
            items=[V2CalibrationResponse.from_domain(record) for record in history.records],
            truncated=history.truncated,
        )
