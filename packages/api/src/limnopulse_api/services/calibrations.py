from collections.abc import Callable
from datetime import datetime

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from limnopulse_api.services.components import is_valid_component_id
from limnopulse_api.services.devices_v2 import CreateOutcome, create_idempotently
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.calibrations import (
    CalibrationNotes,
    CalibrationRecord,
    CalibrationText,
)
from limnopulse_core.domain.devices_v2 import ComponentStatus, DeviceComponent, ProbeProfile
from limnopulse_core.domain.ids import new_calibration_id
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import FiniteFloat, MetricKey, TelemetryDatetime
from limnopulse_core.domain.v2_common import IdempotencyReceipt
from limnopulse_core.repositories.calibrations import CalibrationHistory, CalibrationRepository
from limnopulse_core.repositories.v2_contracts import DeviceComponentRepository

CALIBRATION_CREATE_SCOPE = "calibration-create"
CALIBRATED_METRIC_PREFIX = "water."
_TERMINAL_COMPONENT_STATUSES = frozenset({ComponentStatus.REPLACED, ComponentStatus.DECOMMISSIONED})


class CalibrationRequestInvalid(ValueError):
    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


class CalibrationCreateCommand(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    metric_key: MetricKey
    performed_at: TelemetryDatetime
    valid_until: TelemetryDatetime | None = None
    performed_by: CalibrationText
    method: CalibrationText
    reference_standard: CalibrationText | None = None
    reference_value: FiniteFloat | None = None
    before_value: FiniteFloat | None = None
    after_value: FiniteFloat | None = None
    notes: CalibrationNotes | None = None

    @field_validator("metric_key", mode="after")
    @classmethod
    def require_water_metric(cls, value: str) -> str:
        if not value.startswith(CALIBRATED_METRIC_PREFIX) or metric_definition(value) is None:
            raise ValueError("metric_key must be a water metric of the catalog")
        return value

    @model_validator(mode="after")
    def validate_validity(self) -> "CalibrationCreateCommand":
        if self.valid_until is not None and self.valid_until <= self.performed_at:
            raise ValueError("valid_until must be after performed_at")
        return self


class CalibrationService:
    def __init__(
        self,
        repository: CalibrationRepository,
        components: DeviceComponentRepository,
        *,
        clock: Callable[[], datetime] = utc_now,
        id_factory: Callable[[], str] = new_calibration_id,
    ) -> None:
        self.repository = repository
        self.components = components
        self.clock = clock
        self.id_factory = id_factory

    async def list(self, tenant_id: str, component_id: str, *, limit: int) -> CalibrationHistory:
        await self._require_component(tenant_id, component_id)
        return await self.repository.list_calibrations(tenant_id, component_id, limit=limit)

    async def create(
        self,
        tenant_id: str,
        component_id: str,
        command: CalibrationCreateCommand,
        idempotency_key: str,
        audit: AuditContext,
    ) -> CreateOutcome[CalibrationRecord]:
        async def build() -> CalibrationRecord:
            component = await self._require_component(tenant_id, component_id)
            probe = _measuring_probe(component, command.metric_key)
            device = await self.components.get_device(tenant_id, component.device_id)
            now = self.clock()
            if command.performed_at > now:
                raise CalibrationRequestInvalid(
                    "performed_at", "performed_at must not be in the future"
                )
            return CalibrationRecord(
                calibration_id=self.id_factory(),
                tenant_id=tenant_id,
                component_id=component_id,
                device_id=component.device_id,
                probe_profile_id=probe.probe_profile_id,
                recorded_at=now,
                model_profile_key=component.model_profile_key,
                firmware_version=None if device is None else device.firmware_version,
                **command.model_dump(),
            )

        async def persist(
            record: CalibrationRecord, receipt: IdempotencyReceipt
        ) -> CalibrationRecord:
            return await self.repository.create_calibration(record, receipt, audit)

        return await create_idempotently(
            self.repository,
            tenant_id=tenant_id,
            scope=CALIBRATION_CREATE_SCOPE,
            idempotency_key=idempotency_key,
            request_payload={
                "tenant_id": tenant_id,
                "component_id": component_id,
                "body": command.model_dump(mode="json"),
            },
            entity_type=CalibrationRecord,
            build=build,
            persist=persist,
            clock=self.clock,
        )

    async def _require_component(self, tenant_id: str, component_id: str) -> DeviceComponent:
        component = None
        if is_valid_component_id(component_id):
            component = await self.components.get_component(tenant_id, component_id)
        if component is None:
            raise NotFoundError("component not found")
        return component


def _measuring_probe(component: DeviceComponent, metric_key: str) -> ProbeProfile:
    if component.status in _TERMINAL_COMPONENT_STATUSES:
        raise ConflictError(f"component is {component.status}")
    probe = component.probe_profile
    if probe is None:
        raise ConflictError("component has no probe to calibrate")
    declared = probe.measurement_metric_keys
    if declared and metric_key not in declared:
        raise CalibrationRequestInvalid("metric_key", "the probe does not measure this metric")
    return probe
