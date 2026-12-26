from enum import StrEnum
from itertools import product
from typing import Any

import pytest

from limnopulse_api.services.calibrations import (
    CalibrationCreateCommand,
    CalibrationRequestInvalid,
    CalibrationService,
)
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import (
    ComponentKind,
    ComponentStatus,
    DeviceComponent,
    DeviceV2,
)
from limnopulse_core.domain.v2_common import IdempotencyReceipt
from tests.support.calibration_kit import (
    AUDIT,
    TEMPERATURE,
    FakeCalibrationRepository,
    a_component,
    a_device,
)
from tests.support.health_evidence import COMPONENT, NOW, OXYGEN, SALINITY, TENANT


class Declared(StrEnum):
    NOTHING = "nothing"
    THE_METRIC = "the_metric"
    OTHER_METRICS = "other_metrics"


METRIC_KEYS = {
    Declared.NOTHING: (),
    Declared.THE_METRIC: (SALINITY, OXYGEN),
    Declared.OTHER_METRICS: (SALINITY, TEMPERATURE),
}
RECORDED = "recorded"
NOT_MEASURED = "metric_key: the probe does not measure this metric"
NO_PROBE = "component has no probe to calibrate"
REPLACED = "component is replaced"
DECOMMISSIONED = "component is decommissioned"
ELIGIBILITY = {
    ("active", "probe", "nothing"): RECORDED,
    ("active", "probe", "the_metric"): RECORDED,
    ("active", "probe", "other_metrics"): NOT_MEASURED,
    ("active", "hybrid", "nothing"): RECORDED,
    ("active", "hybrid", "the_metric"): RECORDED,
    ("active", "hybrid", "other_metrics"): NOT_MEASURED,
    ("active", "actuator", "nothing"): NO_PROBE,
    ("active", "actuator", "the_metric"): NO_PROBE,
    ("active", "actuator", "other_metrics"): NO_PROBE,
    ("replaced", "probe", "nothing"): REPLACED,
    ("replaced", "probe", "the_metric"): REPLACED,
    ("replaced", "probe", "other_metrics"): REPLACED,
    ("replaced", "hybrid", "nothing"): REPLACED,
    ("replaced", "hybrid", "the_metric"): REPLACED,
    ("replaced", "hybrid", "other_metrics"): REPLACED,
    ("replaced", "actuator", "nothing"): REPLACED,
    ("replaced", "actuator", "the_metric"): REPLACED,
    ("replaced", "actuator", "other_metrics"): REPLACED,
    ("decommissioned", "probe", "nothing"): DECOMMISSIONED,
    ("decommissioned", "probe", "the_metric"): DECOMMISSIONED,
    ("decommissioned", "probe", "other_metrics"): DECOMMISSIONED,
    ("decommissioned", "hybrid", "nothing"): DECOMMISSIONED,
    ("decommissioned", "hybrid", "the_metric"): DECOMMISSIONED,
    ("decommissioned", "hybrid", "other_metrics"): DECOMMISSIONED,
    ("decommissioned", "actuator", "nothing"): DECOMMISSIONED,
    ("decommissioned", "actuator", "the_metric"): DECOMMISSIONED,
    ("decommissioned", "actuator", "other_metrics"): DECOMMISSIONED,
}


class PermissiveRepository(FakeCalibrationRepository):
    async def create_calibration(
        self, record: CalibrationRecord, receipt: IdempotencyReceipt, audit: AuditContext
    ) -> CalibrationRecord:
        self.records.append(record)
        return record


class OneComponent:
    def __init__(self, component: DeviceComponent) -> None:
        self.component = component

    async def get_component(self, tenant_id: str, component_id: str) -> DeviceComponent:
        return self.component

    async def get_device(self, tenant_id: str, device_id: str) -> DeviceV2:
        return a_device()


async def outcome(component: DeviceComponent) -> tuple[str, int]:
    repository = PermissiveRepository()
    components: Any = OneComponent(component)
    service = CalibrationService(repository, components, clock=lambda: NOW)
    command = CalibrationCreateCommand(
        metric_key=OXYGEN, performed_at=NOW, performed_by="operator", method="two-point"
    )
    try:
        await service.create(TENANT, COMPONENT, command, "calibration-key-1", AUDIT)
    except CalibrationRequestInvalid as refusal:
        return f"{refusal.field}: {refusal}", len(repository.records)
    except ConflictError as refusal:
        return str(refusal), len(repository.records)
    return RECORDED, len(repository.records)


def test_the_table_covers_every_combination() -> None:
    assert set(ELIGIBILITY) == set(product(ComponentStatus, ComponentKind, Declared))


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "kind", "declared"), ELIGIBILITY)
async def test_only_a_live_probe_that_measures_the_metric_is_calibrated(
    status: str, kind: str, declared: str
) -> None:
    component = a_component(
        kind=ComponentKind(kind),
        status=ComponentStatus(status),
        metric_keys=METRIC_KEYS[Declared(declared)],
    )
    expected = ELIGIBILITY[status, kind, declared]

    assert await outcome(component) == (expected, int(expected == RECORDED))
