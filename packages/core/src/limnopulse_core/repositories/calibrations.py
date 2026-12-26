from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from limnopulse_core.domain.calibrations import CalibrationRecord


@dataclass(frozen=True)
class CalibrationHistory:
    records: tuple[CalibrationRecord, ...]
    truncated: bool


@runtime_checkable
class CalibrationReader(Protocol):
    async def list_calibrations(
        self, tenant_id: str, component_id: str, *, limit: int
    ) -> CalibrationHistory: ...

    async def latest_calibrations(
        self, tenant_id: str, component_id: str
    ) -> tuple[CalibrationRecord, ...]: ...
