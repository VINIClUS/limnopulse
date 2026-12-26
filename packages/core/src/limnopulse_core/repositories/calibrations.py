from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.v2_common import IdempotencyReceipt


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


@runtime_checkable
class CalibrationRepository(CalibrationReader, Protocol):
    async def get_idempotency_replay(
        self, tenant_id: str, scope: str, key_hash: str, request_hash: str
    ) -> str | None: ...

    async def create_calibration(
        self, record: CalibrationRecord, receipt: IdempotencyReceipt, audit: AuditContext
    ) -> CalibrationRecord: ...
