import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from limnopulse_core.domain.billing import EnforcementMode, EntitlementSnapshot
from limnopulse_core.domain.entitlement_decisions import (
    SnapshotGap,
    Verdict,
    decide_ingestion,
)
from limnopulse_core.repositories.billing import EntitlementReader

logger = logging.getLogger("limnopulse.telemetry.ingest")

SNAPSHOT_READ_SECONDS = 2.0


class Admission(StrEnum):
    ADMIT = "admit"
    WOULD_DROP = "would_drop"
    DROP = "drop"
    RETRY = "retry"


@dataclass(frozen=True)
class SuspensionGate:
    entitlements: EntitlementReader
    mode: EnforcementMode
    read_seconds: float = SNAPSHOT_READ_SECONDS

    async def admission(
        self, tenant_id: str, *, received_at: datetime | None, at: datetime
    ) -> Admission:
        decision = decide_ingestion(await self._standing(tenant_id), self.mode, received_at, at)
        if decision.verdict is Verdict.DENY:
            return Admission.DROP if decision.applied else Admission.WOULD_DROP
        if decision.verdict is Verdict.RETRY and decision.applied:
            return Admission.RETRY
        return Admission.ADMIT

    async def _standing(self, tenant_id: str) -> EntitlementSnapshot | SnapshotGap:
        try:
            async with asyncio.timeout(self.read_seconds):
                snapshot = await self.entitlements.get_entitlement_snapshot(
                    tenant_id, consistent=True
                )
        except Exception as error:
            logger.warning("entitlement snapshot unreadable (%s)", type(error).__name__)
            return SnapshotGap.UNAVAILABLE
        return SnapshotGap.MISSING if snapshot is None else snapshot
