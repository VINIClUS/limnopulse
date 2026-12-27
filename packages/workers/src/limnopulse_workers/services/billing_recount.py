import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from limnopulse_core.adapters.dynamodb_billing import UsageMeasurement
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import UsageCounter
from limnopulse_core.domain.billing_audit import (
    AUDIT_COUNT_PATTERN,
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.services.billing_outcomes import RecountResult

RECOUNT_ATTEMPTS = 3


class UsageStore(Protocol):
    async def measure_usage(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> UsageMeasurement: ...

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> UsageCounter: ...


@dataclass(frozen=True, slots=True)
class AuditOrigin:
    actor_type: BillingAuditActor
    actor_id: str
    source: str


@dataclass(frozen=True, slots=True)
class Recount:
    result: RecountResult
    counted: int
    used: int | None


def audit_count(count: int | None) -> str | None:
    if count is None or re.fullmatch(AUDIT_COUNT_PATTERN, str(count)) is None:
        return None
    return str(count)


def compare_usage(measured: UsageMeasurement) -> Recount:
    counter = measured.counter
    used = None if counter is None else counter.used
    if counter is None or not counter.initialized:
        result = RecountResult.INITIALIZED
    elif counter.used != measured.counted:
        result = RecountResult.REPAIRED
    else:
        result = RecountResult.UNCHANGED
    return Recount(result, measured.counted, used)


class UsageRecounter:
    def __init__(
        self, store: UsageStore, *, origin: AuditOrigin, clock: Callable[[], datetime]
    ) -> None:
        self._store = store
        self._origin = origin
        self._clock = clock

    async def recount(self, tenant_id: str, dimension: QuotaDimension) -> Recount:
        for _ in range(RECOUNT_ATTEMPTS):
            measured = await self._store.measure_usage(tenant_id, dimension)
            found = compare_usage(measured)
            if found.result is RecountResult.UNCHANGED:
                return found
            try:
                await self._store.save_recount(
                    tenant_id,
                    dimension,
                    read_version=measured.read_version,
                    counted=measured.counted,
                    audit=self._audit(tenant_id, dimension, found),
                )
            except ConflictError:
                continue
            return found
        return Recount(RecountResult.CONFLICT, found.counted, found.used)

    def _audit(
        self, tenant_id: str, dimension: QuotaDimension, found: Recount
    ) -> BillingAuditEvent:
        return BillingAuditEvent(
            event_id=new_billing_audit_event_id(),
            tenant_id=tenant_id,
            actor_type=self._origin.actor_type,
            actor_id=self._origin.actor_id,
            action=f"usage.counter_{found.result.value}",
            source=self._origin.source,
            resource_type=BillingAuditResource.USAGE_COUNTER,
            resource_id=dimension.value,
            before_status=audit_count(found.used),
            after_status=audit_count(found.counted),
            occurred_at=self._clock(),
        )
