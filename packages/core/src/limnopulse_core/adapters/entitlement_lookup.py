import asyncio
import logging
from collections.abc import Sequence
from typing import Protocol

from limnopulse_core.domain.billing import EnforcementMode, UsageCounter
from limnopulse_core.domain.entitlement_decisions import (
    EntitlementDecision,
    EntitlementLookup,
    SnapshotGap,
    TenantEntitlements,
    Verdict,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import (
    EntitlementReader,
    PlanVersionRepository,
    UsageCounterRepository,
)

LOOKUP_SECONDS = 2.0

_LOGGER = logging.getLogger(__name__)


class EntitlementStore(EntitlementReader, PlanVersionRepository, Protocol): ...


class QuotaStore(EntitlementStore, UsageCounterRepository, Protocol): ...


def _log_unreadable(tenant_id: str, exc: Exception) -> None:
    _LOGGER.warning("entitlements unreadable tenant=%s error=%s", tenant_id, type(exc).__name__)


async def _tenant_entitlements(
    store: EntitlementStore, tenant_id: str, *, consistent: bool
) -> EntitlementLookup:
    snapshot = await store.get_entitlement_snapshot(tenant_id, consistent=consistent)
    if snapshot is None:
        return SnapshotGap.MISSING
    plan = await store.get_plan_version(snapshot.plan_version_id)
    return SnapshotGap.UNAVAILABLE if plan is None else TenantEntitlements(snapshot, plan)


async def look_up_entitlements(
    store: EntitlementStore, tenant_id: str, *, consistent: bool = False
) -> EntitlementLookup:
    try:
        async with asyncio.timeout(LOOKUP_SECONDS):
            return await _tenant_entitlements(store, tenant_id, consistent=consistent)
    except Exception as exc:
        _log_unreadable(tenant_id, exc)
        return SnapshotGap.UNAVAILABLE


async def look_up_usage(
    store: QuotaStore, tenant_id: str, dimensions: Sequence[QuotaDimension]
) -> tuple[EntitlementLookup, dict[QuotaDimension, UsageCounter | None]]:
    try:
        async with asyncio.timeout(LOOKUP_SECONDS):
            lookup = await _tenant_entitlements(store, tenant_id, consistent=True)
            if isinstance(lookup, SnapshotGap):
                return lookup, {}
            return lookup, {
                dimension: await store.get_usage_counter(tenant_id, dimension)
                for dimension in dimensions
            }
    except Exception as exc:
        _log_unreadable(tenant_id, exc)
        return SnapshotGap.UNAVAILABLE, {}


def log_decision(tenant_id: str, mode: EnforcementMode, decision: EntitlementDecision) -> None:
    level = logging.INFO if decision.verdict is Verdict.ALLOW else logging.WARNING
    _LOGGER.log(
        level,
        "entitlement decision tenant=%s mode=%s action=%s verdict=%s applied=%s reason=%s "
        "status=%s dimension=%s",
        tenant_id,
        mode.value,
        decision.action.value,
        decision.verdict.value,
        decision.applied,
        decision.reason.value,
        decision.status,
        decision.dimension,
    )
