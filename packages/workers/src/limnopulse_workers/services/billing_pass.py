import asyncio
import logging
from collections.abc import Callable
from datetime import datetime

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import COUNTED_DIMENSIONS, BillingAccount
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import BilledTenantRegistry, BillingAccountRepository
from limnopulse_workers.services.billing_outcomes import (
    BillingMetrics,
    EvidenceUnavailable,
    PassResult,
    RecountResult,
    TenantOutcome,
    TenantResult,
)
from limnopulse_workers.services.billing_reconciler import TenantReconciler
from limnopulse_workers.services.billing_recount import UsageRecounter

logger = logging.getLogger("limnopulse.billing")

REGISTRY_PAGE_SIZE = 100


def failed_result(error: Exception) -> TenantResult:
    if isinstance(error, EvidenceUnavailable):
        if error.retryable:
            return TenantResult.PROVIDER_RETRYABLE
        return TenantResult.PROVIDER_REFUSED
    if isinstance(error, ConflictError):
        return TenantResult.CONFLICT
    if isinstance(error, ValueError):
        return TenantResult.INVALID_WRITE
    return TenantResult.FAILED


def last_reconciled_at(account: BillingAccount | None) -> datetime | None:
    if account is None or account.provider_customer_id is None:
        return None
    return account.reconciled_at or account.created_at


class BillingPass:
    def __init__(
        self,
        *,
        registry: BilledTenantRegistry,
        accounts: BillingAccountRepository,
        reconciler: TenantReconciler,
        recounter: UsageRecounter,
        metrics: BillingMetrics,
        clock: Callable[[], datetime],
        monotonic: Callable[[], float],
        liveness: Callable[[], None],
        budget_seconds: float,
        tenant_deadline_seconds: float,
        page_size: int = REGISTRY_PAGE_SIZE,
    ) -> None:
        self._registry = registry
        self._accounts = accounts
        self._reconciler = reconciler
        self._recounter = recounter
        self._metrics = metrics
        self._clock = clock
        self._monotonic = monotonic
        self._liveness = liveness
        self._budget_seconds = budget_seconds
        self._tenant_deadline_seconds = tenant_deadline_seconds
        self._page_size = page_size
        self._cursor: str | None = None
        self._oldest: datetime | None = None
        self._unread = 0

    async def run(self) -> PassResult:
        try:
            result = await self._run_slice()
        except Exception as error:
            logger.warning("billing pass failed (%s)", type(error).__name__)
            result = PassResult.FAILED
        self._metrics.record("billing_passes_total", result=result.value)
        return result

    async def _run_slice(self) -> PassResult:
        ends_at = self._monotonic() + self._budget_seconds
        while True:
            page = await self._registry.list_billed_tenants(
                cursor=self._cursor, limit=self._page_size
            )
            for tenant_id in page.tenant_ids:
                if self._monotonic() >= ends_at:
                    return PassResult.PARTIAL
                self._cursor = tenant_id
                self._liveness()
                await self._visit(tenant_id)
            if page.next_cursor is None:
                self._finish_round()
                return PassResult.COMPLETED

    def _finish_round(self) -> None:
        age = 0.0
        if self._oldest is not None:
            age = max((self._clock() - self._oldest).total_seconds(), 0.0)
        self._metrics.record("billing_oldest_reconciliation_age_seconds", age)
        self._metrics.record("billing_unread_accounts", self._unread)
        self._cursor = None
        self._oldest = None
        self._unread = 0

    async def _visit(self, tenant_id: str) -> None:
        outcome = await self._reconcile(tenant_id)
        self._metrics.record("billing_tenants_reconciled_total", result=outcome.result.value)
        await self._note_age(tenant_id, outcome)
        for dimension in COUNTED_DIMENSIONS:
            result = await self._recount(tenant_id, dimension)
            self._metrics.record("billing_counter_recounts_total", result=result.value)

    async def _reconcile(self, tenant_id: str) -> TenantOutcome:
        try:
            async with asyncio.timeout(self._tenant_deadline_seconds):
                return await self._reconciler.reconcile_tenant(tenant_id)
        except Exception as error:
            result = failed_result(error)
            logger.warning(
                "billing tenant not reconciled: tenant_id=%s result=%s (%s)",
                tenant_id,
                result.value,
                error.code if isinstance(error, EvidenceUnavailable) else type(error).__name__,
            )
            return TenantOutcome(result)

    async def _note_age(self, tenant_id: str, outcome: TenantOutcome) -> None:
        account = outcome.account
        if account is None and outcome.result is not TenantResult.NO_ACCOUNT:
            try:
                account = await self._accounts.get_billing_account(tenant_id)
            except Exception as error:
                self._unread += 1
                logger.warning(
                    "billing account not read: tenant_id=%s (%s)", tenant_id, type(error).__name__
                )
        reconciled_at = last_reconciled_at(account)
        if reconciled_at is not None:
            self._oldest = min(self._oldest or reconciled_at, reconciled_at)

    async def _recount(self, tenant_id: str, dimension: QuotaDimension) -> RecountResult:
        try:
            async with asyncio.timeout(self._tenant_deadline_seconds):
                return (await self._recounter.recount(tenant_id, dimension)).result
        except Exception as error:
            logger.warning(
                "billing counter not recounted: tenant_id=%s dimension=%s (%s)",
                tenant_id,
                dimension.value,
                type(error).__name__,
            )
            return RecountResult.FAILED
