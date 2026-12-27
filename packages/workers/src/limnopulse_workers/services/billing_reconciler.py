import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Protocol

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingAccount,
    EntitlementSnapshot,
    ProviderEvidence,
    effective_status,
    notice_is_due,
    project_snapshot,
    reconcile,
    record_notice,
    stop_schedule,
)
from limnopulse_core.domain.billing_audit import (
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.repositories.billing import BillingAccountRepository
from limnopulse_workers.services.billing_outcomes import (
    BillingMetrics,
    EvidenceExpired,
    TenantOutcome,
    TenantResult,
    evidence_failure,
)
from limnopulse_workers.services.billing_recount import AuditOrigin

logger = logging.getLogger("limnopulse.billing")

EVIDENCE_MAX_AGE = timedelta(minutes=5)
SAVE_ALLOWANCE = timedelta(minutes=1)
SAVE_TIMEOUT_SECONDS = 30.0
EVIDENCE_TIMEOUT_SECONDS = 60.0
RECONCILE_ATTEMPTS = 4
MAX_AUDITED_INVOICES = 16


class EvidenceSource(Protocol):
    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence: ...


@dataclass(frozen=True, slots=True)
class StopNotice:
    tenant_id: str
    stop_due_at: datetime
    earliest_stop_at: datetime


class StopNotices(Protocol):
    async def issue_stop_notice(self, notice: StopNotice) -> bool: ...


class NoStopNotices:
    async def issue_stop_notice(self, notice: StopNotice) -> bool:
        logger.info(
            "billing stop waits for a notice: tenant_id=%s due_at=%s earliest_stop_at=%s",
            notice.tenant_id,
            notice.stop_due_at.isoformat(),
            notice.earliest_stop_at.isoformat(),
        )
        return False


@dataclass(frozen=True, slots=True)
class AccountTransition:
    action: str
    before: str
    after: str


def account_transition(
    before: BillingAccount, after: BillingAccount, at: datetime
) -> AccountTransition | None:
    old = effective_status(before.facts, before.updated_at)
    new = effective_status(after.facts, max(at, before.updated_at))
    if after.facts.stopped_at not in (None, before.facts.stopped_at):
        action = "billing.stop_recorded"
    elif after.facts.stopped_at is None and before.facts.stopped_at is not None:
        action = "billing.stop_cleared"
    elif old is not new:
        action = "billing.status_changed"
    elif before.plan_version_id != after.plan_version_id:
        return AccountTransition(
            "billing.plan_changed", before.plan_version_id, after.plan_version_id
        )
    elif (before.facts, before.provider_subscription_id, before.provider_price_id) != (
        after.facts,
        after.provider_subscription_id,
        after.provider_price_id,
    ):
        action = "billing.facts_changed"
    else:
        return None
    return AccountTransition(action, old.value, new.value)


def evidence_is_fresh(evidence: ProviderEvidence | None, at: datetime) -> bool:
    return evidence is None or at - evidence.retrieved_at <= EVIDENCE_MAX_AGE - SAVE_ALLOWANCE


def _discard(retrieval: asyncio.Task[ProviderEvidence]) -> None:
    if not retrieval.cancelled():
        retrieval.exception()


async def retrieved_in_time(provider: EvidenceSource, customer: str) -> ProviderEvidence:
    retrieval = asyncio.create_task(_retrieve(provider, customer))
    try:
        await asyncio.wait({retrieval}, timeout=EVIDENCE_TIMEOUT_SECONDS)
        if not retrieval.done():
            raise TimeoutError("the provider evidence took too long")
        return retrieval.result()
    finally:
        if not retrieval.done():
            retrieval.add_done_callback(_discard)
            retrieval.cancel()


async def _retrieve(provider: EvidenceSource, customer: str) -> ProviderEvidence:
    return await provider.retrieve_evidence(customer)


def audited_objects(
    account: BillingAccount, evidence: ProviderEvidence | None, event_id: str | None
) -> tuple[str, ...]:
    named = (event_id, account.provider_customer_id, account.provider_subscription_id)
    unpaid = [
        invoice.invoice_id
        for subscription in (() if evidence is None else evidence.subscriptions)
        if subscription.subscription_id == account.provider_subscription_id
        for invoice in subscription.invoices
        if evidence is not None and invoice.unpaid(evidence.retrieved_at, owing=True)
    ]
    return (*(name for name in named if name is not None), *unpaid[:MAX_AUDITED_INVOICES])


class TenantReconciler:
    def __init__(
        self,
        store: BillingAccountRepository,
        provider: EvidenceSource | None,
        notices: StopNotices,
        *,
        origin: AuditOrigin,
        metrics: BillingMetrics,
        clock: Callable[[], datetime],
    ) -> None:
        self._store = store
        self._provider = provider
        self._notices = notices
        self._origin = origin
        self._metrics = metrics
        self._clock = clock

    async def reconcile_tenant(self, tenant_id: str, event_id: str | None = None) -> TenantOutcome:
        failure: ConflictError | EvidenceExpired = EvidenceExpired("no evidence was fresh")
        for _ in range(RECONCILE_ATTEMPTS):
            try:
                return await self._attempt(tenant_id, event_id)
            except (ConflictError, EvidenceExpired) as error:
                failure = error
        raise failure

    async def _attempt(self, tenant_id: str, event_id: str | None) -> TenantOutcome:
        account = await self._store.get_billing_account(tenant_id)
        if account is None:
            return TenantOutcome(TenantResult.NO_ACCOUNT)
        snapshot = await self._store.get_entitlement_snapshot(tenant_id, consistent=True)
        evidence = await self._evidence(account)
        at = self._clock()
        if not evidence_is_fresh(evidence, at):
            raise EvidenceExpired("the evidence is too old to be written")
        reconciled = reconcile(account, evidence, at)
        if evidence is not None and reconciled is account:
            return self._ignored(account, evidence)
        transition = account_transition(account, reconciled, at)
        if evidence is None and transition is None:
            outcome = TenantOutcome(TenantResult.UNCHANGED, account)
        else:
            if reconciled is account:
                reconciled = account.model_copy(update={"updated_at": at})
            snapshot = project_snapshot(reconciled, snapshot, at)
            named = audited_objects(reconciled, evidence, event_id)
            audit = None if transition is None else self._audit(tenant_id, transition, named, at)
            saved = await self._save(reconciled, snapshot, account.version, audit)
            self._count_stop(transition, saved)
            outcome = TenantOutcome(TenantResult.SAVED, saved)
        if evidence is None and account.provider_customer_id is not None:
            return outcome
        return await self._announce_stop(outcome, snapshot)

    async def _evidence(self, account: BillingAccount) -> ProviderEvidence | None:
        customer = account.provider_customer_id
        if customer is None or self._provider is None:
            return None
        try:
            evidence = await retrieved_in_time(self._provider, customer)
        except Exception as error:
            failure = evidence_failure(error)
            if failure is None:
                raise
            self._metrics.record(
                "billing_provider_errors_total",
                code=failure.code,
                retryable="true" if failure.retryable else "false",
            )
            if not failure.retryable:
                logger.error(
                    "billing tenant needs an operator: tenant_id=%s code=%s",
                    account.tenant_id,
                    failure.code,
                )
            raise failure from error
        if evidence.live_paid_subscriptions > 1:
            self._metrics.record("billing_duplicate_subscriptions_total")
            logger.warning(
                "billing tenant has several live subscriptions: tenant_id=%s count=%d",
                account.tenant_id,
                evidence.live_paid_subscriptions,
            )
        return evidence

    def _ignored(self, account: BillingAccount, evidence: ProviderEvidence) -> TenantOutcome:
        superseded = (
            account.reconciled_at is not None and evidence.retrieved_at < account.reconciled_at
        )
        result = TenantResult.SUPERSEDED if superseded else TenantResult.SUBSCRIPTION_MISSING
        return TenantOutcome(result, account)

    async def _announce_stop(
        self, outcome: TenantOutcome, snapshot: EntitlementSnapshot | None
    ) -> TenantOutcome:
        account, at = outcome.account, self._clock()
        if account is None or not notice_is_due(account.facts, at):
            return outcome
        schedule = stop_schedule(account.facts)
        if schedule is None:
            return outcome
        notice = StopNotice(
            tenant_id=account.tenant_id,
            stop_due_at=schedule.due_at,
            earliest_stop_at=max(schedule.due_at, at + LAUNCH_PERIODS.notice),
        )
        if not await self._notices.issue_stop_notice(notice):
            return outcome
        issued_at = self._clock()
        status = effective_status(account.facts, issued_at)
        noticed = record_notice(account, issued_at)
        transition = AccountTransition("billing.notice_recorded", status.value, status.value)
        named = audited_objects(noticed, None, None)
        saved = await self._save(
            noticed,
            project_snapshot(noticed, snapshot, issued_at),
            account.version,
            self._audit(account.tenant_id, transition, named, issued_at),
        )
        return replace(outcome, result=TenantResult.SAVED, account=saved)

    async def _save(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        expected_version: int,
        audit: BillingAuditEvent | None,
    ) -> BillingAccount:
        async with asyncio.timeout(SAVE_TIMEOUT_SECONDS):
            return await self._store.save_billing_account(
                account, snapshot, expected_version=expected_version, audit=audit
            )

    def _count_stop(self, transition: AccountTransition | None, saved: BillingAccount) -> None:
        kind = saved.facts.stop_kind
        if (
            transition is not None
            and transition.action == "billing.stop_recorded"
            and kind is not None
        ):
            self._metrics.record("billing_stops_recorded_total", kind=kind.value)

    def _audit(
        self, tenant_id: str, transition: AccountTransition, named: tuple[str, ...], at: datetime
    ) -> BillingAuditEvent:
        return BillingAuditEvent(
            event_id=new_billing_audit_event_id(),
            tenant_id=tenant_id,
            actor_type=self._origin.actor_type,
            actor_id=self._origin.actor_id,
            action=transition.action,
            source=self._origin.source,
            resource_type=BillingAuditResource.ACCOUNT,
            resource_id=tenant_id,
            before_status=transition.before,
            after_status=transition.after,
            provider_evidence=named,
            occurred_at=at,
        )
