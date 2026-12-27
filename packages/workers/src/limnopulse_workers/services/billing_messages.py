import logging
import random as _random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum

from botocore.exceptions import BotoCoreError, ClientError

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.backoff import full_jitter_backoff_seconds
from limnopulse_core.domain.billing import ExternalProviderEventReceipt, ProviderEventStatus
from limnopulse_core.domain.billing_events import BillingEvent, parse_billing_event
from limnopulse_core.domain.work_queue import PERMANENT_VISIBILITY_SECONDS, WorkQueueMessage
from limnopulse_core.repositories.billing import (
    ProviderCustomerDirectory,
    ProviderEventReceiptRepository,
)
from limnopulse_workers.services.billing_outcomes import (
    BillingMetrics,
    EventCategory,
    EvidenceUnavailable,
    TenantResult,
)
from limnopulse_workers.services.billing_reconciler import TenantReconciler

logger = logging.getLogger("limnopulse.billing")

RECEIPT_RETENTION = timedelta(days=90)
INCONSISTENT_RESULTS = {
    TenantResult.NO_ACCOUNT: "account_missing",
    TenantResult.SUBSCRIPTION_MISSING: "recorded_subscription_missing",
}


class MessageAction(StrEnum):
    DELETE = "delete"
    RETRY = "retry"
    PARK = "park"


@dataclass(frozen=True, slots=True)
class MessageDecision:
    action: MessageAction
    category: EventCategory
    seconds: int = 0


@dataclass(frozen=True, slots=True)
class RetrySchedule:
    base: int = 30
    cap: int = 900
    random: Callable[[], float] = field(default=_random.random)

    def retry(self, category: EventCategory, receive_count: int) -> MessageDecision:
        seconds = full_jitter_backoff_seconds(
            receive_count, base=self.base, cap=self.cap, random=self.random
        )
        return MessageDecision(MessageAction.RETRY, category, seconds)


def park(category: EventCategory) -> MessageDecision:
    return MessageDecision(MessageAction.PARK, category, PERMANENT_VISIBILITY_SECONDS)


def delete(category: EventCategory) -> MessageDecision:
    return MessageDecision(MessageAction.DELETE, category)


class BillingEventProcessor:
    def __init__(
        self,
        *,
        receipts: ProviderEventReceiptRepository,
        customers: ProviderCustomerDirectory,
        reconciler: TenantReconciler,
        provider_key: str,
        livemode: bool,
        retry: RetrySchedule,
        metrics: BillingMetrics,
        clock: Callable[[], datetime],
    ) -> None:
        self._receipts = receipts
        self._customers = customers
        self._reconciler = reconciler
        self._provider_key = provider_key
        self._livemode = livemode
        self.retry = retry
        self._metrics = metrics
        self._clock = clock

    async def process(self, message: WorkQueueMessage) -> MessageDecision:
        decision = await self._decide(message)
        self._metrics.record("billing_events_total", category=decision.category.value)
        return decision

    def abandon(self, receive_count: int) -> MessageDecision:
        self._metrics.record("billing_events_total", category=EventCategory.UNEXPECTED.value)
        return self.retry.retry(EventCategory.UNEXPECTED, receive_count)

    async def _decide(self, message: WorkQueueMessage) -> MessageDecision:
        try:
            event = parse_billing_event(message.body)
        except ValueError:
            return park(EventCategory.INVALID)
        if event.livemode is not self._livemode:
            return park(EventCategory.WRONG_MODE)
        try:
            return await self._handle(event, message.receive_count)
        except ConflictError:
            category = EventCategory.CONFLICT
        except (BotoCoreError, ClientError):
            category = EventCategory.STORE_UNAVAILABLE
        except ValueError as error:
            logger.error("billing event led to an invalid write (%s)", type(error).__name__)
            return park(EventCategory.INVALID_WRITE)
        except Exception as error:
            logger.warning("billing event failed unexpectedly (%s)", type(error).__name__)
            category = EventCategory.UNEXPECTED
        return self.retry.retry(category, message.receive_count)

    async def _handle(self, event: BillingEvent, receive_count: int) -> MessageDecision:
        receipt = await self._receive(event)
        if receipt.status is ProviderEventStatus.PROCESSED:
            return delete(EventCategory.ALREADY_PROCESSED)
        if event.customer_id is None:
            return await self._fail(receipt, "customer_missing", EventCategory.UNMAPPED)
        tenant_id = await self._customers.find_customer_tenant(
            self._provider_key, event.customer_id
        )
        if tenant_id is None:
            return await self._fail(receipt, "unknown_customer", EventCategory.UNMAPPED)
        receipt = receipt.model_copy(update={"tenant_id": tenant_id})
        try:
            outcome = await self._reconciler.reconcile_tenant(tenant_id, event.event_id)
        except EvidenceUnavailable as failure:
            if failure.retryable:
                return self.retry.retry(EventCategory.PROVIDER_UNAVAILABLE, receive_count)
            return await self._fail(receipt, failure.code, EventCategory.PROVIDER_REFUSED)
        if outcome.result is TenantResult.SUPERSEDED:
            return self.retry.retry(EventCategory.CONFLICT, receive_count)
        code = INCONSISTENT_RESULTS.get(outcome.result)
        if code is not None or outcome.account is None:
            return await self._fail(receipt, code or "account_missing", EventCategory.INCONSISTENT)
        await self._settle(
            receipt.model_copy(
                update={
                    "status": ProviderEventStatus.PROCESSED,
                    "reconciliation_version": outcome.account.version,
                    "error_code": None,
                }
            )
        )
        return delete(EventCategory.PROCESSED)

    async def _receive(self, event: BillingEvent) -> ExternalProviderEventReceipt:
        at = self._clock()
        receipt = ExternalProviderEventReceipt(
            provider=self._provider_key,
            event_id=event.event_id,
            event_type=event.event_type,
            provider_customer_id=event.customer_id,
            provider_subscription_id=event.subscription_id,
            status=ProviderEventStatus.RECEIVED,
            received_at=at,
            expires_at=at + RECEIPT_RETENTION,
        )
        if await self._receipts.record_event_receipt(receipt):
            return receipt
        stored = await self._receipts.get_event_receipt(self._provider_key, event.event_id)
        if stored is None:
            raise ConflictError("the receipt expired while it was read")
        return stored

    async def _fail(
        self, receipt: ExternalProviderEventReceipt, code: str, category: EventCategory
    ) -> MessageDecision:
        logger.warning("billing event not applied: event_id=%s code=%s", receipt.event_id, code)
        await self._settle(
            receipt.model_copy(update={"status": ProviderEventStatus.FAILED, "error_code": code})
        )
        return delete(category)

    async def _settle(self, receipt: ExternalProviderEventReceipt) -> None:
        try:
            await self._receipts.settle_event_receipt(receipt)
        except ConflictError:
            stored = await self._receipts.get_event_receipt(receipt.provider, receipt.event_id)
            if stored is None or stored.status is not ProviderEventStatus.PROCESSED:
                raise
