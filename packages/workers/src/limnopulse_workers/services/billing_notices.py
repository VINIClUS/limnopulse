import logging
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from limnopulse_core.domain.billing import BillingAccount
from limnopulse_core.domain.billing_notices import (
    BillingNoticeIntent,
    DueNotice,
    NoticeStep,
    due_notice,
    next_intent,
)
from limnopulse_workers.services.billing_outcomes import BillingMetrics

logger = logging.getLogger("limnopulse.billing")

NOTICE_METRIC = "billing_notices_total"


class NoticeResult(StrEnum):
    WRITTEN = "written"
    WAITING = "waiting"
    UNDELIVERED = "undelivered"
    NO_MEMBER = "no_member"
    CANCELLED = "cancelled"
    AUDITED = "audited"


@dataclass(frozen=True, slots=True)
class StoredIntent:
    intent: BillingNoticeIntent
    expanded: bool


@dataclass(frozen=True, slots=True)
class NoticeHandoff:
    accepted_at: datetime | None
    settled: bool


class NoticeOutbox(Protocol):
    async def list_intents(self, tenant_id: str) -> tuple[StoredIntent, ...]: ...

    async def read_handoff(self, stored: StoredIntent) -> NoticeHandoff: ...

    async def has_active_member(self, tenant_id: str) -> bool: ...

    async def write_intent(self, intent: BillingNoticeIntent, *, account_version: int) -> bool: ...

    async def cancel_intent(
        self, intent: BillingNoticeIntent, at: datetime, *, account_version: int
    ) -> None: ...


class BillingNotices(Protocol):
    async def withdraw(self, account: BillingAccount, at: datetime) -> None: ...

    async def announce(
        self, account: BillingAccount, at: datetime, *, facts_are_current: bool
    ) -> datetime | None: ...


class AuditedNotices:
    def __init__(self, outbox: NoticeOutbox, metrics: BillingMetrics) -> None:
        self._outbox = outbox
        self._metrics = metrics

    async def withdraw(self, account: BillingAccount, at: datetime) -> None:
        stored = await self._outbox.list_intents(account.tenant_id)
        await _cancel_others(self._outbox, self._metrics, account, stored, None, at)

    async def announce(
        self, account: BillingAccount, at: datetime, *, facts_are_current: bool
    ) -> datetime | None:
        await self.withdraw(account, at)
        notice = due_notice(account.facts, at) if facts_are_current else None
        if notice is not None:
            _record(self._metrics, notice.step, NoticeResult.AUDITED)
            logger.info(
                "billing notice not sent in audit mode: tenant_id=%s step=%s effective_at=%s",
                account.tenant_id,
                notice.step.value,
                notice.effective_at.isoformat(),
            )
        return None


class RelayedNotices:
    def __init__(self, outbox: NoticeOutbox, metrics: BillingMetrics) -> None:
        self._outbox = outbox
        self._metrics = metrics

    async def withdraw(self, account: BillingAccount, at: datetime) -> None:
        return None

    async def announce(
        self, account: BillingAccount, at: datetime, *, facts_are_current: bool
    ) -> datetime | None:
        notice = due_notice(account.facts, at)
        stored = await self._outbox.list_intents(account.tenant_id)
        await _cancel_others(self._outbox, self._metrics, account, stored, notice, at)
        if not facts_are_current:
            return None
        recorded = account.facts.notice_at is not None
        if notice is None or (notice.step is NoticeStep.STOP_DUE and recorded):
            return None
        rounds = [found for found in stored if found.intent.announces(notice)]
        latest = max(rounds, key=lambda found: found.intent.round, default=None)
        if latest is not None and latest.intent.cancelled_at is None:
            handoff = await self._outbox.read_handoff(latest)
            if handoff.accepted_at is not None:
                if notice.step is not NoticeStep.STOP_DUE:
                    return None
                return max(handoff.accepted_at, latest.intent.created_at)
            if not handoff.settled and latest.intent.may_be_sent(at):
                _record(self._metrics, notice.step, NoticeResult.WAITING)
                return None
            _record(self._metrics, notice.step, NoticeResult.UNDELIVERED)
            _warn(account, notice, NoticeResult.UNDELIVERED)
        await self._write(account, notice, None if latest is None else latest.intent, at)
        return None

    async def _write(
        self,
        account: BillingAccount,
        notice: DueNotice,
        latest: BillingNoticeIntent | None,
        at: datetime,
    ) -> None:
        if not await self._outbox.has_active_member(account.tenant_id):
            _record(self._metrics, notice.step, NoticeResult.NO_MEMBER)
            _warn(account, notice, NoticeResult.NO_MEMBER)
            return
        intent = next_intent(account.tenant_id, notice, latest, at)
        if await self._outbox.write_intent(intent, account_version=account.version):
            _record(self._metrics, notice.step, NoticeResult.WRITTEN)


async def _cancel_others(
    outbox: NoticeOutbox,
    metrics: BillingMetrics,
    account: BillingAccount,
    stored: tuple[StoredIntent, ...],
    notice: DueNotice | None,
    at: datetime,
) -> None:
    for found in stored:
        intent = found.intent
        if intent.may_be_sent(at) and (notice is None or not intent.announces(notice)):
            await outbox.cancel_intent(intent, at, account_version=account.version)
            _record(metrics, intent.step, NoticeResult.CANCELLED)


def _record(metrics: BillingMetrics, step: NoticeStep, result: NoticeResult) -> None:
    metrics.record(NOTICE_METRIC, step=step.value, result=result.value)


def _warn(account: BillingAccount, notice: DueNotice, result: NoticeResult) -> None:
    logger.warning(
        "billing notice reached nobody: tenant_id=%s step=%s result=%s",
        account.tenant_id,
        notice.step.value,
        result.value,
    )
