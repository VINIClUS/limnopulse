import asyncio
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import DeadLetterUnavailable
from limnopulse_core.domain.ingestion import (
    INGRESS_FAILURE_TABLE,
    DeadLetter,
    IngressFailureCategory,
    IngressMessageOutcome,
    IngressRecord,
    IngressRecordAction,
)
from limnopulse_core.repositories.ingestion import DeadLetterSink, TelemetryMetrics
from limnopulse_workers.services.ingest_processor import RecordDecision, RetryPolicy

logger = logging.getLogger("limnopulse.telemetry.ingest")


class PendingRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    body: str
    attempt: int = Field(ge=1)
    received_at: datetime
    due_at: datetime
    holds: int = Field(default=0, ge=0)


@dataclass(frozen=True)
class KeyedStep:
    pending: tuple[PendingRecord, ...]
    timer_at: datetime | None


class RecordProcessor(Protocol):
    retry: RetryPolicy

    async def process(self, record: IngressRecord) -> RecordDecision: ...


class KeyedRetryQueue:
    def __init__(
        self,
        *,
        processor: RecordProcessor,
        dead_letters: DeadLetterSink,
        metrics: TelemetryMetrics,
        clock: Callable[[], datetime],
        deadline_seconds: float,
    ) -> None:
        if deadline_seconds <= 0:
            raise ValueError("deadline_seconds must be positive")
        self.processor = processor
        self.dead_letters = dead_letters
        self.metrics = metrics
        self.clock = clock
        self.deadline_seconds = deadline_seconds

    async def on_record(self, pending: Sequence[PendingRecord], body: str) -> KeyedStep:
        now = self.clock()
        arrived = PendingRecord(body=body, attempt=1, received_at=now, due_at=now)
        if pending:
            queued = (*pending, arrived)
            return KeyedStep(queued, queued[0].due_at)
        return await self._drain((arrived,))

    async def on_timer(self, pending: Sequence[PendingRecord]) -> KeyedStep:
        if not pending:
            return KeyedStep((), None)
        if pending[0].due_at > self.clock():
            return KeyedStep(tuple(pending), pending[0].due_at)
        return await self._drain(tuple(pending))

    async def _drain(self, queue: tuple[PendingRecord, ...]) -> KeyedStep:
        while queue:
            head = queue[0]
            decision = await self._decide(head)
            if decision.action is IngressRecordAction.RETRY:
                retried = self._retried(head, decision)
                rest = (retried, *queue[1:])
                return KeyedStep(rest, retried.due_at)
            if decision.action is IngressRecordAction.DEAD_LETTER and not await self._dead_letter(
                head, decision.category
            ):
                held = self._held(head, decision.category)
                return KeyedStep((held, *queue[1:]), held.due_at)
            self._count(decision)
            queue = queue[1:]
        return KeyedStep((), None)

    async def _decide(self, head: PendingRecord) -> RecordDecision:
        record = IngressRecord(body=head.body, attempt=head.attempt, received_at=head.received_at)
        try:
            return await asyncio.wait_for(self.processor.process(record), self.deadline_seconds)
        except Exception as error:
            category = IngressFailureCategory.UNEXPECTED
            logger.warning(
                "ingress record not processed: category=%s (%s)",
                category.value,
                type(error).__name__,
            )
            return self.processor.retry.decision(category, head.attempt)

    def _retried(self, head: PendingRecord, decision: RecordDecision) -> PendingRecord:
        attempt = head.attempt + 1 if decision.counts_attempt else head.attempt
        delay = timedelta(seconds=decision.delay_seconds or 1)
        self._increment(
            "ingress_messages_total",
            outcome=IngressMessageOutcome.RETRY.value,
            category=decision.category.value,
        )
        return head.model_copy(update={"attempt": attempt, "due_at": self.clock() + delay})

    def _held(self, head: PendingRecord, category: IngressFailureCategory) -> PendingRecord:
        self._increment("ingress_dead_letter_write_failures_total", category=category.value)
        holds = head.holds + 1
        if holds >= self.processor.retry.max_attempts:
            raise DeadLetterUnavailable("dead letters cannot be written")
        delay = timedelta(seconds=self.processor.retry.backoff(holds))
        return head.model_copy(update={"holds": holds, "due_at": self.clock() + delay})

    async def _dead_letter(self, head: PendingRecord, category: IngressFailureCategory) -> bool:
        try:
            await self.dead_letters.put_dead_letter(
                DeadLetter(
                    body=head.body,
                    category=category,
                    attempt=head.attempt,
                    dead_lettered_at=self.clock(),
                )
            )
        except Exception as error:
            logger.warning(
                "ingress dead letter not written: category=%s (%s)",
                category.value,
                type(error).__name__,
            )
            return False
        self._increment("ingress_dead_lettered_total", category=category.value)
        return True

    def _count(self, decision: RecordDecision) -> None:
        if decision.action is IngressRecordAction.DEAD_LETTER:
            outcome = IngressMessageOutcome.PERMANENT
        else:
            outcome = INGRESS_FAILURE_TABLE[decision.category][0]
        self._increment(
            "ingress_messages_total", outcome=outcome.value, category=decision.category.value
        )

    def _increment(self, name: str, **labels: str) -> None:
        try:
            self.metrics.increment(name, 1, **labels)
        except Exception as error:
            logger.warning("ingress metric failed: metric=%s (%s)", name, type(error).__name__)


INVALID_RECORD_KEY = "_invalid"


class _KeyProbe(BaseModel):
    model_config = ConfigDict(extra="ignore")

    device_integration_id: str | None = None


def record_key(body: str) -> str:
    try:
        probe = _KeyProbe.model_validate_json(body)
    except ValueError:
        return INVALID_RECORD_KEY
    return probe.device_integration_id or INVALID_RECORD_KEY
