import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

from limnopulse_core.domain.ingestion import MAX_VISIBILITY_SECONDS, IngressQueueMessage
from limnopulse_workers.services.provisioning_messages import (
    MessageAction,
    MessageCategory,
    MessageDecision,
    RetrySchedule,
)

logger = logging.getLogger("limnopulse.provisioning")

POLL_GRACE_SECONDS = 5.0
RECEIVE_ERROR_PAUSE_SECONDS = 0.5


def no_liveness() -> None:
    return None


class ProvisioningConsumer(Protocol):
    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[IngressQueueMessage]: ...

    async def delete(self, message: IngressQueueMessage) -> None: ...

    async def change_visibility(self, message: IngressQueueMessage, seconds: int) -> None: ...

    async def heartbeat(self, message: IngressQueueMessage, seconds: int) -> None: ...


class ProvisioningProcessor(Protocol):
    @property
    def retry(self) -> RetrySchedule: ...

    async def process(self, message: IngressQueueMessage) -> MessageDecision: ...


@dataclass(frozen=True, slots=True)
class ProvisioningLane:
    name: str
    consumer: ProvisioningConsumer
    processor: ProvisioningProcessor


@dataclass(frozen=True, slots=True)
class ProvisioningLoopConfig:
    max_messages: int = 4
    wait_seconds: int = 20
    visibility_seconds: int = 120
    processing_deadline_seconds: float = 90.0
    drain_seconds: float = 30.0
    reconcile_interval_seconds: float = 3_600.0
    reconcile_deadline_seconds: float = 300.0

    def __post_init__(self) -> None:
        if not 1 <= self.max_messages <= 10:
            raise ValueError("max_messages must be within [1, 10]")
        if not 0 <= self.wait_seconds <= 20:
            raise ValueError("wait_seconds must be within [0, 20]")
        if not 1 <= self.visibility_seconds <= MAX_VISIBILITY_SECONDS:
            raise ValueError("visibility_seconds must be within [1, 43200]")
        if min(self.processing_deadline_seconds, self.drain_seconds) <= 0:
            raise ValueError("the processing deadline and the drain must be positive")
        if self.reconcile_interval_seconds < 0 or self.reconcile_deadline_seconds <= 0:
            raise ValueError("the reconcile interval and deadline must be positive")


Work = list[tuple[ProvisioningLane, IngressQueueMessage]]


class ProvisioningWorkerLoop:
    def __init__(
        self,
        *,
        lanes: Sequence[ProvisioningLane],
        reconcile: Callable[[], Awaitable[object]],
        config: ProvisioningLoopConfig,
        liveness: Callable[[], None] = no_liveness,
        monotonic: Callable[[], float] = time.monotonic,
        heartbeat_every_seconds: float | None = None,
    ) -> None:
        if not lanes:
            raise ValueError("the provisioning worker needs at least one lane")
        self.lanes = tuple(lanes)
        self.reconcile = reconcile
        self.config = config
        self.liveness = liveness
        self.monotonic = monotonic
        self.heartbeat_every_seconds = (
            config.visibility_seconds / 2
            if heartbeat_every_seconds is None
            else heartbeat_every_seconds
        )
        self.final_action_failures = 0

    async def run(self, stop: asyncio.Event) -> None:
        stopped = asyncio.ensure_future(stop.wait())
        next_reconcile = self.monotonic()
        try:
            while not stop.is_set():
                self._mark_alive()
                work = await self._receive(stopped)
                self._mark_alive()
                if stop.is_set():
                    await self._release(work)
                    break
                await self._process(work, stopped)
                self._mark_alive()
                if stop.is_set():
                    break
                now = self.monotonic()
                if now >= next_reconcile:
                    next_reconcile = now + self.config.reconcile_interval_seconds
                    await self._reconcile(stopped)
                    self._mark_alive()
        finally:
            stopped.cancel()
            await asyncio.wait({stopped})

    async def _receive_all(self) -> list[list[IngressQueueMessage] | BaseException]:
        return await asyncio.gather(
            *(
                lane.consumer.receive(
                    max_messages=self.config.max_messages,
                    wait_seconds=self.config.wait_seconds,
                    visibility_seconds=self.config.visibility_seconds,
                )
                for lane in self.lanes
            ),
            return_exceptions=True,
        )

    async def _receive(self, stopped: asyncio.Task[Literal[True]]) -> Work:
        gathered = asyncio.create_task(self._receive_all())
        try:
            await asyncio.wait({gathered, stopped}, return_when=asyncio.FIRST_COMPLETED)
            if not gathered.done():
                await asyncio.wait(
                    {gathered}, timeout=self.config.wait_seconds + POLL_GRACE_SECONDS
                )
        finally:
            if not gathered.done():
                gathered.cancel()
                await asyncio.wait({gathered})
        if gathered.cancelled():
            return []
        work: Work = []
        failed = False
        for lane, outcome in zip(self.lanes, gathered.result(), strict=True):
            if isinstance(outcome, BaseException):
                failed = True
                logger.warning(
                    "provisioning receive failed: lane=%s (%s)", lane.name, type(outcome).__name__
                )
                continue
            work.extend((lane, message) for message in outcome)
        if failed and not work and not stopped.done():
            await asyncio.wait({stopped}, timeout=RECEIVE_ERROR_PAUSE_SECONDS)
        return work

    async def _release(self, work: Work) -> None:
        for lane, message in work:
            try:
                await lane.consumer.change_visibility(message, 0)
            except Exception as error:
                self.final_action_failures += 1
                logger.warning(
                    "provisioning release failed: lane=%s (%s)", lane.name, type(error).__name__
                )

    async def _handle_all(self, work: Work) -> list[BaseException | None]:
        return await asyncio.gather(
            *(self._handle(lane, message) for lane, message in work), return_exceptions=True
        )

    async def _process(self, work: Work, stopped: asyncio.Task[Literal[True]]) -> None:
        if not work:
            return
        gathered = asyncio.create_task(self._handle_all(work))
        await asyncio.wait({gathered, stopped}, return_when=asyncio.FIRST_COMPLETED)
        if not gathered.done():
            await asyncio.wait({gathered}, timeout=self.config.drain_seconds)
        if not gathered.done():
            gathered.cancel()
            await asyncio.wait({gathered})
            return
        for outcome in gathered.result():
            if isinstance(outcome, BaseException):
                logger.error("provisioning handler failed (%s)", type(outcome).__name__)

    async def _handle(self, lane: ProvisioningLane, message: IngressQueueMessage) -> None:
        heartbeat = asyncio.create_task(self._heartbeat(lane, message))
        try:
            decision = await self._decide(lane, message)
        finally:
            heartbeat.cancel()
            await asyncio.wait({heartbeat})
        await self._finish(lane, message, decision)

    async def _decide(
        self, lane: ProvisioningLane, message: IngressQueueMessage
    ) -> MessageDecision:
        try:
            return await asyncio.wait_for(
                lane.processor.process(message), self.config.processing_deadline_seconds
            )
        except Exception as error:
            logger.warning(
                "provisioning message not processed: lane=%s (%s)", lane.name, type(error).__name__
            )
            return lane.processor.retry.retry(MessageCategory.UNEXPECTED, message.receive_count)

    async def _heartbeat(self, lane: ProvisioningLane, message: IngressQueueMessage) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_every_seconds)
            try:
                await lane.consumer.heartbeat(message, self.config.visibility_seconds)
            except Exception as error:
                logger.warning(
                    "provisioning heartbeat failed: lane=%s (%s)", lane.name, type(error).__name__
                )

    async def _finish(
        self, lane: ProvisioningLane, message: IngressQueueMessage, decision: MessageDecision
    ) -> None:
        try:
            if decision.action is MessageAction.DELETE:
                await lane.consumer.delete(message)
            else:
                seconds = decision.seconds
                if seconds is None:
                    seconds = lane.processor.retry.backoff(message.receive_count)
                await lane.consumer.change_visibility(message, seconds)
        except Exception as error:
            self.final_action_failures += 1
            logger.warning(
                "provisioning final action failed: lane=%s action=%s (%s)",
                lane.name,
                decision.action.value,
                type(error).__name__,
            )
            return
        logger.info(
            "provisioning message done: lane=%s action=%s category=%s",
            lane.name,
            decision.action.value,
            decision.category.value,
        )

    async def _reconcile_once(self) -> None:
        await self.reconcile()

    async def _reconcile(self, stopped: asyncio.Task[Literal[True]]) -> None:
        task = asyncio.create_task(self._reconcile_once())
        try:
            await asyncio.wait(
                {task, stopped},
                timeout=self.config.reconcile_deadline_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait({task})
        if task.cancelled():
            logger.warning("provisioning reconcile pass cut short")
            return
        error = task.exception()
        if error is not None:
            logger.warning("provisioning reconcile pass failed (%s)", type(error).__name__)

    def _mark_alive(self) -> None:
        try:
            self.liveness()
        except Exception as error:
            logger.warning("provisioning liveness mark failed (%s)", type(error).__name__)
