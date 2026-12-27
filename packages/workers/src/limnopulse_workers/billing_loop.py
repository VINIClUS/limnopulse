import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal, Protocol

from limnopulse_core.domain.work_queue import MAX_VISIBILITY_SECONDS, WorkQueueMessage
from limnopulse_workers.services.billing_messages import (
    MessageAction,
    MessageDecision,
)
from limnopulse_workers.services.billing_outcomes import PassResult

logger = logging.getLogger("limnopulse.billing")

POLL_GRACE_SECONDS = 5.0
RECEIVE_ERROR_PAUSE_SECONDS = 0.5
IDLE_WAIT_SECONDS = 20.0
FAILED_PASS_WAIT_SECONDS = 3_600.0


def no_liveness() -> None:
    return None


class EventConsumer(Protocol):
    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[WorkQueueMessage]: ...

    async def delete(self, message: WorkQueueMessage) -> None: ...

    async def change_visibility(self, message: WorkQueueMessage, seconds: int) -> None: ...

    async def heartbeat(self, message: WorkQueueMessage, seconds: int) -> None: ...


class EventProcessor(Protocol):
    def abandon(self, receive_count: int) -> MessageDecision: ...

    async def process(self, message: WorkQueueMessage) -> MessageDecision: ...


@dataclass(frozen=True, slots=True)
class EventLane:
    consumer: EventConsumer
    processor: EventProcessor


@dataclass(frozen=True, slots=True)
class BillingLoopConfig:
    max_messages: int = 4
    wait_seconds: int = 20
    visibility_seconds: int = 120
    processing_deadline_seconds: float = 90.0
    drain_seconds: float = 30.0
    pass_interval_seconds: float = 43_200.0
    catch_up_seconds: float = 60.0

    def __post_init__(self) -> None:
        if not 1 <= self.max_messages <= 10 or not 0 <= self.wait_seconds <= 20:
            raise ValueError("a receive takes 1 to 10 messages and waits 0 to 20 seconds")
        if not 1 <= self.visibility_seconds <= MAX_VISIBILITY_SECONDS:
            raise ValueError("visibility_seconds must be within [1, 43200]")
        if min(self.processing_deadline_seconds, self.drain_seconds) <= 0:
            raise ValueError("the processing deadline and the drain must be positive")
        if self.pass_interval_seconds <= 0:
            raise ValueError("the pass interval must be positive")
        if self.catch_up_seconds <= 0:
            raise ValueError("the catch up must be positive")


class BillingWorkerLoop:
    def __init__(
        self,
        *,
        lane: EventLane | None,
        run_pass: Callable[[], Awaitable[PassResult]],
        config: BillingLoopConfig,
        liveness: Callable[[], None] = no_liveness,
        monotonic: Callable[[], float] = time.monotonic,
        idle_wait_seconds: float = IDLE_WAIT_SECONDS,
    ) -> None:
        self.lane = lane
        self.config = config
        self._run_pass = run_pass
        self._liveness = liveness
        self._monotonic = monotonic
        self._idle_wait_seconds = idle_wait_seconds
        self.final_action_failures = 0

    async def run(self, stop: asyncio.Event) -> None:
        stopped = asyncio.ensure_future(stop.wait())
        next_pass = self._monotonic()
        try:
            while not stop.is_set():
                self.mark_alive()
                if self._monotonic() >= next_pass:
                    result = await self._pass(stopped)
                    if result is not PassResult.PARTIAL:
                        next_pass = self._monotonic() + self._wait_after(result)
                    elif self.lane is not None:
                        await self._catch_up(self.lane, stopped)
                        self.mark_alive()
                        continue
                    self.mark_alive()
                if stop.is_set():
                    break
                if self.lane is None:
                    await asyncio.wait({stopped}, timeout=self._idle_wait_seconds)
                else:
                    await self._consume(self.lane, stopped)
        finally:
            stopped.cancel()
            await asyncio.wait({stopped})

    def _wait_after(self, result: PassResult) -> float:
        interval = self.config.pass_interval_seconds
        if result is PassResult.FAILED:
            return min(FAILED_PASS_WAIT_SECONDS, interval)
        return interval

    def mark_alive(self) -> None:
        try:
            self._liveness()
        except Exception as error:
            logger.warning("billing liveness mark failed (%s)", type(error).__name__)

    async def _pass(self, stopped: asyncio.Task[Literal[True]]) -> PassResult:
        task = asyncio.ensure_future(self._run_pass())
        try:
            await asyncio.wait({task, stopped}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait({task})
        if task.cancelled():
            logger.warning("billing pass cut short by a stop")
            return PassResult.PARTIAL
        error = task.exception()
        if error is not None:
            logger.warning("billing pass failed (%s)", type(error).__name__)
            return PassResult.FAILED
        return task.result()

    async def _catch_up(self, lane: EventLane, stopped: asyncio.Task[Literal[True]]) -> None:
        ends_at = self._monotonic() + self.config.catch_up_seconds
        while not stopped.done() and self._monotonic() < ends_at:
            self.mark_alive()
            if not await self._consume(lane, stopped):
                return

    async def _consume(self, lane: EventLane, stopped: asyncio.Task[Literal[True]]) -> int:
        messages = await self._receive(lane, stopped)
        self.mark_alive()
        if stopped.done():
            for message in messages:
                await self._change_visibility(lane, message, 0)
            return 0
        if not messages:
            return 0
        handled = asyncio.ensure_future(self._handle_all(lane, messages))
        await asyncio.wait({handled, stopped}, return_when=asyncio.FIRST_COMPLETED)
        if not handled.done():
            await asyncio.wait({handled}, timeout=self.config.drain_seconds)
        if not handled.done():
            handled.cancel()
            await asyncio.wait({handled})
            return 0
        for outcome in handled.result():
            if isinstance(outcome, BaseException):
                logger.error("billing handler failed (%s)", type(outcome).__name__)
        return len(messages)

    async def _handle_all(
        self, lane: EventLane, messages: list[WorkQueueMessage]
    ) -> list[BaseException | None]:
        return await asyncio.gather(
            *(self._handle(lane, message) for message in messages), return_exceptions=True
        )

    async def _receive(
        self, lane: EventLane, stopped: asyncio.Task[Literal[True]]
    ) -> list[WorkQueueMessage]:
        receiving = asyncio.ensure_future(
            lane.consumer.receive(
                max_messages=self.config.max_messages,
                wait_seconds=self.config.wait_seconds,
                visibility_seconds=self.config.visibility_seconds,
            )
        )
        try:
            await asyncio.wait({receiving, stopped}, return_when=asyncio.FIRST_COMPLETED)
            if not receiving.done():
                await asyncio.wait(
                    {receiving}, timeout=self.config.wait_seconds + POLL_GRACE_SECONDS
                )
        finally:
            if not receiving.done():
                receiving.cancel()
                await asyncio.wait({receiving})
        if receiving.cancelled():
            return []
        error = receiving.exception()
        if error is None:
            return receiving.result()
        logger.warning("billing receive failed (%s)", type(error).__name__)
        if not stopped.done():
            await asyncio.wait({stopped}, timeout=RECEIVE_ERROR_PAUSE_SECONDS)
        return []

    async def _handle(self, lane: EventLane, message: WorkQueueMessage) -> None:
        heartbeat = asyncio.ensure_future(self._heartbeat(lane, message))
        try:
            decision = await self._decide(lane, message)
        finally:
            heartbeat.cancel()
            await asyncio.wait({heartbeat})
        await self._finish(lane, message, decision)

    async def _decide(self, lane: EventLane, message: WorkQueueMessage) -> MessageDecision:
        try:
            async with asyncio.timeout(self.config.processing_deadline_seconds):
                return await lane.processor.process(message)
        except Exception as error:
            logger.warning("billing event not processed (%s)", type(error).__name__)
            return lane.processor.abandon(message.receive_count)

    async def _heartbeat(self, lane: EventLane, message: WorkQueueMessage) -> None:
        while True:
            await asyncio.sleep(self.config.visibility_seconds / 2)
            try:
                await lane.consumer.heartbeat(message, self.config.visibility_seconds)
            except Exception as error:
                logger.warning("billing heartbeat failed (%s)", type(error).__name__)

    async def _finish(
        self, lane: EventLane, message: WorkQueueMessage, decision: MessageDecision
    ) -> None:
        if decision.action is not MessageAction.DELETE:
            await self._change_visibility(lane, message, decision.seconds)
        else:
            try:
                await lane.consumer.delete(message)
            except Exception as error:
                self._note_failure("delete", error)
        logger.info(
            "billing event done: action=%s category=%s",
            decision.action.value,
            decision.category.value,
        )

    async def _change_visibility(
        self, lane: EventLane, message: WorkQueueMessage, seconds: int
    ) -> None:
        try:
            await lane.consumer.change_visibility(message, seconds)
        except Exception as error:
            self._note_failure("change_visibility", error)

    def _note_failure(self, operation: str, error: Exception) -> None:
        self.final_action_failures += 1
        logger.warning("billing queue call failed: %s (%s)", operation, type(error).__name__)
