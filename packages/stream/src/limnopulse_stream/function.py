import asyncio
import math
from collections.abc import Coroutine, Iterable
from contextlib import ExitStack
from datetime import UTC, datetime
from typing import Any

from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ListStateDescriptor

from limnopulse_workers.services.keyed_retry import KeyedRetryQueue, KeyedStep, PendingRecord
from limnopulse_workers.settings import WorkerSettings
from limnopulse_workers.telemetry_composition import build_ingest_queue


class IngestRecordFunction(KeyedProcessFunction):  # type: ignore[misc]
    _loop: asyncio.AbstractEventLoop | None = None
    _resources: ExitStack | None = None

    def open(self, runtime_context: RuntimeContext) -> None:
        self._resources = ExitStack()
        self._loop = asyncio.new_event_loop()
        self._queue: KeyedRetryQueue = build_ingest_queue(
            WorkerSettings(), resources=self._resources
        )
        self._pending = runtime_context.get_list_state(
            ListStateDescriptor("pending", Types.STRING())
        )

    def close(self) -> None:
        if self._resources is not None:
            self._resources.close()
            self._resources = None
        if self._loop is not None:
            self._loop.close()
            self._loop = None

    def process_element(self, value: str, ctx: Any) -> Iterable[str]:
        step = self._run(self._queue.on_record(self._read(), value))
        self._apply(step, ctx)
        yield from ()

    def on_timer(self, timestamp: int, ctx: Any) -> Iterable[str]:
        step = self._run(self._queue.on_timer(self._read()))
        self._apply(step, ctx)
        yield from ()

    def _run(self, step: Coroutine[Any, Any, KeyedStep]) -> KeyedStep:
        assert self._loop is not None
        return self._loop.run_until_complete(step)

    def _read(self) -> list[PendingRecord]:
        return [PendingRecord.model_validate_json(item) for item in self._pending.get() or []]

    def _apply(self, step: KeyedStep, ctx: Any) -> None:
        if step.pending:
            self._pending.update([item.model_dump_json() for item in step.pending])
        else:
            self._pending.clear()
        if step.timer_at is not None:
            ctx.timer_service().register_processing_time_timer(_epoch_ms(step.timer_at))


def _epoch_ms(moment: datetime) -> int:
    return math.ceil(moment.astimezone(UTC).timestamp() * 1000)
