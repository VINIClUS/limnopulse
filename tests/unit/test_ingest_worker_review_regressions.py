"""P3-08 diff-review regression kept for the processor: a failing metrics call never changes
the processor's decision (R5). The worker-loop regressions went with the loop; the keyed retry
queue is covered in `test_keyed_retry.py`."""

from __future__ import annotations

import pytest

from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.ingestion import IngressFailureCategory, IngressRecordAction
from tests.support.ingestion_fakes import RecordingTelemetryMetrics
from tests.unit.test_ingest_processor import envelope, make_world, message_for, reading

pytestmark = pytest.mark.asyncio


class RaisingMetrics(RecordingTelemetryMetrics):
    def __init__(self, *failing: str) -> None:
        super().__init__()
        self.failing = set(failing)

    def increment(self, name: str, value: int = 1, **labels: str) -> None:
        if name in self.failing:
            raise RuntimeError("exporter down")
        super().increment(name, value, **labels)

    def observe(self, name: str, value: float, **labels: str) -> None:
        if name in self.failing:
            raise RuntimeError("exporter down")
        super().observe(name, value, **labels)


@pytest.mark.parametrize(
    "failing",
    ["ingress_normalization_duration_seconds", "ingress_observations_total"],
)
async def test_a_failing_metric_never_changes_the_processed_decision(failing: str) -> None:
    world = await make_world()
    world.processor.metrics = RaisingMetrics(failing)

    decision = await world.processor.process(message_for(envelope(observations=[reading()])))

    assert decision.action is IngressRecordAction.DONE
    assert decision.category == IngressFailureCategory.PROCESSED


async def test_a_failing_write_failure_metric_keeps_the_permanent_decision() -> None:
    world = await make_world()
    world.processor.metrics = RaisingMetrics("ingress_write_failures_total")
    world.pipeline.fail_with = TelemetryWriteError("bad point", retryable=False)

    decision = await world.processor.process(message_for(envelope(observations=[reading()])))

    assert decision.category == IngressFailureCategory.WRITE_PERMANENT
    assert decision.action is IngressRecordAction.DEAD_LETTER
