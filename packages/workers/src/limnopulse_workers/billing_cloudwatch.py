import asyncio
import logging
from enum import StrEnum
from typing import Any

from limnopulse_workers.services.billing_outcomes import BillingMetrics
from limnopulse_workers.services.billing_pass_values import (
    PassCounts,
    PassMetric,
    PassValue,
    carried,
    counted,
    pass_values,
)

logger = logging.getLogger("limnopulse.billing")


class MetricsNamespace(StrEnum):
    WORKERS = "Limnopulse/Workers"


def unit_of(metric: PassMetric) -> str:
    return "Seconds" if metric is PassMetric.OLDEST_RECONCILIATION_AGE else "Count"


def _datum(value: PassValue) -> dict[str, object]:
    return {
        "MetricName": value.metric.value,
        "Dimensions": [{"Name": name, "Value": held} for name, held in value.dimensions.items()],
        "Unit": unit_of(value.metric),
        "Value": float(value.value),
    }


class PassMetricsPublisher:
    def __init__(self, client: Any, namespace: MetricsNamespace, log: BillingMetrics) -> None:
        self._client = client
        self._namespace = namespace
        self._log = log
        self._counts = PassCounts()
        self.sending: set[asyncio.Task[None]] = set()

    def record(self, name: str, value: float = 1, **labels: str) -> None:
        self._log.record(name, value, **labels)
        self._counts = counted(self._counts, name, value, labels)

    def publish(self) -> None:
        counts, self._counts = self._counts, PassCounts()
        task = asyncio.create_task(self._send(counts))
        self.sending.add(task)
        task.add_done_callback(self.sending.discard)

    async def _send(self, counts: PassCounts) -> None:
        if not await asyncio.to_thread(self._put, counts):
            self._counts = carried(counts, self._counts)

    def _put(self, counts: PassCounts) -> bool:
        try:
            self._client.put_metric_data(
                Namespace=self._namespace.value,
                MetricData=[_datum(value) for value in pass_values(counts)],
            )
        except Exception as error:
            logger.warning("billing metrics not published (%s)", type(error).__name__)
            return False
        return True
