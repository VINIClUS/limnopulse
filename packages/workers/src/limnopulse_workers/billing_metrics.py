import json
import logging
from collections.abc import Mapping
from enum import StrEnum

from limnopulse_core.domain.billing import StopKind
from limnopulse_core.domain.billing_notices import NoticeStep
from limnopulse_workers.services.billing_notices import NOTICE_METRIC, NoticeResult
from limnopulse_workers.services.billing_outcomes import (
    PROVIDER_ERROR_CODES,
    EventCategory,
    PassResult,
    RecountResult,
    TenantResult,
)

METRICS_LOGGER = "limnopulse.billing.metrics"


def _values(names: type[StrEnum]) -> frozenset[str]:
    return frozenset(name.value for name in names)


BILLING_METRICS: Mapping[str, Mapping[str, frozenset[str]]] = {
    "billing_events_total": {"category": _values(EventCategory)},
    "billing_tenants_reconciled_total": {"result": _values(TenantResult)},
    "billing_provider_errors_total": {
        "code": PROVIDER_ERROR_CODES,
        "retryable": frozenset({"true", "false"}),
    },
    "billing_counter_recounts_total": {"result": _values(RecountResult)},
    "billing_stops_recorded_total": {"kind": _values(StopKind)},
    NOTICE_METRIC: {"step": _values(NoticeStep), "result": _values(NoticeResult)},
    "billing_duplicate_subscriptions_total": {},
    "billing_passes_total": {"result": _values(PassResult)},
    "billing_oldest_reconciliation_age_seconds": {},
    "billing_unread_accounts": {},
}


class StructuredLogBillingMetrics:
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger(METRICS_LOGGER)

    def record(self, name: str, value: float = 1, **labels: str) -> None:
        listed = BILLING_METRICS[name]
        if set(labels) != set(listed) or any(
            labels[label] not in allowed for label, allowed in listed.items()
        ):
            raise ValueError("the labels are outside the closed table of the metric")
        self._logger.info(
            "%s",
            json.dumps(
                {"metric": name, "value": value, "labels": labels},
                separators=(",", ":"),
                allow_nan=False,
            ),
        )
