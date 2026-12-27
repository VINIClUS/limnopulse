import json
import logging
from asyncio import to_thread
from enum import StrEnum
from typing import Protocol

from limnopulse_core.core.errors import (
    AuthError,
    LimnopulseError,
    ProviderEventRejected,
    ProviderEventRejection,
)
from limnopulse_core.domain.billing_events import BillingEvent
from limnopulse_core.repositories.billing import ProviderEvent

METRIC = "billing_webhook_events_total"
QUEUED_EVENT_TYPES = frozenset(
    {
        "checkout.session.async_payment_failed",
        "checkout.session.async_payment_succeeded",
        "checkout.session.completed",
        "customer.subscription.created",
        "customer.subscription.deleted",
        "customer.subscription.paused",
        "customer.subscription.resumed",
        "customer.subscription.updated",
        "invoice.marked_uncollectible",
        "invoice.overdue",
        "invoice.paid",
        "invoice.payment_action_required",
        "invoice.payment_failed",
        "invoice.voided",
    }
)

_LOGGER = logging.getLogger("limnopulse.billing")
_METRICS = logging.getLogger("limnopulse.billing.metrics")


class EventIntakeResult(StrEnum):
    QUEUED = "queued"
    IGNORED = "ignored"
    BAD_SIGNATURE = "bad_signature"
    TOO_LARGE = "too_large"
    TOO_SLOW = "too_slow"
    MODE_MISMATCH = "mode_mismatch"
    VERSION_MISMATCH = "version_mismatch"
    MALFORMED = "malformed"
    QUEUE_UNAVAILABLE = "queue_unavailable"


EXPECTED_RESULTS = frozenset({EventIntakeResult.QUEUED, EventIntakeResult.IGNORED})
_REJECTIONS = {
    ProviderEventRejection.MODE_MISMATCH: EventIntakeResult.MODE_MISMATCH,
    ProviderEventRejection.VERSION_MISMATCH: EventIntakeResult.VERSION_MISMATCH,
    ProviderEventRejection.MALFORMED: EventIntakeResult.MALFORMED,
}


class BillingEventQueueUnavailable(LimnopulseError):
    pass


class EventVerifier(Protocol):
    def verify_event(self, payload: bytes, signature: str) -> ProviderEvent: ...


class BillingEventPublisher(Protocol):
    async def publish(self, event: BillingEvent) -> None: ...


def print_billing_metrics() -> None:
    _METRICS.setLevel(logging.INFO)
    if not _METRICS.handlers:
        _METRICS.addHandler(logging.StreamHandler())


def count_event(result: EventIntakeResult) -> None:
    level = logging.INFO if result in EXPECTED_RESULTS else logging.WARNING
    _METRICS.log(
        level,
        "%s",
        json.dumps(
            {"metric": METRIC, "value": 1, "labels": {"result": result.value}},
            separators=(",", ":"),
        ),
    )


class BillingEventIntake:
    def __init__(self, verifier: EventVerifier, publisher: BillingEventPublisher) -> None:
        self._verifier = verifier
        self._publisher = publisher

    async def accept(self, payload: bytes, signature: str) -> EventIntakeResult:
        result = await self._accept(payload, signature)
        count_event(result)
        return result

    async def _accept(self, payload: bytes, signature: str) -> EventIntakeResult:
        try:
            event = await to_thread(self._verifier.verify_event, payload, signature)
        except AuthError:
            return EventIntakeResult.BAD_SIGNATURE
        except ProviderEventRejected as rejected:
            return _REJECTIONS[rejected.reason]
        if event.event_type not in QUEUED_EVENT_TYPES:
            return EventIntakeResult.IGNORED
        message = BillingEvent(
            event_id=event.event_id,
            event_type=event.event_type,
            livemode=event.livemode,
            created=event.created_at,
            customer_id=event.provider_customer_id,
            subscription_id=event.provider_subscription_id,
        )
        try:
            await self._publisher.publish(message)
        except BillingEventQueueUnavailable as error:
            _LOGGER.warning("billing event not queued: event_id=%s (%s)", event.event_id, error)
            return EventIntakeResult.QUEUE_UNAVAILABLE
        return EventIntakeResult.QUEUED
