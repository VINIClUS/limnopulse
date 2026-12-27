from collections.abc import Callable
from datetime import timedelta

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    ExternalProviderEventReceipt,
    InvoiceState,
    ProviderEventStatus,
)
from limnopulse_core.domain.work_queue import PERMANENT_VISIBILITY_SECONDS
from limnopulse_workers.services.billing_messages import (
    RECEIPT_RETENTION,
    MessageAction,
    MessageDecision,
    RetrySchedule,
)
from limnopulse_workers.services.billing_outcomes import EventCategory, EvidenceUnavailable
from tests.support.billing_strategies import TENANT, day, invoice, subscription
from tests.support.billing_worker_world import BillingWorkerWorld, billing_event, queue_message

PAID = subscription(invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1))


def world() -> BillingWorkerWorld:
    created = BillingWorkerWorld(PAID)
    created.at_day(2)
    return created


def receipt(world: BillingWorkerWorld, number: int = 1) -> ExternalProviderEventReceipt:
    return world.store.receipts[(BILLING_PROVIDER_KEY, f"evt_{number}")]


async def deliver(
    world: BillingWorkerWorld, number: int = 1, *, receive_count: int = 1, **event: object
) -> MessageDecision:
    body = billing_event(number, **event).to_json()  # type: ignore[arg-type]
    return await world.processor().process(queue_message(body, receive_count=receive_count))


DELETED = MessageAction.DELETE


@pytest.mark.asyncio
async def test_an_event_reconciles_its_tenant_and_settles_its_receipt() -> None:
    current = world()

    decision = await deliver(current)

    assert decision == MessageDecision(DELETED, EventCategory.PROCESSED)
    assert current.account.plan_version_id == "farm@1"
    settled = receipt(current)
    assert settled.status is ProviderEventStatus.PROCESSED
    assert (settled.tenant_id, settled.reconciliation_version) == (TENANT, current.account.version)
    assert settled.expires_at - settled.received_at == RECEIPT_RETENTION
    (audit,) = current.store.audits.values()
    assert audit.source == "billing_worker.event"
    assert audit.provider_evidence[0] == "evt_1"


@pytest.mark.asyncio
async def test_a_processed_event_is_deleted_without_a_retrieval() -> None:
    current = world()
    await deliver(current)
    calls, version = current.probe.calls, current.account.version

    decision = await deliver(current, receive_count=2)

    assert decision == MessageDecision(DELETED, EventCategory.ALREADY_PROCESSED)
    assert (current.probe.calls, current.account.version) == (calls, version)


@pytest.mark.parametrize("status", [ProviderEventStatus.RECEIVED, ProviderEventStatus.FAILED])
@pytest.mark.asyncio
async def test_a_receipt_that_is_not_processed_does_not_hide_the_event(
    status: ProviderEventStatus,
) -> None:
    current = world()
    await deliver(current)
    unfinished = receipt(current).model_copy(
        update={"status": status, "reconciliation_version": None}
    )
    current.store.receipts[(BILLING_PROVIDER_KEY, "evt_1")] = unfinished
    calls = current.probe.calls

    decision = await deliver(current, receive_count=2)

    assert decision.category is EventCategory.PROCESSED
    assert current.probe.calls == calls + 1
    assert receipt(current).status is ProviderEventStatus.PROCESSED


@pytest.mark.parametrize(
    ("customer", "code"), [("cus_other", "unknown_customer"), (None, "customer_missing")]
)
@pytest.mark.asyncio
async def test_an_event_of_no_tenant_is_recorded_once_and_deleted(
    customer: str | None, code: str
) -> None:
    current = world()

    decision = await deliver(current, customer=customer)

    assert decision == MessageDecision(DELETED, EventCategory.UNMAPPED)
    assert receipt(current).status is ProviderEventStatus.FAILED
    assert (receipt(current).error_code, receipt(current).tenant_id) == (code, None)
    assert current.probe.calls == 0


@pytest.mark.asyncio
async def test_a_permanent_provider_failure_is_recorded_with_its_code() -> None:
    current = world()
    current.provider.customers.clear()
    before = current.account

    decision = await deliver(current)

    assert decision == MessageDecision(DELETED, EventCategory.PROVIDER_REFUSED)
    assert (receipt(current).error_code, receipt(current).tenant_id) == ("object_missing", TENANT)
    assert current.account == before


@pytest.mark.asyncio
async def test_objects_without_the_recorded_subscription_are_not_settled_as_processed() -> None:
    current = world()
    await deliver(current)
    current.show()

    decision = await deliver(current, 2)

    assert decision == MessageDecision(DELETED, EventCategory.INCONSISTENT)
    assert receipt(current, 2).status is ProviderEventStatus.FAILED
    assert receipt(current, 2).error_code == "recorded_subscription_missing"


@pytest.mark.asyncio
async def test_a_mapped_tenant_without_an_account_is_recorded() -> None:
    current = world()
    current.store.accounts.clear()

    decision = await deliver(current)

    assert decision.category is EventCategory.INCONSISTENT
    assert receipt(current).error_code == "account_missing"


@pytest.mark.parametrize("body", ["", "{}", "not json", "x" * 5_000])
@pytest.mark.asyncio
async def test_a_malformed_body_is_parked_for_the_dead_letter_queue(body: str) -> None:
    current = world()

    decision = await current.processor().process(queue_message(body))

    assert decision == MessageDecision(
        MessageAction.PARK, EventCategory.INVALID, PERMANENT_VISIBILITY_SECONDS
    )
    assert current.store.receipts == {}


@pytest.mark.asyncio
async def test_an_event_of_the_other_mode_is_parked() -> None:
    current = world()

    decision = await deliver(current, livemode=True)

    assert (decision.action, decision.category) == (MessageAction.PARK, EventCategory.WRONG_MODE)
    assert (current.probe.calls, current.store.receipts) == (0, {})


STORE_ERROR = ClientError({"Error": {"Code": "ThrottlingException"}}, "TransactWriteItems")


@pytest.mark.parametrize(
    ("failure", "action", "category"),
    [
        (STORE_ERROR, MessageAction.RETRY, EventCategory.STORE_UNAVAILABLE),
        (
            EndpointConnectionError(endpoint_url="http://store"),
            MessageAction.RETRY,
            EventCategory.STORE_UNAVAILABLE,
        ),
        (ConflictError("moved"), MessageAction.RETRY, EventCategory.CONFLICT),
        (TimeoutError(), MessageAction.RETRY, EventCategory.UNEXPECTED),
        (ValueError("a wrong write"), MessageAction.PARK, EventCategory.INVALID_WRITE),
    ],
)
@pytest.mark.asyncio
async def test_a_failed_save_leaves_the_receipt_open(
    failure: Exception,
    action: MessageAction,
    category: EventCategory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current = world()

    async def fail(*_: object, **__: object) -> None:
        raise failure

    monkeypatch.setattr(current.store, "save_billing_account", fail)

    decision = await deliver(current, receive_count=3)

    assert (decision.action, decision.category) == (action, category)
    assert decision.seconds == (120 if action is MessageAction.RETRY else 60)
    assert receipt(current).status is ProviderEventStatus.RECEIVED
    assert current.metrics.labelled("billing_events_total", "category") == [category.value]


@pytest.mark.asyncio
async def test_a_receipt_that_another_worker_processed_first_is_enough() -> None:
    current = world()
    settle: Callable[..., object] = current.store.settle_event_receipt

    async def settle_after_another(wanted: ExternalProviderEventReceipt) -> None:
        other = wanted.model_copy(update={"reconciliation_version": 99})
        await settle(other)  # type: ignore[misc]
        await settle(wanted)  # type: ignore[misc]

    current.store.settle_event_receipt = settle_after_another  # type: ignore[method-assign]

    assert (await deliver(current)).category is EventCategory.PROCESSED
    assert receipt(current).reconciliation_version == 99


@pytest.mark.asyncio
async def test_no_fact_comes_from_the_event() -> None:
    first, second = world(), world()

    await deliver(first, 1, created=day(1))
    await deliver(second, 2, created=day(90) + timedelta(hours=1))

    assert first.account == second.account


@given(st.integers(1, 40), st.floats(0, 1, exclude_max=True))
def test_a_retry_waits_within_its_cap(receive_count: int, chance: float) -> None:
    schedule = RetrySchedule(base=30, cap=900, random=lambda: chance)
    decision = schedule.retry(EventCategory.CONFLICT, receive_count)

    assert 1 <= decision.seconds <= min(900, 30 * 2 ** (receive_count - 1))


@pytest.mark.parametrize(
    ("error", "category", "result"),
    [
        (RuntimeError("boom"), EventCategory.UNEXPECTED, "failed"),
        (
            EvidenceUnavailable("outage", retryable=True),
            EventCategory.PROVIDER_UNAVAILABLE,
            "provider_retryable",
        ),
    ],
)
@pytest.mark.asyncio
async def test_a_failure_that_is_not_permanent_keeps_the_message(
    error: Exception, category: EventCategory, result: str
) -> None:
    current = world()
    before = current.account

    def fail() -> None:
        raise error

    current.probe.before = fail

    decision = await deliver(current)
    await current.billing_pass().run()

    assert (decision.action, decision.category) == (MessageAction.RETRY, category)
    assert receipt(current).status is ProviderEventStatus.RECEIVED
    assert current.metrics.labelled("billing_tenants_reconciled_total", "result") == [result]
    assert current.account == before


@pytest.mark.asyncio
async def test_an_event_older_than_the_recorded_retrieval_stays_in_the_queue() -> None:
    current = world()
    await deliver(current)
    current.advance(minutes=-2)

    decision = await deliver(current, 2)

    assert (decision.action, decision.category) == (MessageAction.RETRY, EventCategory.CONFLICT)
    assert receipt(current, 2).status is ProviderEventStatus.RECEIVED

    current.advance(minutes=4)
    assert (await deliver(current, 2)).category is EventCategory.PROCESSED


@pytest.mark.asyncio
async def test_a_receipt_that_is_contended_and_still_open_keeps_the_message() -> None:
    current = world()
    settle = current.store.settle_event_receipt
    failures = [ConflictError("another write holds the same item")]

    async def contended(wanted: ExternalProviderEventReceipt) -> None:
        if failures:
            raise failures.pop()
        await settle(wanted)

    current.store.settle_event_receipt = contended  # type: ignore[method-assign]

    decision = await deliver(current)

    assert (decision.action, decision.category) == (MessageAction.RETRY, EventCategory.CONFLICT)
    assert receipt(current).status is ProviderEventStatus.RECEIVED
    assert (await deliver(current, receive_count=2)).category is EventCategory.PROCESSED
