import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any, Protocol

import pytest

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing_audit import (
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
)
from limnopulse_core.domain.plan_change_requests import (
    PlanChange,
    PlanChangeAnswer,
    PlanChangeFailure,
    PlanChangeState,
    PlanChangeTiming,
    answer_of,
    end_without_answer,
    settle,
    start_sending,
)
from limnopulse_core.repositories.billing_requests import (
    BillingDecisionLog,
    PlanChangeRepository,
    ProviderKeyAttemptRepository,
    ProviderKeyPurpose,
)
from tests.support.billing_strategies import DAY_ZERO, day

AT = DAY_ZERO
HASH_A, HASH_B = "a" * 64, "b" * 64


class BillingRequestStore(
    PlanChangeRepository, ProviderKeyAttemptRepository, BillingDecisionLog, Protocol
):
    async def audit_events(self, tenant_id: str) -> tuple[BillingAuditEvent, ...]: ...
    async def plant_answer(self, answer: PlanChangeAnswer) -> None: ...


type Scenario = Callable[[BillingRequestStore], Awaitable[None]]


def plan_change(tenant_id: str = "tenant-1", **changes: Any) -> PlanChange:
    return PlanChange.model_validate(
        {
            "tenant_id": tenant_id,
            "provider_customer_id": "cus_1",
            "provider_subscription_id": "sub_a",
            "request_hash": HASH_A,
            "target_plan_version_id": "pro@1",
            "timing": PlanChangeTiming.NOW,
            "effective_at": AT,
            "attempt": 1,
            "state": PlanChangeState.OPEN,
            "started_at": AT,
            "version": 1,
            **changes,
        }
    )


def decision(event_id: str, tenant_id: str = "tenant-1") -> BillingAuditEvent:
    return BillingAuditEvent(
        event_id=event_id,
        tenant_id=tenant_id,
        actor_type=BillingAuditActor.USER,
        actor_id="user_1",
        action="billing.plan_change.denied",
        source="api.billing",
        resource_type=BillingAuditResource.ACCOUNT,
        resource_id=tenant_id,
        occurred_at=AT,
    )


async def _settled(store: BillingRequestStore, **changes: Any) -> PlanChange:
    change = plan_change(**changes)
    await store.open_plan_change(change, replaces=None)
    done = settle(change, None, AT)
    await store.settle_plan_change(done)
    return done


async def an_open_change_is_read_back(store: BillingRequestStore) -> None:
    change = plan_change()
    assert await store.get_plan_change("tenant-1") is None
    await store.open_plan_change(change, replaces=None)
    assert await store.get_plan_change("tenant-1") == change
    assert await store.get_plan_change("tenant-2") is None


async def every_field_survives_the_store(store: BillingRequestStore) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    sending = start_sending(change, day(0.25))
    await store.save_plan_change(sending)
    assert await store.get_plan_change("tenant-1") == sending
    ended = end_without_answer(sending, day(0.5))
    await store.save_plan_change(ended)
    assert await store.get_plan_change("tenant-1") == ended
    closed = settle(ended, PlanChangeFailure.PAYMENT_FAILED, day(1))
    answer = await store.settle_plan_change(closed)
    assert await store.get_plan_change("tenant-1") == closed
    assert answer == answer_of(closed, HASH_A)
    assert await store.get_plan_change_answer("tenant-1", HASH_A) == answer
    assert await store.get_plan_change_answer("tenant-1", HASH_B) is None
    assert await store.get_plan_change_answer("tenant-2", HASH_A) is None


async def an_open_change_is_never_replaced(store: BillingRequestStore) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    other = plan_change(request_hash=HASH_B, target_plan_version_id="business@1")
    with pytest.raises(ConflictError):
        await store.open_plan_change(other, replaces=None)
    following = other.model_copy(update={"attempt": 2, "version": 2})
    with pytest.raises(ConflictError):
        await store.open_plan_change(following, replaces=change)
    pretended = settle(change, None, AT)
    after = other.model_copy(update={"attempt": 2, "version": 3})
    with pytest.raises(ConflictError):
        await store.open_plan_change(after, replaces=pretended)
    assert await store.get_plan_change("tenant-1") == change


async def an_answered_change_is_followed_by_the_next_attempt(store: BillingRequestStore) -> None:
    done = await _settled(store)
    following = plan_change(request_hash=HASH_B, attempt=2, version=done.version + 1)
    for wrong in ({"attempt": 1}, {"attempt": 3}, {"version": done.version}):
        with pytest.raises(ValueError):
            await store.open_plan_change(following.model_copy(update=wrong), replaces=done)
    await store.open_plan_change(following, replaces=done)
    assert await store.get_plan_change("tenant-1") == following
    assert await store.get_plan_change_answer("tenant-1", HASH_A) == answer_of(done, HASH_A)


async def only_one_of_two_changes_is_opened(store: BillingRequestStore) -> None:
    changes = [plan_change(request_hash=name) for name in (HASH_A, HASH_B)]
    outcomes = await asyncio.gather(
        *(store.open_plan_change(change, replaces=None) for change in changes),
        return_exceptions=True,
    )
    opened = [change for change, out in zip(changes, outcomes, strict=True) if out is None]
    assert len(opened) == 1
    assert sum(isinstance(out, ConflictError) for out in outcomes) == 1
    assert await store.get_plan_change("tenant-1") == opened[0]


async def only_one_of_two_workers_gets_the_lease(store: BillingRequestStore) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    leases = [start_sending(change, AT + timedelta(seconds=number)) for number in range(2)]
    outcomes = await asyncio.gather(
        *(store.save_plan_change(lease) for lease in leases), return_exceptions=True
    )
    assert sorted(type(out).__name__ for out in outcomes) in (
        ["DynamoConditionalConflict", "NoneType"],
        ["ConflictError", "NoneType"],
    )


async def an_answer_is_written_once(store: BillingRequestStore) -> None:
    done = await _settled(store)
    with pytest.raises(ConflictError):
        await store.settle_plan_change(done)
    late = settle(plan_change(version=done.version), PlanChangeFailure.PAYMENT_FAILED, AT)
    with pytest.raises(ConflictError):
        await store.settle_plan_change(late)
    with pytest.raises(ConflictError):
        await store.save_plan_change(start_sending(plan_change(version=done.version), AT))
    assert await store.get_plan_change("tenant-1") == done


async def a_joined_request_keeps_the_first_answer(store: BillingRequestStore) -> None:
    done = await _settled(store)
    joined = answer_of(done, HASH_B)
    assert await store.record_plan_change_answer(joined) == joined
    other = joined.model_copy(update={"target_plan_version_id": "farm@1"})
    assert await store.record_plan_change_answer(other) == joined
    assert await store.get_plan_change_answer("tenant-1", HASH_B) == joined


async def wrong_writes_are_value_errors(store: BillingRequestStore) -> None:
    change = plan_change()
    done = settle(change, None, AT)
    with pytest.raises(ValueError):
        await store.open_plan_change(done, replaces=None)
    with pytest.raises(ValueError):
        await store.save_plan_change(done)
    with pytest.raises(ValueError):
        await store.settle_plan_change(change)
    with pytest.raises(ValueError):
        await store.open_plan_change(plan_change(attempt=2), replaces=None)
    foreign = plan_change("tenant-2", attempt=2, version=done.version + 1)
    with pytest.raises(ValueError):
        await store.open_plan_change(foreign, replaces=done)
    with pytest.raises(ValueError):
        await store.open_plan_change(change, replaces=None, audit=decision("audit_1", "tenant-2"))
    assert await store.get_plan_change("tenant-1") is None
    await store.open_plan_change(change, replaces=None)
    with pytest.raises(ValueError):
        await store.open_plan_change(
            plan_change(request_hash=HASH_B),
            replaces=None,
            audit=decision("audit_2", "tenant-2"),
        )
    with pytest.raises(ValueError):
        await store.settle_plan_change(
            settle(plan_change(version=5), None, AT), audit=decision("audit_3", "tenant-2")
        )


def _declined(request_hash: str) -> PlanChangeAnswer:
    closed = settle(plan_change(), PlanChangeFailure.PAYMENT_FAILED, AT)
    return answer_of(closed, request_hash)


async def an_answered_request_is_never_opened(store: BillingRequestStore) -> None:
    await store.record_plan_change_answer(_declined(HASH_A))
    with pytest.raises(ConflictError):
        await store.open_plan_change(plan_change(), replaces=None, audit=decision("audit_1"))
    assert await store.get_plan_change("tenant-1") is None
    assert await store.audit_events("tenant-1") == ()
    done = await _settled(store, request_hash=HASH_B)
    with pytest.raises(ConflictError):
        await store.open_plan_change(
            plan_change(attempt=2, version=done.version + 1),
            replaces=done,
            audit=decision("audit_2"),
        )
    assert await store.get_plan_change("tenant-1") == done
    assert await store.audit_events("tenant-1") == ()


async def settling_an_answered_request_keeps_the_first_answer(
    store: BillingRequestStore,
) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    first = _declined(HASH_A)
    await store.plant_answer(first)
    done = settle(change, None, AT)
    assert await store.settle_plan_change(done, audit=decision("audit_1")) == first
    assert await store.get_plan_change("tenant-1") == done
    assert await store.get_plan_change_answer("tenant-1", HASH_A) == first
    events = await store.audit_events("tenant-1")
    assert [event.event_id for event in events] == ["audit_1"]


async def a_stale_settle_of_an_answered_request_writes_nothing(
    store: BillingRequestStore,
) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    sending = start_sending(change, AT)
    await store.save_plan_change(sending)
    first = _declined(HASH_A)
    await store.plant_answer(first)
    other_attempt = plan_change(attempt=2, version=sending.version)
    for stale in (change, other_attempt):
        with pytest.raises(ConflictError):
            await store.settle_plan_change(settle(stale, None, AT), audit=decision("audit_1"))
    assert await store.get_plan_change("tenant-1") == sending
    assert await store.get_plan_change_answer("tenant-1", HASH_A) == first
    assert await store.audit_events("tenant-1") == ()


async def no_answer_is_recorded_while_its_change_is_open(store: BillingRequestStore) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None)
    with pytest.raises(ConflictError):
        await store.record_plan_change_answer(_declined(HASH_A))
    assert await store.get_plan_change_answer("tenant-1", HASH_A) is None
    assert await store.get_plan_change("tenant-1") == change
    other = _declined(HASH_B)
    assert await store.record_plan_change_answer(other) == other
    assert await store.get_plan_change_answer("tenant-1", HASH_B) == other
    done = settle(change, None, AT)
    first = await store.settle_plan_change(done)
    assert await store.record_plan_change_answer(_declined(HASH_A)) == first
    assert await store.get_plan_change_answer("tenant-1", HASH_A) == first


async def a_stored_answer_is_returned_while_its_change_is_open(
    store: BillingRequestStore,
) -> None:
    await store.open_plan_change(plan_change(), replaces=None)
    first = _declined(HASH_A)
    await store.plant_answer(first)
    later = first.model_copy(update={"target_plan_version_id": "farm@1"})
    assert await store.record_plan_change_answer(later) == first


async def changes_and_decisions_are_audited(store: BillingRequestStore) -> None:
    change = plan_change()
    await store.open_plan_change(change, replaces=None, audit=decision("audit_1"))
    with pytest.raises(ConflictError):
        await store.open_plan_change(
            plan_change(request_hash=HASH_B), replaces=None, audit=decision("audit_2")
        )
    await store.settle_plan_change(settle(change, None, AT), audit=decision("audit_3"))
    await store.record_billing_decision(decision("audit_4"))
    events = {event.event_id for event in await store.audit_events("tenant-1")}
    assert events == {"audit_1", "audit_3", "audit_4"}


async def a_spent_provider_key_is_advanced_once(store: BillingRequestStore) -> None:
    customer, checkout = ProviderKeyPurpose.CUSTOMER, ProviderKeyPurpose.CHECKOUT
    assert await store.get_key_attempt("tenant-1", customer) == 1
    await asyncio.gather(
        *(store.advance_key_attempt("tenant-1", customer, spent=1) for _ in range(3))
    )
    assert await store.get_key_attempt("tenant-1", customer) == 2
    await store.advance_key_attempt("tenant-1", customer, spent=2)
    await store.advance_key_attempt("tenant-1", customer, spent=1)
    assert await store.get_key_attempt("tenant-1", customer) == 3
    assert await store.get_key_attempt("tenant-1", checkout) == 1
    assert await store.get_key_attempt("tenant-2", customer) == 1


BILLING_REQUEST_CONTRACT: tuple[Scenario, ...] = (
    an_open_change_is_read_back,
    every_field_survives_the_store,
    an_open_change_is_never_replaced,
    an_answered_change_is_followed_by_the_next_attempt,
    only_one_of_two_changes_is_opened,
    only_one_of_two_workers_gets_the_lease,
    an_answer_is_written_once,
    a_joined_request_keeps_the_first_answer,
    an_answered_request_is_never_opened,
    settling_an_answered_request_keeps_the_first_answer,
    a_stale_settle_of_an_answered_request_writes_nothing,
    no_answer_is_recorded_while_its_change_is_open,
    a_stored_answer_is_returned_while_its_change_is_open,
    wrong_writes_are_value_errors,
    changes_and_decisions_are_audited,
    a_spent_provider_key_is_advanced_once,
)
