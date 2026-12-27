import asyncio
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from functools import partial
from typing import Protocol

import pytest

from limnopulse_core.core.errors import (
    AuthError,
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    NotFoundError,
)
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    BillingBasis,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    EnforcementMode,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    InvoiceFacts,
    InvoiceState,
    ProviderEventStatus,
    ProviderEvidence,
    StopKind,
    SubscriptionEnd,
    SubscriptionFacts,
    assign_plan,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.billing_audit import (
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.plans import LAUNCH_CATALOG, parse_enterprise_plan_version
from limnopulse_core.domain.sms_budget import (
    SMS_RESERVATION_TRANSITIONS,
    SmsCountry,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservationState,
    record_accepted,
    record_ambiguous,
    record_not_charged,
    release_before_call,
    settle_cost,
    start_provider_call,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import (
    BilledTenantRegistry,
    BillingAccountRepository,
    BillingProvider,
    CheckoutRequest,
    CheckoutState,
    OpenCheckout,
    OpenCheckoutRepository,
    PlanChangeRequest,
    PlanState,
    PlanVersionRepository,
    ProviderCustomerDirectory,
    ProviderEvent,
    ProviderEventReceiptRepository,
    ScheduledPlan,
    SmsBudgetRepository,
    UsageCounterRepository,
)
from tests.support.billing_strategies import day

PROVIDER = "provider"
OTHER_PROVIDER = "other"
PERIOD = "2027-01"
NEXT_PERIOD = "2027-02"
AT = day(2)
AFTER_THE_TRIAL = day(60)
FARM = LAUNCH_CATALOG[2]
SMS = SmsRequest("BR", frozenset(SmsCountry), 5)
STATES = SmsReservationState
SAVED_TRANSITIONS: Mapping[SmsReservationState, Callable[[SmsLedger], SmsLedger]] = {
    STATES.RELEASED: release_before_call,
    STATES.ACCEPTED: record_accepted,
    STATES.AMBIGUOUS: record_ambiguous,
    STATES.NOT_CHARGED: record_not_charged,
    STATES.SETTLED: lambda ledger: settle_cost(ledger, 2),
}


class BillingStore(
    BillingAccountRepository,
    BilledTenantRegistry,
    OpenCheckoutRepository,
    PlanVersionRepository,
    ProviderCustomerDirectory,
    ProviderEventReceiptRepository,
    SmsBudgetRepository,
    UsageCounterRepository,
    Protocol,
):
    def seed_new_tenant(self, tenant_id: str) -> None: ...

    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None: ...

    async def audit_events(self, tenant_id: str) -> Sequence[BillingAuditEvent]: ...


def audit_event(**changes: object) -> BillingAuditEvent:
    values: dict[str, object] = {
        "event_id": new_billing_audit_event_id(),
        "tenant_id": "tenant-1",
        "actor_type": BillingAuditActor.WORKER,
        "actor_id": "billing-worker",
        "action": "billing.status_changed",
        "source": "reconciliation",
        "resource_type": BillingAuditResource.ACCOUNT,
        "resource_id": "tenant-1",
        "before_status": "restricted",
        "after_status": "suspended",
        "provider_evidence": ("sub_1", "in_1"),
        "occurred_at": day(1),
    }
    return BillingAuditEvent.model_validate({**values, **changes})


async def _opened(store: BillingStore, tenant_id: str = "tenant-1") -> BillingAccount:
    account = open_account(tenant_id, EnforcementMode.ENFORCE, day(0))
    await store.create_billing_account(account, project_snapshot(account, None, day(0)))
    return account


async def account_is_created_once_with_its_snapshot(store: BillingStore) -> None:
    assert await store.get_billing_account("tenant-1") is None
    assert await store.get_entitlement_snapshot("tenant-1") is None
    account = await _opened(store)
    with pytest.raises(ConflictError):
        await _opened(store)

    snapshot = await store.get_entitlement_snapshot("tenant-1", consistent=True)
    assert await store.get_billing_account("tenant-1") == account
    assert snapshot == project_snapshot(account, None, day(0))


async def account_write_requires_the_version_it_read(store: BillingStore) -> None:
    account = await _opened(store)
    before = await store.get_entitlement_snapshot("tenant-1", consistent=True)
    assigned = assign_plan(account, "farm@1", day(3))
    snapshot = project_snapshot(assigned, before, day(3))
    saved = await store.save_billing_account(assigned, snapshot, expected_version=1)

    assert saved.version == 2
    assert await store.get_billing_account("tenant-1") == saved
    late = assign_plan(account, "pro@1", day(4))
    with pytest.raises(ConflictError):
        await store.save_billing_account(
            late, project_snapshot(late, before, day(4)), expected_version=1
        )
    assert await store.get_billing_account("tenant-1") == saved
    assert await store.get_entitlement_snapshot("tenant-1", consistent=True) == snapshot


async def provider_customer_is_linked_once(store: BillingStore) -> None:
    await _opened(store)
    await _opened(store, "tenant-2")
    linked = await store.link_provider_customer("tenant-1", PROVIDER, "cus_1", expected_version=1)

    assert (linked.provider_customer_id, linked.version) == ("cus_1", 2)
    assert await store.get_billing_account("tenant-1") == linked
    assert await store.find_customer_tenant(PROVIDER, "cus_1") == "tenant-1"
    assert await store.find_customer_tenant(PROVIDER, "cus_2") is None
    for tenant_id, customer, version in (
        ("tenant-1", "cus_2", 2),
        ("tenant-2", "cus_1", 1),
        ("tenant-2", "cus_3", 9),
    ):
        with pytest.raises(ConflictError):
            await store.link_provider_customer(
                tenant_id, PROVIDER, customer, expected_version=version
            )
    assert await store.find_customer_tenant(PROVIDER, "cus_3") is None


async def registry_lists_every_billed_tenant_in_pages(store: BillingStore) -> None:
    for number in range(5):
        await _opened(store, f"tenant-{number}")
    seen: list[str] = []
    cursor = None
    while True:
        page = await store.list_billed_tenants(cursor=cursor, limit=2)
        assert len(page.tenant_ids) <= 2
        seen.extend(page.tenant_ids)
        cursor = page.next_cursor
        if cursor is None:
            break
    assert sorted(seen) == [f"tenant-{number}" for number in range(5)]


async def recount_requires_the_version_it_read(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    assert await store.get_usage_counter("tenant-1", sites) is None
    await store.change("tenant-1", sites, -1)
    counter = await store.get_usage_counter("tenant-1", sites)
    assert counter is not None
    assert (counter.used, counter.initialized) == (-1, False)
    await store.change("tenant-1", sites, 0)
    with pytest.raises(ConflictError):
        await store.save_recount("tenant-1", sites, read_version=counter.version, counted=2)

    current = await store.get_usage_counter("tenant-1", sites)
    assert current is not None and not current.initialized
    recounted = await store.save_recount("tenant-1", sites, read_version=current.version, counted=2)
    assert (recounted.used, recounted.initialized) == (2, True)
    assert await store.get_usage_counter("tenant-1", sites) == recounted


async def recount_creates_a_counter_that_does_not_exist(store: BillingStore) -> None:
    rules = QuotaDimension.ACTIVE_ALERT_RULES
    created = await store.save_recount("tenant-1", rules, read_version=None, counted=0)

    assert (created.used, created.initialized) == (0, True)
    with pytest.raises(ConflictError):
        await store.save_recount("tenant-1", rules, read_version=None, counted=7)


async def new_tenant_has_every_counter_at_zero(store: BillingStore) -> None:
    store.seed_new_tenant("tenant-1")
    for dimension in COUNTED_DIMENSIONS:
        counter = await store.get_usage_counter("tenant-1", dimension)
        assert counter is not None
        assert (counter.used, counter.initialized) == (0, True)


async def event_receipt_is_recorded_once(store: BillingStore) -> None:
    receipt = ExternalProviderEventReceipt(
        provider=PROVIDER,
        event_id="evt_1",
        event_type="invoice.paid",
        status=ProviderEventStatus.RECEIVED,
        received_at=day(0),
        expires_at=day(30),
    )
    with pytest.raises(NotFoundError):
        await store.settle_event_receipt(receipt)
    assert await store.record_event_receipt(receipt)
    assert not await store.record_event_receipt(receipt)

    settled = receipt.model_copy(
        update={
            "tenant_id": "tenant-1",
            "status": ProviderEventStatus.PROCESSED,
            "reconciliation_version": 4,
        }
    )
    await store.settle_event_receipt(settled)
    assert not await store.record_event_receipt(receipt)
    stored = await store.get_event_receipt(PROVIDER, "evt_1")
    assert stored == settled
    assert stored is not None and stored.reconciliation_version == 4
    assert await store.get_event_receipt(PROVIDER, "evt_2") is None


async def contract_plan_is_written_once(store: BillingStore) -> None:
    document = {
        **FARM.model_dump(mode="json"),
        "plan_key": "enterprise",
        "version": 12,
    }
    plan = parse_enterprise_plan_version(document)
    assert await store.get_plan_version("enterprise@12") is None
    await store.create_enterprise_plan_version(plan)
    with pytest.raises(ConflictError):
        await store.create_enterprise_plan_version(plan)

    stored = await store.get_plan_version("enterprise@12")
    assert stored is not None and stored.digest == plan.digest
    assert await store.get_plan_version("farm@1") == FARM


def _checkout(session_id: str) -> OpenCheckout:
    return OpenCheckout(
        session_id=session_id,
        tenant_id="tenant-1",
        plan_version_id="farm@1",
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        url=f"https://checkout.example/{session_id}",
        expires_at=day(1),
    )


async def only_one_checkout_is_open(store: BillingStore) -> None:
    assert await store.get_open_checkout("tenant-1") is None
    await store.replace_open_checkout(_checkout("cs_1"), expected_session_id=None)
    for expected in (None, "cs_9"):
        with pytest.raises(ConflictError):
            await store.replace_open_checkout(_checkout("cs_2"), expected_session_id=expected)
    await store.replace_open_checkout(_checkout("cs_2"), expected_session_id="cs_1")

    assert await store.get_open_checkout("tenant-1") == _checkout("cs_2")


async def _entitlements(store: BillingStore, tenant_id: str = "tenant-1") -> TenantEntitlements:
    snapshot = await store.get_entitlement_snapshot(tenant_id, consistent=True)
    assert snapshot is not None
    plan = await store.get_plan_version(snapshot.plan_version_id)
    assert plan is not None
    return TenantEntitlements(snapshot, plan)


async def _subscribed(
    store: BillingStore, plan_version_id: str = "farm@1", tenant_id: str = "tenant-1"
) -> TenantEntitlements:
    opened = open_account(tenant_id, EnforcementMode.ENFORCE, day(0))
    account = assign_plan(opened, plan_version_id, day(0))
    await store.create_billing_account(account, project_snapshot(account, None, day(0)))
    return await _entitlements(store, tenant_id)


async def _moved(
    store: BillingStore, change: Callable[[BillingAccount], BillingAccount]
) -> TenantEntitlements:
    account = await store.get_billing_account("tenant-1")
    before = await store.get_entitlement_snapshot("tenant-1", consistent=True)
    assert account is not None
    moved = change(account)
    await store.save_billing_account(
        moved, project_snapshot(moved, before, day(1)), expected_version=account.version
    )
    return await _entitlements(store)


async def _on_plan(store: BillingStore, plan_version_id: str) -> TenantEntitlements:
    return await _moved(store, lambda account: assign_plan(account, plan_version_id, day(1)))


def _stopped(account: BillingAccount) -> BillingAccount:
    facts = BillingFacts(
        basis=BillingBasis.TRIAL,
        trial_started_at=day(0),
        stopped_at=day(1),
        stop_kind=StopKind.SUSPENDED,
    )
    return account.model_copy(update={"facts": facts, "updated_at": day(1)})


async def _attempt(
    store: BillingStore,
    entitlements: TenantEntitlements,
    reservation_id: str,
    period: str = PERIOD,
    request: SmsRequest = SMS,
    at: datetime = AT,
) -> SmsLedger | SmsDenial:
    return await store.reserve_sms_budget(
        entitlements.snapshot.tenant_id, period, reservation_id, entitlements, request, at=at
    )


async def _reserved(
    store: BillingStore,
    entitlements: TenantEntitlements,
    reservation_id: str,
    period: str = PERIOD,
) -> SmsLedger:
    ledger = await _attempt(store, entitlements, reservation_id, period)
    assert isinstance(ledger, SmsLedger)
    return ledger


async def _ledger(store: BillingStore, reservation_id: str) -> SmsLedger:
    ledger = await store.get_sms_ledger("tenant-1", PERIOD, reservation_id)
    assert ledger is not None
    return ledger


async def _started(
    store: BillingStore, entitlements: TenantEntitlements, reservation_id: str
) -> SmsLedger:
    held = await _ledger(store, reservation_id)
    started = await store.start_sms_call(held, entitlements, at=AT)
    assert isinstance(started, SmsLedger)
    return started


async def _limits(store: BillingStore) -> tuple[str, int, int, int]:
    period = await store.get_sms_budget_period("tenant-1", PERIOD)
    assert period is not None
    return (
        period.plan_version_id,
        period.message_limit,
        period.monetary_limit_minor,
        period.calls_reserved,
    )


async def sms_reservation_identity_is_spent_once(store: BillingStore) -> None:
    farm = await _subscribed(store)
    assert await store.get_sms_budget_period("tenant-1", PERIOD) is None
    first = await _reserved(store, farm, "r1")
    again = await _reserved(store, farm, "r1")
    period = await store.get_sms_budget_period("tenant-1", PERIOD)

    assert again == first
    assert period is not None
    assert (period.calls_reserved, period.monetary_reserved_minor) == (1, 5)
    assert await store.get_sms_ledger("tenant-1", PERIOD, "r2") is None
    stopped = await _moved(store, _stopped)
    assert await _attempt(store, stopped, "r1") == first
    assert await _attempt(store, farm, "r1") == first


async def sms_released_identity_is_not_reserved_again(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    await store.save_sms_ledger(release_before_call(held), expected=held)
    released = await _ledger(store, "r1")

    assert released.reservation.state is SmsReservationState.RELEASED
    assert await _attempt(store, farm, "r1") == released
    assert await _ledger(store, "r1") == released


async def sms_budget_is_never_oversubscribed(store: BillingStore) -> None:
    farm = await _subscribed(store)
    results = [await _attempt(store, farm, f"r{number}") for number in range(12)]

    assert [isinstance(item, SmsLedger) for item in results] == [True] * 10 + [False] * 2
    assert results[-1] is SmsDenial.CALLS_EXHAUSTED


async def sms_concurrent_reservations_stay_within_the_limit(store: BillingStore) -> None:
    farm = await _subscribed(store)
    identities = [f"r{number}" for number in range(30)]

    async def reserve(reservation_id: str) -> SmsLedger:
        result = await _attempt(store, farm, reservation_id)
        if result is SmsDenial.CALLS_EXHAUSTED:
            raise ConflictError("no call is left")
        assert isinstance(result, SmsLedger)
        return result

    writes = [partial(reserve, identity) for identity in identities]
    read = partial(store.get_sms_budget_period, "tenant-1", PERIOD)
    winners = await _race(writes, read, exclusive=False)

    assert len(winners) <= 10
    assert (await _limits(store))[3] == len(winners)
    results = [await _attempt(store, farm, identity) for identity in identities]
    assert sum(isinstance(item, SmsLedger) for item in results) == 10
    assert (await _limits(store))[3] == 10
    assert await _attempt(store, farm, "r30") is SmsDenial.CALLS_EXHAUSTED


async def sms_plan_change_applies_inside_a_period(store: BillingStore) -> None:
    pro = await _subscribed(store, "pro@1")
    for number in range(10):
        await _reserved(store, pro, f"r{number}")
    farm = await _on_plan(store, "farm@1")

    assert await _attempt(store, farm, "r10") is SmsDenial.CALLS_EXHAUSTED
    assert await _limits(store) == ("farm@1", 10, 50, 10)
    starter = await _on_plan(store, "starter@1")
    assert await _attempt(store, starter, "r11") is SmsDenial.NOT_ENTITLED
    assert await _limits(store) == ("starter@1", 0, 0, 10)


async def sms_stale_plan_is_a_conflict(store: BillingStore) -> None:
    pro = await _subscribed(store, "pro@1")
    await _reserved(store, pro, "r1")
    farm = await _on_plan(store, "farm@1")

    with pytest.raises(ConflictError):
        await _attempt(store, pro, "r2")
    assert await store.get_sms_ledger("tenant-1", PERIOD, "r2") is None
    await _reserved(store, farm, "r3")
    with pytest.raises(ConflictError):
        await _attempt(store, pro, "r4")
    assert await _limits(store) == ("farm@1", 10, 50, 2)
    unstored = TenantEntitlements(
        farm.snapshot.model_copy(update={"tenant_id": "tenant-2"}), farm.plan
    )
    with pytest.raises(ConflictError):
        await _attempt(store, unstored, "r1")
    assert await store.get_sms_budget_period("tenant-2", PERIOD) is None


async def sms_suspension_stops_the_start_of_a_reserved_call(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    stopped = await _moved(store, _stopped)

    with pytest.raises(ConflictError):
        await store.start_sms_call(held, farm, at=AT)
    assert await store.start_sms_call(held, stopped, at=AT) is SmsDenial.NOT_ENTITLED
    assert await _ledger(store, "r1") == held
    assert await _attempt(store, stopped, "r2") is SmsDenial.NOT_ENTITLED
    current = await _ledger(store, "r1")
    await store.save_sms_ledger(release_before_call(current), expected=current)
    assert (await _ledger(store, "r1")).reservation.state is SmsReservationState.RELEASED


async def sms_general_save_cannot_start_a_call(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    started = start_provider_call(held, farm, AT)
    assert isinstance(started, SmsLedger)

    for forged in (started, record_accepted(started), settle_cost(started, 2)):
        with pytest.raises(ConflictError):
            await store.save_sms_ledger(forged, expected=held)
    assert await _ledger(store, "r1") == held
    other = await _reserved(store, farm, "r2")
    calling = await _started(store, farm, "r2")
    with pytest.raises(ConflictError):
        await store.save_sms_ledger(started, expected=calling)
    assert (await _ledger(store, "r1")).reservation == held.reservation
    assert other.reservation.state is SmsReservationState.RESERVED


async def sms_write_loses_against_a_concurrent_one(store: BillingStore) -> None:
    farm = await _subscribed(store)
    first = await _reserved(store, farm, "r1")
    second = await _reserved(store, farm, "r2")
    with pytest.raises(ConflictError):
        await store.start_sms_call(first, farm, at=AT)
    with pytest.raises(ConflictError):
        await store.save_sms_ledger(release_before_call(first), expected=first)
    await store.start_sms_call(second, farm, at=AT)
    current = await _ledger(store, "r1")
    await store.save_sms_ledger(release_before_call(current), expected=current)

    started = await _ledger(store, "r2")
    await store.save_sms_ledger(settle_cost(started, 2), expected=started)
    settled = await _ledger(store, "r2")
    assert settled.reservation.state is SmsReservationState.SETTLED
    assert (settled.period.calls_reserved, settled.period.calls_started) == (0, 1)
    assert settled.period.monetary_settled_minor == 2


async def usage_counters_belong_to_one_tenant(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    await store.change("tenant-1", sites, 3)
    first = await store.get_usage_counter("tenant-1", sites)

    assert await store.get_usage_counter("tenant-2", sites) is None
    await store.change("tenant-2", sites, 1)
    second = await store.get_usage_counter("tenant-2", sites)
    assert second is not None and (second.tenant_id, second.used) == ("tenant-2", 1)
    await store.save_recount("tenant-2", sites, read_version=second.version, counted=7)
    assert await store.get_usage_counter("tenant-1", sites) == first


async def open_checkout_belongs_to_one_tenant(store: BillingStore) -> None:
    await store.replace_open_checkout(_checkout("cs_1"), expected_session_id=None)

    assert await store.get_open_checkout("tenant-2") is None
    other = replace(_checkout("cs_2"), tenant_id="tenant-2")
    await store.replace_open_checkout(other, expected_session_id=None)
    assert await store.get_open_checkout("tenant-1") == _checkout("cs_1")
    assert await store.get_open_checkout("tenant-2") == other


async def sms_budget_belongs_to_one_tenant(store: BillingStore) -> None:
    first = await _subscribed(store)
    second = await _subscribed(store, tenant_id="tenant-2")
    for number in range(10):
        await _reserved(store, first, f"r{number}")

    assert await store.get_sms_budget_period("tenant-2", PERIOD) is None
    assert await store.get_sms_ledger("tenant-2", PERIOD, "r0") is None
    ledger = await _reserved(store, second, "r0")
    assert (ledger.period.tenant_id, ledger.period.calls_reserved) == ("tenant-2", 1)
    assert (await _limits(store))[3] == 10


async def sms_budget_belongs_to_one_month(store: BillingStore) -> None:
    farm = await _subscribed(store)
    for number in range(10):
        await _reserved(store, farm, f"r{number}")

    assert await store.get_sms_budget_period("tenant-1", NEXT_PERIOD) is None
    assert await store.get_sms_ledger("tenant-1", NEXT_PERIOD, "r0") is None
    ledger = await _reserved(store, farm, "r0", NEXT_PERIOD)
    assert (ledger.period.period, ledger.period.calls_reserved) == (NEXT_PERIOD, 1)
    assert (await _limits(store))[3] == 10


type Write[T] = Callable[[], Awaitable[T]]


async def _outcome[T](write: Write[T]) -> T | ConflictError:
    try:
        return await write()
    except ConflictError as conflict:
        return conflict


async def _race[T](
    writes: Sequence[Write[T]],
    read: Callable[[], Awaitable[object]],
    *,
    exclusive: bool = True,
    won: Callable[[T], bool] = lambda _: True,
) -> dict[int, T]:
    before = await read()
    results = await asyncio.gather(*(write() for write in writes), return_exceptions=True)
    winners: dict[int, T] = {}
    for index, result in enumerate(results):
        if isinstance(result, BaseException):
            if not isinstance(result, ConflictError):
                raise result
        elif won(result):
            winners[index] = result
    if not winners:
        assert all(isinstance(result, ConflictError) for result in results)
        assert await read() == before
        for index, write in enumerate(writes):
            retried = await _outcome(write)
            if not isinstance(retried, ConflictError) and won(retried):
                winners[index] = retried
        assert 0 in winners
    assert not exclusive or len(winners) == 1
    return winners


async def concurrent_account_creations_keep_one(store: BillingStore) -> None:
    opened = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))
    accounts = [assign_plan(opened, plan, day(0)) for plan in ("farm@1", "pro@1")]

    async def read() -> object:
        return (
            await store.get_billing_account("tenant-1"),
            await store.get_entitlement_snapshot("tenant-1", consistent=True),
        )

    writes = [
        partial(store.create_billing_account, account, project_snapshot(account, None, day(0)))
        for account in accounts
    ]
    (index,) = await _race(writes, read)

    winner = accounts[index]
    assert await read() == (winner, project_snapshot(winner, None, day(0)))


async def concurrent_account_writes_keep_one(store: BillingStore) -> None:
    account = await _opened(store)
    before = await store.get_entitlement_snapshot("tenant-1", consistent=True)
    changes = [assign_plan(account, plan, day(3)) for plan in ("farm@1", "pro@1")]

    async def read() -> object:
        return (
            await store.get_billing_account("tenant-1"),
            await store.get_entitlement_snapshot("tenant-1", consistent=True),
        )

    writes = [
        partial(
            store.save_billing_account,
            change,
            project_snapshot(change, before, day(3)),
            expected_version=1,
        )
        for change in changes
    ]
    ((index, saved),) = (await _race(writes, read)).items()

    assert saved.plan_version_id == changes[index].plan_version_id
    assert await read() == (saved, project_snapshot(changes[index], before, day(3)))


async def concurrent_links_give_a_customer_to_one_tenant(store: BillingStore) -> None:
    tenants = ("tenant-1", "tenant-2")
    accounts = [await _opened(store, tenant_id) for tenant_id in tenants]

    async def read() -> object:
        return (
            [await store.get_billing_account(tenant_id) for tenant_id in tenants],
            await store.find_customer_tenant(PROVIDER, "cus_1"),
        )

    writes = [
        partial(store.link_provider_customer, tenant_id, PROVIDER, "cus_1", expected_version=1)
        for tenant_id in tenants
    ]
    ((index, linked),) = (await _race(writes, read)).items()

    accounts[index] = linked
    assert await read() == (accounts, tenants[index])


async def concurrent_links_give_a_tenant_one_customer(store: BillingStore) -> None:
    await _opened(store)
    customers = ("cus_1", "cus_2")

    async def read() -> object:
        return (
            await store.get_billing_account("tenant-1"),
            [await store.find_customer_tenant(PROVIDER, customer) for customer in customers],
        )

    writes = [
        partial(store.link_provider_customer, "tenant-1", PROVIDER, customer, expected_version=1)
        for customer in customers
    ]
    ((index, linked),) = (await _race(writes, read)).items()

    owners = [None, None]
    owners[index] = "tenant-1"
    assert linked.provider_customer_id == customers[index]
    assert await read() == (linked, owners)


async def concurrent_recounts_keep_one(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    store.seed_new_tenant("tenant-1")
    writes = [
        partial(store.save_recount, "tenant-1", sites, read_version=1, counted=counted)
        for counted in (2, 7)
    ]
    ((_, saved),) = (
        await _race(writes, partial(store.get_usage_counter, "tenant-1", sites))
    ).items()

    assert await store.get_usage_counter("tenant-1", sites) == saved


async def a_recount_does_not_lose_a_concurrent_change(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    store.seed_new_tenant("tenant-1")
    writes: list[Write[object]] = [
        partial(store.save_recount, "tenant-1", sites, read_version=1, counted=5),
        partial(store.change, "tenant-1", sites, 1),
    ]
    read = partial(store.get_usage_counter, "tenant-1", sites)
    winners = await _race(writes, read, exclusive=False)
    counter = await store.get_usage_counter("tenant-1", sites)

    assert counter is not None
    assert counter.used == (5 if 0 in winners else 0) + (1 if 1 in winners else 0)


async def concurrent_changes_are_all_counted(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    store.seed_new_tenant("tenant-1")
    nets = (1, 2, 4, 8, 16)
    writes = [partial(store.change, "tenant-1", sites, net) for net in nets]
    read = partial(store.get_usage_counter, "tenant-1", sites)
    winners = await _race(writes, read, exclusive=False)
    counter = await store.get_usage_counter("tenant-1", sites)

    assert counter is not None
    assert counter.used == sum(nets[index] for index in winners)
    assert counter.version == 1 + len(winners)
    for index, write in enumerate(writes):
        if index not in winners:
            await write()
    counter = await store.get_usage_counter("tenant-1", sites)
    assert counter is not None
    assert (counter.used, counter.version) == (sum(nets), 1 + len(nets))


async def concurrent_event_receipts_record_one(store: BillingStore) -> None:
    receipt = ExternalProviderEventReceipt(
        provider=PROVIDER,
        event_id="evt_1",
        event_type="invoice.paid",
        status=ProviderEventStatus.RECEIVED,
        received_at=day(0),
        expires_at=day(30),
    )
    writes = [partial(store.record_event_receipt, receipt) for _ in range(2)]
    read = partial(store.get_event_receipt, PROVIDER, "evt_1")
    await _race(writes, read, won=bool)

    assert await read() == receipt


async def concurrent_contract_plans_keep_one(store: BillingStore) -> None:
    documents = [
        {**plan.model_dump(mode="json"), "plan_key": "enterprise", "version": 12}
        for plan in LAUNCH_CATALOG[2:4]
    ]
    plans = [parse_enterprise_plan_version(document) for document in documents]
    writes = [partial(store.create_enterprise_plan_version, plan) for plan in plans]
    (index,) = await _race(writes, partial(store.get_plan_version, "enterprise@12"))

    stored = await store.get_plan_version("enterprise@12")
    assert stored is not None and stored.digest == plans[index].digest


async def _checkouts_race(store: BillingStore, expected_session_id: str | None) -> None:
    checkouts = [_checkout(session_id) for session_id in ("cs_2", "cs_3")]
    writes = [
        partial(store.replace_open_checkout, checkout, expected_session_id=expected_session_id)
        for checkout in checkouts
    ]
    (index,) = await _race(writes, partial(store.get_open_checkout, "tenant-1"))

    assert await store.get_open_checkout("tenant-1") == checkouts[index]


async def concurrent_checkouts_keep_one(store: BillingStore) -> None:
    await store.replace_open_checkout(_checkout("cs_1"), expected_session_id=None)
    await _checkouts_race(store, "cs_1")


async def concurrent_first_checkouts_keep_one(store: BillingStore) -> None:
    await _checkouts_race(store, None)


async def sms_concurrent_reservations_of_one_identity_charge_once(store: BillingStore) -> None:
    farm = await _subscribed(store)
    writes = [partial(_attempt, store, farm, "r1") for _ in range(2)]
    read = partial(store.get_sms_budget_period, "tenant-1", PERIOD)
    winners = await _race(writes, read, exclusive=False)
    ledger = await _ledger(store, "r1")

    assert all(result == ledger for result in winners.values())
    assert (ledger.period.calls_reserved, ledger.period.monetary_reserved_minor) == (1, 5)


async def sms_concurrent_starts_call_once(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    writes = [partial(store.start_sms_call, held, farm, at=AT) for _ in range(2)]
    ((_, started),) = (await _race(writes, partial(_ledger, store, "r1"))).items()

    assert isinstance(started, SmsLedger)
    assert await _ledger(store, "r1") == started
    assert (started.period.calls_reserved, started.period.calls_started) == (0, 1)


async def sms_release_and_start_do_not_both_apply(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    released = release_before_call(held)
    writes: list[Write[object]] = [
        partial(store.save_sms_ledger, released, expected=held),
        partial(store.start_sms_call, held, farm, at=AT),
    ]
    ((index, started),) = (await _race(writes, partial(_ledger, store, "r1"))).items()

    assert await _ledger(store, "r1") == (released if index == 0 else started)


async def _in_state(
    store: BillingStore,
    entitlements: TenantEntitlements,
    reservation_id: str,
    state: SmsReservationState,
) -> SmsLedger:
    await _reserved(store, entitlements, reservation_id)
    if state not in (STATES.RESERVED, STATES.RELEASED):
        await _started(store, entitlements, reservation_id)
    if state not in (STATES.RESERVED, STATES.PROVIDER_CALL_STARTED):
        current = await _ledger(store, reservation_id)
        await store.save_sms_ledger(SAVED_TRANSITIONS[state](current), expected=current)
    return await _ledger(store, reservation_id)


async def sms_general_save_follows_the_transition_table(store: BillingStore) -> None:
    pro = await _subscribed(store, "pro@1")
    for state in STATES:
        reservation_id = f"refused-{state.value}"
        await _in_state(store, pro, reservation_id, state)
        listed = SMS_RESERVATION_TRANSITIONS.get(state, frozenset())
        allowed = listed - {STATES.PROVIDER_CALL_STARTED}
        for target in set(STATES) - allowed - {state}:
            current = await _ledger(store, reservation_id)
            forged = SmsLedger(
                current.period, current.reservation.model_copy(update={"state": target})
            )
            with pytest.raises(ConflictError):
                await store.save_sms_ledger(forged, expected=current)
            assert await _ledger(store, reservation_id) == current
        current = await _ledger(store, reservation_id)
        await store.save_sms_ledger(current, expected=current)
        for target in allowed:
            current = await _in_state(store, pro, f"{state.value}-{target.value}", state)
            moved = SAVED_TRANSITIONS[target](current)
            await store.save_sms_ledger(moved, expected=current)
            assert await _ledger(store, f"{state.value}-{target.value}") == moved


async def sms_unchanged_state_cannot_change_the_amounts(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    forged_period = held.period.model_copy(update={"monetary_reserved_minor": 0})
    forged_reservation = held.reservation.model_copy(update={"amount_minor": 1})

    for forged in (
        SmsLedger(forged_period, held.reservation),
        SmsLedger(held.period, forged_reservation),
    ):
        with pytest.raises(ConflictError):
            await store.save_sms_ledger(forged, expected=held)
        assert await _ledger(store, "r1") == held
    await store.save_sms_ledger(held, expected=held)
    assert await _ledger(store, "r1") == held


async def sms_reservation_refuses_the_entitlements_of_another_tenant(
    store: BillingStore,
) -> None:
    await _subscribed(store)
    second = await _subscribed(store, tenant_id="tenant-2")

    with pytest.raises(ConflictError):
        await store.reserve_sms_budget("tenant-1", PERIOD, "r1", second, SMS, at=AT)
    for tenant_id in ("tenant-1", "tenant-2"):
        assert await store.get_sms_budget_period(tenant_id, PERIOD) is None


async def sms_start_refuses_the_entitlements_of_another_tenant(store: BillingStore) -> None:
    first = await _subscribed(store)
    second = await _subscribed(store, tenant_id="tenant-2")
    held = await _reserved(store, first, "r1")

    with pytest.raises(ConflictError):
        await store.start_sms_call(held, second, at=AT)
    assert await _ledger(store, "r1") == held
    assert await store.get_sms_budget_period("tenant-2", PERIOD) is None


HOLDING_MONEY = frozenset(
    {STATES.RESERVED, STATES.PROVIDER_CALL_STARTED, STATES.ACCEPTED, STATES.AMBIGUOUS}
)
NEVER_CALLED = frozenset({STATES.RESERVED, STATES.RELEASED})
UNCHARGED = frozenset({STATES.RELEASED, STATES.NOT_CHARGED})


async def _assert_totals_match_the_ledgers(store: BillingStore, identities: Sequence[str]) -> None:
    ledgers = [await store.get_sms_ledger("tenant-1", PERIOD, item) for item in identities]
    rows = [ledger.reservation for ledger in ledgers if ledger is not None]
    settled = [
        (row.amount_minor, row.settled_minor) for row in rows if row.settled_minor is not None
    ]
    period = await store.get_sms_budget_period("tenant-1", PERIOD)
    assert period is not None
    assert (
        period.calls_reserved,
        period.calls_started,
        period.monetary_reserved_minor,
        period.monetary_settled_minor,
        period.monetary_released_minor,
    ) == (
        sum(row.state is STATES.RESERVED for row in rows),
        sum(row.state not in NEVER_CALLED for row in rows),
        sum(row.amount_minor for row in rows if row.state in HOLDING_MONEY),
        sum(cost for _, cost in settled),
        sum(row.amount_minor for row in rows if row.state in UNCHARGED)
        + sum(max(amount - cost, 0) for amount, cost in settled),
    )


async def _race_on_one_period(
    store: BillingStore, writes: Sequence[Write[object]]
) -> dict[int, object]:
    read = partial(store.get_sms_budget_period, "tenant-1", PERIOD)
    return await _race(writes, read, exclusive=False)


async def sms_concurrent_start_and_reservation_keep_the_totals(store: BillingStore) -> None:
    farm = await _subscribed(store)
    held = await _reserved(store, farm, "r1")
    await _race_on_one_period(
        store,
        [partial(store.start_sms_call, held, farm, at=AT), partial(_attempt, store, farm, "r2")],
    )
    await _assert_totals_match_the_ledgers(store, ("r1", "r2"))
    held = await _reserved(store, farm, "r3")
    await _race_on_one_period(
        store,
        [partial(_attempt, store, farm, "r4"), partial(store.start_sms_call, held, farm, at=AT)],
    )

    await _assert_totals_match_the_ledgers(store, ("r1", "r2", "r3", "r4"))


async def sms_concurrent_settlement_and_reservation_keep_the_totals(
    store: BillingStore,
) -> None:
    farm = await _subscribed(store)
    await _reserved(store, farm, "r1")
    started = await _started(store, farm, "r1")
    settle = partial(store.save_sms_ledger, settle_cost(started, 2), expected=started)
    await _race_on_one_period(store, [settle, partial(_attempt, store, farm, "r2")])
    await _assert_totals_match_the_ledgers(store, ("r1", "r2"))
    await _reserved(store, farm, "r3")
    started = await _started(store, farm, "r3")
    settle = partial(store.save_sms_ledger, settle_cost(started, 2), expected=started)
    await _race_on_one_period(store, [partial(_attempt, store, farm, "r4"), settle])

    await _assert_totals_match_the_ledgers(store, ("r1", "r2", "r3", "r4"))


async def sms_realigning_denial_and_start_keep_the_totals(store: BillingStore) -> None:
    pro = await _subscribed(store, "pro@1")
    identities = [f"r{number}" for number in range(12)]
    for identity in identities[:10]:
        await _reserved(store, pro, identity)
    farm = await _on_plan(store, "farm@1")
    held = await _ledger(store, "r0")
    winners = await _race_on_one_period(
        store,
        [partial(_attempt, store, farm, "r10"), partial(store.start_sms_call, held, farm, at=AT)],
    )
    await _assert_totals_match_the_ledgers(store, identities)
    if 0 in winners:
        assert (await _limits(store))[:3] == ("farm@1", 10, 50)
    await _on_plan(store, "pro@1")
    farm = await _on_plan(store, "farm@1")
    held = await _ledger(store, "r1")
    winners = await _race_on_one_period(
        store,
        [partial(store.start_sms_call, held, farm, at=AT), partial(_attempt, store, farm, "r11")],
    )

    await _assert_totals_match_the_ledgers(store, identities)
    if 1 in winners:
        assert (await _limits(store))[:3] == ("farm@1", 10, 50)


async def sms_reservation_identity_belongs_to_one_month(store: BillingStore) -> None:
    farm = await _subscribed(store)
    await _reserved(store, farm, "r0")
    await _reserved(store, farm, "r1")
    january = await _ledger(store, "r0")
    await _reserved(store, farm, "r0", NEXT_PERIOD)
    assert await store.get_sms_ledger("tenant-1", PERIOD, "r0") == january
    second = await _reserved(store, farm, "r1", NEXT_PERIOD)

    assert (second.reservation.period, second.period.period) == (NEXT_PERIOD, NEXT_PERIOD)
    assert second.period.calls_reserved == 2
    assert await store.get_sms_ledger("tenant-1", NEXT_PERIOD, "r1") == second
    assert (await _limits(store))[3] == 2


async def _assert_request_is_denied(
    store: BillingStore, request: SmsRequest, denial: SmsDenial
) -> None:
    farm = await _subscribed(store)
    await _reserved(store, farm, "r0")

    assert await _attempt(store, farm, "r1", request=request) is denial
    assert await store.get_sms_ledger("tenant-1", PERIOD, "r1") is None
    assert (await _limits(store))[3] == 1


async def sms_reservation_refuses_a_country_that_is_not_ready(store: BillingStore) -> None:
    request = SmsRequest("US", frozenset({SmsCountry.BR}), 5)
    await _assert_request_is_denied(store, request, SmsDenial.COUNTRY_NOT_READY)


async def sms_reservation_refuses_a_price_above_the_cap(store: BillingStore) -> None:
    request = SmsRequest("BR", frozenset(SmsCountry), 6)
    await _assert_request_is_denied(store, request, SmsDenial.PRICE_ABOVE_CAP)


async def _counted(store: BillingStore, dimension: QuotaDimension) -> tuple[str, int, bool, int]:
    counter = await store.get_usage_counter("tenant-1", dimension)
    assert counter is not None
    return counter.dimension, counter.used, counter.initialized, counter.version


async def usage_counters_belong_to_one_dimension(store: BillingStore) -> None:
    sites, devices = QuotaDimension.SITES, QuotaDimension.DEVICES
    await store.change("tenant-1", sites, 3)
    await store.change("tenant-1", devices, 5)
    assert await _counted(store, sites) == (sites, 3, False, 1)
    assert await _counted(store, devices) == (devices, 5, False, 1)
    await store.save_recount("tenant-1", devices, read_version=1, counted=2)

    assert await _counted(store, sites) == (sites, 3, False, 1)
    assert await _counted(store, devices) == (devices, 2, True, 2)


async def changes_keep_a_counter_initialized_and_versioned(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    store.seed_new_tenant("tenant-1")
    await store.change("tenant-1", sites, 1)
    await store.change("tenant-1", sites, 0)

    assert await _counted(store, sites) == (sites, 1, True, 3)
    with pytest.raises(ConflictError):
        await store.save_recount("tenant-1", sites, read_version=2, counted=0)


async def account_save_requires_an_existing_account(store: BillingStore) -> None:
    account = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))
    snapshot = project_snapshot(account, None, day(0))

    with pytest.raises(ConflictError):
        await store.save_billing_account(account, snapshot, expected_version=account.version)
    assert await store.get_billing_account("tenant-1") is None
    assert await store.get_entitlement_snapshot("tenant-1", consistent=True) is None


def _receipt(provider: str) -> ExternalProviderEventReceipt:
    return ExternalProviderEventReceipt(
        provider=provider,
        event_id="evt_1",
        event_type="invoice.paid",
        status=ProviderEventStatus.RECEIVED,
        received_at=day(0),
        expires_at=day(30),
    )


async def event_receipt_belongs_to_one_provider(store: BillingStore) -> None:
    first, second = _receipt(PROVIDER), _receipt(OTHER_PROVIDER)
    assert await store.record_event_receipt(first)
    assert await store.record_event_receipt(second)
    assert await store.get_event_receipt(PROVIDER, "evt_1") == first
    assert await store.get_event_receipt(OTHER_PROVIDER, "evt_1") == second
    processed = second.model_copy(update={"status": ProviderEventStatus.PROCESSED})
    await store.settle_event_receipt(processed)

    assert await store.get_event_receipt(PROVIDER, "evt_1") == first
    assert await store.get_event_receipt(OTHER_PROVIDER, "evt_1") == processed


async def failed_event_receipt_can_be_processed_and_is_then_final(store: BillingStore) -> None:
    received = _receipt(PROVIDER)
    failed = received.model_copy(
        update={"status": ProviderEventStatus.FAILED, "error_code": "retrieval_failed"}
    )
    processed = received.model_copy(update={"status": ProviderEventStatus.PROCESSED})
    assert await store.record_event_receipt(received)
    await store.settle_event_receipt(failed)
    assert await store.get_event_receipt(PROVIDER, "evt_1") == failed
    await store.settle_event_receipt(processed)
    assert await store.get_event_receipt(PROVIDER, "evt_1") == processed

    for late in (failed, received):
        await _outcome(partial(store.settle_event_receipt, late))
        assert await store.get_event_receipt(PROVIDER, "evt_1") == processed


async def provider_customer_belongs_to_one_provider(store: BillingStore) -> None:
    owners = {PROVIDER: "tenant-1", OTHER_PROVIDER: "tenant-2"}
    for provider, tenant_id in owners.items():
        await _opened(store, tenant_id)
        link = partial(
            store.link_provider_customer, tenant_id, provider, "cus_1", expected_version=1
        )
        assert isinstance(await _outcome(link), BillingAccount)

    for provider, tenant_id in owners.items():
        assert await store.find_customer_tenant(provider, "cus_1") == tenant_id


async def a_new_account_has_no_provider_customer(store: BillingStore) -> None:
    account = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))
    snapshot = project_snapshot(account, None, day(0))
    linked = account.model_copy(update={"provider_customer_id": "cus_1"})

    with pytest.raises(ValueError):
        await store.create_billing_account(linked, snapshot)
    assert await store.get_billing_account("tenant-1") is None
    assert await store.get_entitlement_snapshot("tenant-1", consistent=True) is None
    assert (await store.list_billed_tenants(cursor=None, limit=5)).tenant_ids == ()


def _misdescribing(account: BillingAccount) -> list[EntitlementSnapshot]:
    right = project_snapshot(account, None, day(0)).model_copy(update={"snapshot_version": 5})
    return [
        right.model_copy(update=wrong)
        for wrong in (
            {"tenant_id": "tenant-2"},
            {"plan_version_id": "pro@1"},
            {"facts": _stopped(account).facts},
        )
    ]


async def an_account_is_created_with_its_own_snapshot(store: BillingStore) -> None:
    account = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))

    for wrong in _misdescribing(account):
        with pytest.raises(ValueError):
            await store.create_billing_account(account, wrong)
        assert await store.get_billing_account("tenant-1") is None
        assert await store.get_entitlement_snapshot(wrong.tenant_id, consistent=True) is None


async def an_account_is_saved_with_its_own_snapshot(store: BillingStore) -> None:
    account = await _opened(store)
    snapshot = await store.get_entitlement_snapshot("tenant-1", consistent=True)

    for wrong in _misdescribing(account):
        with pytest.raises(ValueError):
            await store.save_billing_account(account, wrong, expected_version=1)
        assert await store.get_billing_account("tenant-1") == account
        assert await store.get_entitlement_snapshot("tenant-1", consistent=True) == snapshot
        assert await store.get_entitlement_snapshot("tenant-2", consistent=True) is None


async def an_account_save_keeps_the_provider_customer(store: BillingStore) -> None:
    account = await _opened(store)
    snapshot = project_snapshot(account, None, day(0))
    unlinked = account.model_copy(update={"provider_customer_id": "cus_9"})
    with pytest.raises(ValueError):
        await store.save_billing_account(unlinked, snapshot, expected_version=1)
    assert await store.get_billing_account("tenant-1") == account
    linked = await store.link_provider_customer("tenant-1", PROVIDER, "cus_1", expected_version=1)

    for customer in (None, "cus_2"):
        changed = linked.model_copy(update={"provider_customer_id": customer})
        with pytest.raises(ValueError):
            await store.save_billing_account(changed, snapshot, expected_version=2)
        with pytest.raises(ConflictError):
            await store.save_billing_account(changed, snapshot, expected_version=1)
        assert await store.get_billing_account("tenant-1") == linked
    assert (await store.save_billing_account(linked, snapshot, expected_version=2)).version == 3


async def a_snapshot_version_names_one_content(store: BillingStore) -> None:
    farm = await _subscribed(store)
    await _on_plan(store, "starter@1")
    account = await store.get_billing_account("tenant-1")
    stored = await store.get_entitlement_snapshot("tenant-1", consistent=True)
    assert account is not None and stored is not None and stored.snapshot_version == 2

    for plan, at in (("pro@1", day(2)), ("pro@1", day(1)), ("starter@1", day(2))):
        moved = assign_plan(account, plan, at)
        reused = project_snapshot(moved, farm.snapshot, day(2))
        assert reused.snapshot_version == 2
        with pytest.raises(ConflictError):
            await store.save_billing_account(moved, reused, expected_version=account.version)
    older = stored.model_copy(update={"snapshot_version": 1})
    with pytest.raises(ConflictError):
        await store.save_billing_account(account, older, expected_version=account.version)

    assert await store.get_billing_account("tenant-1") == account
    touched = account.model_copy(update={"updated_at": day(3)})
    await store.save_billing_account(touched, stored, expected_version=account.version)
    assert await store.get_entitlement_snapshot("tenant-1", consistent=True) == stored


async def _assert_audited(
    store: BillingStore,
    write: Callable[[int, BillingAuditEvent], Awaitable[object]],
    version: int,
    stale: int,
    **changes: object,
) -> None:
    before = {event.event_id for event in await store.audit_events("tenant-1")}
    with pytest.raises(ConflictError):
        await write(stale, audit_event(**changes))
    with pytest.raises(ValueError):
        await write(version, audit_event(**{**changes, "tenant_id": "tenant-2"}))
    assert {event.event_id for event in await store.audit_events("tenant-1")} == before
    assert await store.audit_events("tenant-2") == ()

    recorded = audit_event(**changes)
    await write(version, recorded)
    held = {event.event_id: event for event in await store.audit_events("tenant-1")}
    assert set(held) == {*before, recorded.event_id}
    assert held[recorded.event_id] == recorded
    with pytest.raises(ConflictError):
        await write(version + 1, recorded)
    assert len(await store.audit_events("tenant-1")) == len(held)


async def an_audit_record_is_identified_by_tenant_instant_and_event(store: BillingStore) -> None:
    events = [audit_event()]
    events.append(events[0].model_copy(update={"occurred_at": day(2)}))
    events.append(events[0].model_copy(update={"tenant_id": "tenant-2"}))
    events.append(events[0].model_copy(update={"event_id": new_billing_audit_event_id()}))
    for tenant_id in ("tenant-1", "tenant-2"):
        await _opened(store, tenant_id)
    for event in events:
        account = await store.get_billing_account(event.tenant_id)
        snapshot = await store.get_entitlement_snapshot(event.tenant_id, consistent=True)
        assert account is not None and snapshot is not None
        save = partial(
            store.save_billing_account,
            account,
            snapshot,
            expected_version=account.version,
            audit=event,
        )
        assert isinstance(await _outcome(save), BillingAccount)

    assert len(await store.audit_events("tenant-1")) == 3
    assert list(await store.audit_events("tenant-2")) == [events[2]]


async def an_account_creation_is_audited_with_its_write(store: BillingStore) -> None:
    async def create(version: int, audit: BillingAuditEvent) -> None:
        account = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))
        snapshot = project_snapshot(account, None, day(0))
        await store.create_billing_account(account, snapshot, audit=audit)

    recorded = audit_event()
    with pytest.raises(ValueError):
        await create(1, audit_event(tenant_id="tenant-2"))
    await create(1, recorded)
    with pytest.raises(ConflictError):
        await create(1, audit_event())
    assert list(await store.audit_events("tenant-1")) == [recorded]
    assert list(await store.audit_events("tenant-2")) == []


async def an_account_save_is_audited_with_its_write(store: BillingStore) -> None:
    account = await _opened(store)
    snapshot = project_snapshot(account, None, day(0))

    async def save(version: int, audit: BillingAuditEvent) -> None:
        await store.save_billing_account(account, snapshot, expected_version=version, audit=audit)

    await _assert_audited(store, save, 1, 7)


async def a_customer_link_is_audited_with_its_write(store: BillingStore) -> None:
    await _opened(store)

    async def link(version: int, audit: BillingAuditEvent) -> None:
        await store.link_provider_customer(
            "tenant-1", PROVIDER, "cus_1", expected_version=version, audit=audit
        )

    await _assert_audited(store, link, 1, 7)


async def a_recount_is_audited_with_its_write(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    store.seed_new_tenant("tenant-1")

    async def recount(version: int, audit: BillingAuditEvent) -> None:
        await store.save_recount("tenant-1", sites, read_version=version, counted=2, audit=audit)

    await _assert_audited(
        store,
        recount,
        1,
        7,
        action="billing.usage_recounted",
        resource_type=BillingAuditResource.USAGE_COUNTER,
        resource_id="sites",
        before_status="-1",
        after_status="2",
    )


async def a_write_with_a_recorded_event_changes_nothing(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    recorded = audit_event()
    await store.save_recount("tenant-1", sites, read_version=None, counted=1, audit=recorded)
    assert list(await store.audit_events("tenant-1")) == [recorded]
    account = open_account("tenant-1", EnforcementMode.ENFORCE, day(0))
    snapshot = project_snapshot(account, None, day(0))
    with pytest.raises(ConflictError):
        await store.create_billing_account(account, snapshot, audit=recorded)
    assert await store.get_billing_account("tenant-1") is None
    assert await store.get_entitlement_snapshot("tenant-1", consistent=True) is None
    assert (await store.list_billed_tenants(cursor=None, limit=5)).tenant_ids == ()

    await store.create_billing_account(account, snapshot)
    writes: tuple[Write[object], ...] = (
        partial(store.save_billing_account, account, snapshot, expected_version=1, audit=recorded),
        partial(
            store.link_provider_customer,
            "tenant-1",
            PROVIDER,
            "cus_1",
            expected_version=1,
            audit=recorded,
        ),
        partial(store.save_recount, "tenant-1", sites, read_version=1, counted=2, audit=recorded),
    )
    counter = await store.get_usage_counter("tenant-1", sites)
    for write in writes:
        with pytest.raises(ConflictError):
            await write()
        assert await store.get_billing_account("tenant-1") == account
        assert await store.find_customer_tenant(PROVIDER, "cus_1") is None
        assert await store.get_usage_counter("tenant-1", sites) == counter


async def sms_save_never_writes_another_ledger(store: BillingStore) -> None:
    farm = await _subscribed(store)
    second = await _subscribed(store, tenant_id="tenant-2")
    for held, period in ((farm, PERIOD), (farm, NEXT_PERIOD), (second, PERIOD)):
        for name in ("r1", "r2"):
            await _reserved(store, held, name, period)
    expected = await _ledger(store, "r1")

    for key in (
        ("tenant-1", PERIOD, "r2"),
        ("tenant-1", NEXT_PERIOD, "r1"),
        ("tenant-2", PERIOD, "r1"),
    ):
        foreign = await store.get_sms_ledger(*key)
        assert foreign is not None
        assert foreign.period.version == expected.period.version
        assert foreign.reservation.state is expected.reservation.state
        with pytest.raises(ConflictError):
            await store.save_sms_ledger(release_before_call(foreign), expected=expected)
        assert await store.get_sms_ledger(*key) == foreign
        if key[:2] != ("tenant-1", PERIOD):
            mixed = replace(
                release_before_call(foreign), reservation=release_before_call(expected).reservation
            )
            with pytest.raises(ConflictError):
                await store.save_sms_ledger(mixed, expected=expected)
            assert await store.get_sms_ledger(*key) == foreign


async def sms_save_advances_the_period_by_one_version(store: BillingStore) -> None:
    expected = await _reserved(store, await _subscribed(store), "r1")
    released = release_before_call(expected)

    for step in (0, 2):
        version = expected.period.version + step
        wrong = replace(released, period=released.period.model_copy(update={"version": version}))
        with pytest.raises(ConflictError):
            await store.save_sms_ledger(wrong, expected=expected)
        assert await _ledger(store, "r1") == expected


async def a_processed_receipt_is_final_in_a_race(store: BillingStore) -> None:
    for number, order in enumerate(((0, 1), (1, 0))):
        received = _receipt(PROVIDER).model_copy(update={"event_id": f"evt_{number}"})
        processed = received.model_copy(update={"status": ProviderEventStatus.PROCESSED})
        failed = received.model_copy(
            update={"status": ProviderEventStatus.FAILED, "error_code": "retrieval_failed"}
        )
        assert await store.record_event_receipt(received)
        both = (processed, failed)
        writes = [partial(store.settle_event_receipt, both[index]) for index in order]
        read = partial(store.get_event_receipt, PROVIDER, received.event_id)
        winners = await _race(writes, read, exclusive=False)
        assert await read() == (processed if order.index(0) in winners else failed)
        await _outcome(partial(store.settle_event_receipt, processed))
        assert await read() == processed
        another = processed.model_copy(update={"reconciliation_version": 7})
        await _outcome(partial(store.settle_event_receipt, another))
        assert await read() == processed


async def a_first_recount_does_not_lose_a_concurrent_change(store: BillingStore) -> None:
    sites = QuotaDimension.SITES
    for tenant_id, order in (("tenant-1", (0, 1)), ("tenant-2", (1, 0))):
        both: tuple[Write[object], Write[object]] = (
            partial(store.save_recount, tenant_id, sites, read_version=None, counted=5),
            partial(store.change, tenant_id, sites, 1),
        )
        read = partial(store.get_usage_counter, tenant_id, sites)
        winners = await _race([both[index] for index in order], read, exclusive=False)
        counter = await store.get_usage_counter(tenant_id, sites)
        assert counter is not None
        if len(winners) == 2:
            assert (counter.used, counter.initialized) == (6, True)
        else:
            assert counter.used == (5 if order.index(0) in winners else 1)


async def _save_and_reservation_keep_the_totals(
    store: BillingStore, target: SmsReservationState
) -> None:
    farm = await _subscribed(store)
    before = STATES.RESERVED if target is STATES.RELEASED else STATES.PROVIDER_CALL_STARTED
    for held, reserved, first in (("r1", "r2", 0), ("r3", "r4", 1)):
        current = await _in_state(store, farm, held, before)
        moved = SAVED_TRANSITIONS[target](current)
        writes: list[Write[object]] = [
            partial(store.save_sms_ledger, moved, expected=current),
            partial(_attempt, store, farm, reserved),
        ]
        winners = await _race_on_one_period(store, [writes[first], writes[1 - first]])
        state = (await _ledger(store, held)).reservation.state
        assert state is (target if first in winners else before)
        await _assert_totals_match_the_ledgers(store, ("r1", "r2", "r3", "r4"))


async def sms_concurrent_release_and_reservation_keep_the_totals(store: BillingStore) -> None:
    await _save_and_reservation_keep_the_totals(store, STATES.RELEASED)


async def sms_concurrent_acceptance_and_reservation_keep_the_totals(store: BillingStore) -> None:
    await _save_and_reservation_keep_the_totals(store, STATES.ACCEPTED)


async def sms_concurrent_ambiguity_and_reservation_keep_the_totals(store: BillingStore) -> None:
    await _save_and_reservation_keep_the_totals(store, STATES.AMBIGUOUS)


async def sms_concurrent_uncharged_call_and_reservation_keep_the_totals(
    store: BillingStore,
) -> None:
    await _save_and_reservation_keep_the_totals(store, STATES.NOT_CHARGED)


async def sms_concurrent_denied_start_and_reservation_keep_the_totals(
    store: BillingStore,
) -> None:
    opened = await _opened(store)
    trial = opened.model_copy(update={"plan_version_id": "farm@1"})
    farm = await _moved(store, lambda _: trial)
    reserve = partial(_attempt, store, farm, at=AFTER_THE_TRIAL)
    for held, reserved, first in (("r1", "r2", 0), ("r3", "r4", 1)):
        current = await reserve(held)
        assert isinstance(current, SmsLedger)
        writes: list[Write[object]] = [
            partial(store.start_sms_call, current, farm, at=AT),
            partial(reserve, reserved),
        ]
        winners = await _race_on_one_period(store, [writes[first], writes[1 - first]])
        assert winners.get(first, SmsDenial.NOT_ENTITLED) is SmsDenial.NOT_ENTITLED
        assert (await _ledger(store, held)).reservation == current.reservation
        await _assert_totals_match_the_ledgers(store, ("r1", "r2", "r3", "r4"))


BILLING_STORE_RACES: tuple[Callable[[BillingStore], Awaitable[None]], ...] = (
    sms_concurrent_reservations_stay_within_the_limit,
    concurrent_account_creations_keep_one,
    concurrent_account_writes_keep_one,
    concurrent_links_give_a_customer_to_one_tenant,
    concurrent_links_give_a_tenant_one_customer,
    concurrent_recounts_keep_one,
    a_recount_does_not_lose_a_concurrent_change,
    concurrent_changes_are_all_counted,
    concurrent_event_receipts_record_one,
    concurrent_contract_plans_keep_one,
    concurrent_checkouts_keep_one,
    concurrent_first_checkouts_keep_one,
    sms_concurrent_reservations_of_one_identity_charge_once,
    sms_concurrent_starts_call_once,
    sms_release_and_start_do_not_both_apply,
    sms_concurrent_start_and_reservation_keep_the_totals,
    sms_concurrent_settlement_and_reservation_keep_the_totals,
    sms_realigning_denial_and_start_keep_the_totals,
    a_processed_receipt_is_final_in_a_race,
    a_first_recount_does_not_lose_a_concurrent_change,
    sms_concurrent_release_and_reservation_keep_the_totals,
    sms_concurrent_acceptance_and_reservation_keep_the_totals,
    sms_concurrent_ambiguity_and_reservation_keep_the_totals,
    sms_concurrent_uncharged_call_and_reservation_keep_the_totals,
    sms_concurrent_denied_start_and_reservation_keep_the_totals,
)

BILLING_STORE_CONTRACT: tuple[Callable[[BillingStore], Awaitable[None]], ...] = (
    account_is_created_once_with_its_snapshot,
    account_write_requires_the_version_it_read,
    provider_customer_is_linked_once,
    registry_lists_every_billed_tenant_in_pages,
    recount_requires_the_version_it_read,
    recount_creates_a_counter_that_does_not_exist,
    new_tenant_has_every_counter_at_zero,
    event_receipt_is_recorded_once,
    contract_plan_is_written_once,
    only_one_checkout_is_open,
    sms_reservation_identity_is_spent_once,
    sms_released_identity_is_not_reserved_again,
    sms_budget_is_never_oversubscribed,
    sms_plan_change_applies_inside_a_period,
    sms_stale_plan_is_a_conflict,
    sms_suspension_stops_the_start_of_a_reserved_call,
    sms_general_save_cannot_start_a_call,
    sms_write_loses_against_a_concurrent_one,
    usage_counters_belong_to_one_tenant,
    open_checkout_belongs_to_one_tenant,
    sms_budget_belongs_to_one_tenant,
    sms_budget_belongs_to_one_month,
    sms_general_save_follows_the_transition_table,
    sms_unchanged_state_cannot_change_the_amounts,
    sms_reservation_refuses_the_entitlements_of_another_tenant,
    sms_start_refuses_the_entitlements_of_another_tenant,
    sms_reservation_identity_belongs_to_one_month,
    sms_reservation_refuses_a_country_that_is_not_ready,
    sms_reservation_refuses_a_price_above_the_cap,
    usage_counters_belong_to_one_dimension,
    changes_keep_a_counter_initialized_and_versioned,
    account_save_requires_an_existing_account,
    event_receipt_belongs_to_one_provider,
    failed_event_receipt_can_be_processed_and_is_then_final,
    provider_customer_belongs_to_one_provider,
    a_new_account_has_no_provider_customer,
    an_account_is_created_with_its_own_snapshot,
    an_account_is_saved_with_its_own_snapshot,
    an_account_save_keeps_the_provider_customer,
    a_snapshot_version_names_one_content,
    an_account_creation_is_audited_with_its_write,
    an_account_save_is_audited_with_its_write,
    a_customer_link_is_audited_with_its_write,
    a_recount_is_audited_with_its_write,
    a_write_with_a_recorded_event_changes_nothing,
    an_audit_record_is_identified_by_tenant_instant_and_event,
    sms_save_never_writes_another_ledger,
    sms_save_advances_the_period_by_one_version,
    *BILLING_STORE_RACES,
)


@dataclass(frozen=True)
class PlacedSubscription:
    subscription_id: str
    price_id: str
    invoice_ids: tuple[str, ...]


class ProviderSubject(Protocol):
    provider: BillingProvider
    signed_payload: bytes
    signature: str
    event: ProviderEvent

    async def seed_paid_subscription(self, provider_customer_id: str) -> SubscriptionFacts: ...

    async def start_period(self, provider_subscription_id: str, start: datetime) -> None: ...

    async def start_next_period(self, provider_subscription_id: str) -> None: ...

    async def cancel_at_period_end(self, provider_subscription_id: str) -> None: ...

    async def checkout_is_expired(self, session_id: str) -> bool: ...

    async def complete_checkout(self, session_id: str) -> None: ...

    async def scheduled_plan_change(
        self, provider_subscription_id: str
    ) -> PlanChangeRequest | None: ...

    def now(self) -> datetime: ...

    async def pass_time(self) -> None: ...

    async def put_subscription(
        self, provider_customer_id: str, wanted: SubscriptionFacts
    ) -> PlacedSubscription: ...

    async def change_subscription(
        self, placed: PlacedSubscription, wanted: SubscriptionFacts
    ) -> PlacedSubscription: ...

    async def portal_customer(self, portal_url: str) -> str: ...

    def sign_event(self, event: ProviderEvent) -> tuple[bytes, str]: ...


def _request(customer: str, plan: str = "farm@1") -> CheckoutRequest:
    return CheckoutRequest(
        tenant_id="tenant-1",
        provider_customer_id=customer,
        plan_version_id=plan,
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        success_url="https://app.example/ok",
        cancel_url="https://app.example/back",
        idempotency_key="tenant-1-request-1",
    )


async def customer_creation_is_idempotent(subject: ProviderSubject) -> None:
    first = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    again = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    other = await subject.provider.create_customer("tenant-2", idempotency_key="k2")

    assert first == again != other


async def checkout_retry_returns_the_same_session(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    first = await subject.provider.open_checkout(_request(customer))
    again = await subject.provider.open_checkout(_request(customer))

    assert first.session_id == again.session_id
    assert first.plan_version_id == "farm@1"
    with pytest.raises(ConflictError):
        await subject.provider.open_checkout(_request(customer, "pro@1"))
    assert not await subject.checkout_is_expired(first.session_id)
    await subject.provider.expire_checkout(first.session_id)
    assert await subject.checkout_is_expired(first.session_id)
    with pytest.raises(NotFoundError):
        await subject.provider.expire_checkout("cs_absent")


async def redirects_use_https(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    for change in ({"success_url": "http://app.example"}, {"cancel_url": "javascript:0"}):
        with pytest.raises(ValueError):
            await subject.provider.open_checkout(replace(_request(customer), **change))
    with pytest.raises(ValueError):
        await subject.provider.open_portal(customer, return_url="http://app.example")


async def evidence_belongs_to_the_customer(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seen = await subject.provider.retrieve_evidence(customer)

    assert (seen.provider_customer_id, seen.subscriptions) == (customer, ())
    assert seen.live_paid_subscriptions == 0
    with pytest.raises(NotFoundError):
        await subject.provider.retrieve_evidence("cus_absent")
    assert await subject.provider.open_portal(customer, return_url="https://app.example")


async def evidence_reports_the_paid_subscription_and_its_invoices(
    subject: ProviderSubject,
) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await subject.seed_paid_subscription(customer)
    seen = await subject.provider.retrieve_evidence(customer)

    assert seeded.invoices
    assert all(invoice.settled_at is not None for invoice in seeded.invoices)
    assert _ordered(seen.subscriptions) == _ordered([seeded])
    assert seen.live_paid_subscriptions == 1


async def plan_change_is_previewed_and_then_scheduled(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await subject.seed_paid_subscription(customer)
    change = PlanChangeRequest(customer, seeded.subscription_id, "starter@1", _period_end(seeded))
    preview = await subject.provider.preview_plan_change(change)

    assert preview.effective_at == change.effective_at
    assert preview.amount_due_minor > 0
    assert preview.currency in BillingCurrency
    assert await subject.scheduled_plan_change(seeded.subscription_id) is None
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change
    with pytest.raises(ConflictError):
        await subject.provider.schedule_plan_change(
            replace(change, target_plan_version_id="farm@1"), idempotency_key="c1"
        )
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change
    with pytest.raises(NotFoundError):
        await subject.provider.preview_plan_change(
            replace(change, target_plan_version_id="starter@99")
        )


async def only_a_signed_event_is_accepted(subject: ProviderSubject) -> None:
    accepted = subject.provider.verify_event(subject.signed_payload, subject.signature)

    assert accepted == subject.event
    assert accepted.livemode is False
    for payload, signature in (
        (subject.signed_payload + b" ", subject.signature),
        (subject.signed_payload, "forged"),
    ):
        with pytest.raises(AuthError):
            subject.provider.verify_event(payload, signature)


def _wanted_invoice(
    name: str,
    number: int,
    state: InvoiceState,
    starts: datetime,
    *,
    failed: bool = False,
    settling: bool = False,
    due_at: datetime | None = None,
    settled_at: datetime | None = None,
) -> InvoiceFacts:
    return InvoiceFacts(
        invoice_id=f"wanted_{name}_{number}",
        state=state,
        is_first=number == 0,
        attempt_failed=failed,
        settling=settling,
        period_end=starts + timedelta(days=30),
        due_at=due_at,
        settled_at=settled_at,
    )


def _wanted_paid(
    name: str, number: int, starts: datetime, *, due_at: datetime | None = None
) -> InvoiceFacts:
    return _wanted_invoice(
        name, number, InvoiceState.PAID, starts, due_at=due_at, settled_at=starts
    )


def _wanted(
    name: str,
    *invoices: InvoiceFacts,
    created_at: datetime,
    ended_at: datetime | None = None,
    end_reason: SubscriptionEnd | None = None,
) -> SubscriptionFacts:
    return SubscriptionFacts(
        subscription_id=f"wanted_{name}",
        price_id="wanted_price",
        plan_version_id="farm@1",
        interval=BillingInterval.MONTH,
        currency=BillingCurrency.BRL,
        created_at=created_at,
        ended_at=ended_at,
        end_reason=end_reason,
        invoices=invoices,
    )


def _retrying(now: datetime) -> SubscriptionFacts:
    ago = partial(_ago, now)
    return _wanted(
        "retrying",
        _wanted_paid("retrying", 0, ago(70)),
        _wanted_paid("retrying", 1, ago(40)),
        _wanted_invoice("retrying", 2, InvoiceState.OPEN, ago(10), failed=True),
        created_at=ago(70),
    )


def _ago(now: datetime, days: int) -> datetime:
    return now.replace(microsecond=0) - timedelta(days=days)


def _ended(now: datetime, reason: SubscriptionEnd) -> SubscriptionFacts:
    ago = partial(_ago, now)
    name = f"ended_{reason.value}"
    invoices = [_wanted_paid(name, 0, ago(90)), _wanted_paid(name, 1, ago(60))]
    ended_at = ago(30)
    if reason is SubscriptionEnd.NON_PAYMENT:
        invoices.append(_wanted_invoice(name, 2, InvoiceState.OPEN, ago(30), failed=True))
        ended_at = ago(20)
    return _wanted(name, *invoices, created_at=ago(90), ended_at=ended_at, end_reason=reason)


def _every_history(now: datetime) -> tuple[SubscriptionFacts, ...]:
    ago = partial(_ago, now)
    settling = _wanted(
        "settling",
        _wanted_paid("settling", 0, ago(35)),
        _wanted_invoice("settling", 1, InvoiceState.OPEN, ago(5), settling=True),
        created_at=ago(35),
    )
    overdue = _wanted(
        "overdue",
        _wanted_paid("overdue", 0, ago(40), due_at=ago(33)),
        _wanted_invoice("overdue", 1, InvoiceState.OPEN, ago(10), due_at=ago(3)),
        created_at=ago(40),
    )
    closed = _wanted(
        "closed",
        _wanted_paid("closed", 0, ago(85)),
        _wanted_invoice(
            "closed",
            1,
            InvoiceState.VOID,
            ago(55),
            failed=True,
            due_at=ago(50),
            settled_at=ago(45),
        ),
        _wanted_invoice("closed", 2, InvoiceState.UNCOLLECTIBLE, ago(25), failed=True),
        created_at=ago(85),
    )
    ended = tuple(_ended(now, reason) for reason in SubscriptionEnd)
    first_year = InvoiceFacts.model_validate(
        {
            **dict(_wanted_paid("yearly", 0, ago(15))),
            "period_end": ago(15) + timedelta(days=365),
        }
    )
    yearly = SubscriptionFacts.model_validate(
        {
            **dict(_wanted("yearly", first_year, created_at=ago(15))),
            "plan_version_id": "pro@1",
            "interval": BillingInterval.YEAR,
        }
    )
    retried = _wanted(
        "retried",
        _wanted_paid("retried", 0, ago(36)),
        _wanted_invoice("retried", 1, InvoiceState.OPEN, ago(6), failed=True, settling=True),
        created_at=ago(36),
    )
    late = _wanted(
        "late",
        _wanted_paid("late", 0, ago(37)),
        _wanted_invoice("late", 1, InvoiceState.OPEN, ago(7), settling=True, due_at=ago(2)),
        created_at=ago(37),
    )
    pending = _wanted(
        "pending",
        _wanted_invoice("pending", 0, InvoiceState.OPEN, ago(1), settling=True),
        created_at=ago(1),
    )
    long = _wanted(
        "long",
        _wanted_paid("long", 0, ago(390)),
        _wanted_invoice("long", 1, InvoiceState.UNCOLLECTIBLE, ago(360), failed=True),
        *(_wanted_paid("long", number, ago(390 - 30 * number)) for number in range(2, 13)),
        created_at=ago(390),
    )
    open_histories = (_retrying(now), settling, overdue, retried, late, pending)
    return (*open_histories, closed, yearly, long, *ended)


def _assigned(wanted: SubscriptionFacts, placed: PlacedSubscription) -> SubscriptionFacts:
    invoices = tuple(
        InvoiceFacts.model_validate({**dict(invoice), "invoice_id": identity})
        for invoice, identity in zip(wanted.invoices, placed.invoice_ids, strict=True)
    )
    identifiers = {"subscription_id": placed.subscription_id, "price_id": placed.price_id}
    return SubscriptionFacts.model_validate({**dict(wanted), **identifiers, "invoices": invoices})


def _ordered(subscriptions: Iterable[SubscriptionFacts]) -> list[SubscriptionFacts]:
    listed = (
        item.model_copy(
            update={"invoices": tuple(sorted(item.invoices, key=lambda held: held.invoice_id))}
        )
        for item in subscriptions
    )
    return sorted(listed, key=lambda item: item.subscription_id)


async def _retrieved(subject: ProviderSubject, customer: str) -> ProviderEvidence:
    before = subject.now()
    seen = await subject.provider.retrieve_evidence(customer)

    assert before <= seen.retrieved_at <= subject.now()
    assert seen.provider_customer_id == customer
    return seen


async def _customers(subject: ProviderSubject) -> tuple[str, str]:
    first = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    second = await subject.provider.create_customer("tenant-2", idempotency_key="k2")
    return first, second


async def evidence_reports_every_invoice_state_and_ending(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    expected = [
        _assigned(wanted, await subject.put_subscription(customer, wanted))
        for wanted in _every_history(subject.now())
    ]
    seen = await _retrieved(subject, customer)

    assert _ordered(seen.subscriptions) == _ordered(expected)


async def evidence_follows_a_change_at_the_provider(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    wanted = _retrying(subject.now())
    placed = await subject.put_subscription(customer, wanted)
    first = await _retrieved(subject, customer)
    assert _ordered(first.subscriptions) == _ordered([_assigned(wanted, placed)])
    await subject.pass_time()
    changed_at = subject.now().replace(microsecond=0)
    assert changed_at > first.retrieved_at

    paid = InvoiceFacts.model_validate(
        {**dict(wanted.invoices[-1]), "state": InvoiceState.PAID, "settled_at": changed_at}
    )
    changed = SubscriptionFacts.model_validate(
        {
            **dict(wanted),
            "ended_at": changed_at,
            "end_reason": SubscriptionEnd.CUSTOMER,
            "invoices": (*wanted.invoices[:-1], paid),
        }
    )
    await subject.change_subscription(placed, changed)
    second = await _retrieved(subject, customer)

    assert _ordered(second.subscriptions) == _ordered([_assigned(changed, placed)])
    await subject.pass_time()
    added_at = subject.now().replace(microsecond=0)
    assert added_at > second.retrieved_at

    last = _wanted_invoice(
        "retrying", 3, InvoiceState.OPEN, changed_at - timedelta(days=30), failed=True
    )
    grown = SubscriptionFacts.model_validate(
        {**dict(changed), "invoices": (*changed.invoices, last)}
    )
    replaced = await subject.change_subscription(placed, grown)
    newer = _wanted("newer", _wanted_paid("newer", 0, added_at), created_at=added_at)
    added = await subject.put_subscription(customer, newer)
    third = await _retrieved(subject, customer)

    assert _ordered(third.subscriptions) == _ordered(
        [_assigned(grown, replaced), _assigned(newer, added)]
    )


async def evidence_lists_only_the_subscriptions_of_the_customer(
    subject: ProviderSubject,
) -> None:
    customers = await _customers(subject)
    now = subject.now()
    histories = (_retrying(now), _ended(now, SubscriptionEnd.OTHER))
    expected = [
        _assigned(wanted, await subject.put_subscription(customer, wanted))
        for customer, wanted in zip(customers, histories, strict=True)
    ]

    for customer, own in zip(customers, expected, strict=True):
        seen = await _retrieved(subject, customer)
        assert _ordered(seen.subscriptions) == _ordered([own])


async def a_subscription_that_never_started_is_left_out(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    now = subject.now()
    first = _wanted_invoice(
        "abandoned", 0, InvoiceState.VOID, _ago(now, 5), settled_at=_ago(now, 4)
    )
    abandoned = _wanted(
        "abandoned",
        first,
        created_at=_ago(now, 5),
        ended_at=_ago(now, 4),
        end_reason=SubscriptionEnd.NON_PAYMENT,
    )
    await subject.put_subscription(customer, abandoned)
    assert (await _retrieved(subject, customer)).subscriptions == ()

    wanted = _retrying(now)
    placed = await subject.put_subscription(customer, wanted)
    seen = await _retrieved(subject, customer)
    assert _ordered(seen.subscriptions) == _ordered([_assigned(wanted, placed)])


async def a_canceled_first_payment_in_process_is_reported(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    now = subject.now()
    wanted = _wanted(
        "canceled",
        _wanted_invoice("canceled", 0, InvoiceState.OPEN, _ago(now, 5), settling=True),
        created_at=_ago(now, 5),
        ended_at=_ago(now, 4),
        end_reason=SubscriptionEnd.CUSTOMER,
    )
    placed = await subject.put_subscription(customer, wanted)
    seen = await _retrieved(subject, customer)

    assert _ordered(seen.subscriptions) == _ordered([_assigned(wanted, placed)])
    assert seen.settling


async def checkout_reports_what_was_requested(subject: ProviderSubject) -> None:
    first_customer, second_customer = await _customers(subject)
    first = await subject.provider.open_checkout(_request(first_customer))
    yearly = replace(
        _request(second_customer, "pro@1"),
        tenant_id="tenant-2",
        interval=BillingInterval.YEAR,
        idempotency_key="tenant-2-request-1",
    )
    opened = await subject.provider.open_checkout(yearly)

    assert (opened.tenant_id, opened.plan_version_id) == ("tenant-2", "pro@1")
    assert (opened.interval, opened.currency) == (BillingInterval.YEAR, BillingCurrency.BRL)
    assert opened.session_id and opened.session_id != first.session_id
    assert opened.url.startswith("https://")
    assert opened.expires_at > subject.now()


async def expiring_a_checkout_leaves_another_open(subject: ProviderSubject) -> None:
    first_customer, second_customer = await _customers(subject)
    first = await subject.provider.open_checkout(_request(first_customer))
    second = await subject.provider.open_checkout(
        replace(
            _request(second_customer),
            tenant_id="tenant-2",
            idempotency_key="tenant-2-request-1",
        )
    )
    await subject.provider.expire_checkout(first.session_id)

    assert await subject.checkout_is_expired(first.session_id)
    assert not await subject.checkout_is_expired(second.session_id)


async def checkout_state_is_read_from_the_provider(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    first = await subject.provider.open_checkout(_request(customer))
    second = await subject.provider.open_checkout(
        replace(_request(customer), idempotency_key="tenant-1-request-2")
    )
    read = subject.provider.read_checkout
    assert await read(first.session_id) is CheckoutState.OPEN
    await subject.provider.expire_checkout(first.session_id)
    await subject.complete_checkout(second.session_id)
    assert await read(first.session_id) is CheckoutState.EXPIRED
    assert await read(second.session_id) is CheckoutState.COMPLETE

    with pytest.raises(ConflictError):
        await subject.provider.expire_checkout(second.session_id)
    assert await read(second.session_id) is CheckoutState.COMPLETE
    with pytest.raises(BillingProviderError) as absent:
        await read("cs_absent")
    assert absent.value.code is BillingProviderErrorCode.OBJECT_MISSING
    assert not absent.value.retryable


async def a_closed_checkout_needs_a_new_key(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    closings = (subject.provider.expire_checkout, subject.complete_checkout)
    for number, close in enumerate(closings):
        request = replace(_request(customer), idempotency_key=f"tenant-1-request-{number}")
        closed = await subject.provider.open_checkout(request)
        await close(closed.session_id)
        with pytest.raises(ConflictError):
            await subject.provider.open_checkout(request)
        opened = await subject.provider.open_checkout(
            replace(request, idempotency_key=f"tenant-1-again-{number}")
        )
        assert opened.session_id != closed.session_id
        assert await subject.provider.read_checkout(opened.session_id) is CheckoutState.OPEN


async def checkout_key_belongs_to_one_tenant(subject: ProviderSubject) -> None:
    first_customer, second_customer = await _customers(subject)
    first = await subject.provider.open_checkout(_request(first_customer))
    second = await subject.provider.open_checkout(
        replace(_request(second_customer), tenant_id="tenant-2")
    )
    assert (first.tenant_id, second.tenant_id) == ("tenant-1", "tenant-2")
    assert first.session_id != second.session_id


async def portal_belongs_to_the_requested_customer(subject: ProviderSubject) -> None:
    for customer in await _customers(subject):
        url = await subject.provider.open_portal(customer, return_url="https://app.example")
        assert await subject.portal_customer(url) == customer


async def plan_change_date_matters_under_one_key(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await subject.seed_paid_subscription(customer)
    effective_at = _period_end(seeded)
    change = PlanChangeRequest(customer, seeded.subscription_id, "starter@1", effective_at)
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")

    with pytest.raises(ConflictError):
        await subject.provider.schedule_plan_change(
            replace(change, effective_at=effective_at + timedelta(days=1)), idempotency_key="c1"
        )
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change


async def a_live_event_is_reported_as_live(subject: ProviderSubject) -> None:
    live = replace(subject.event, event_id="evt_live", livemode=True)
    payload, signature = subject.sign_event(live)

    assert subject.provider.verify_event(payload, signature) == live


def _period_end(seeded: SubscriptionFacts) -> datetime:
    return max(invoice.period_end for invoice in seeded.invoices)


async def _paid(
    subject: ProviderSubject, target: str = "starter@1"
) -> tuple[SubscriptionFacts, PlanChangeRequest]:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await subject.seed_paid_subscription(customer)
    end = _period_end(seeded)
    return seeded, PlanChangeRequest(customer, seeded.subscription_id, target, end)


async def _placed_change(
    subject: ProviderSubject, wanted: SubscriptionFacts
) -> tuple[PlanChangeRequest, PlanChangeRequest]:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    placed = await subject.put_subscription(customer, wanted)
    later = PlanChangeRequest(customer, placed.subscription_id, "pro@1", _period_end(wanted))
    return later, replace(later, effective_at=subject.now().replace(microsecond=0))


async def _refuses(
    subject: ProviderSubject, request: PlanChangeRequest, error: type[Exception], key: str
) -> None:
    before = await subject.scheduled_plan_change(request.provider_subscription_id)
    with pytest.raises(error):
        await subject.provider.preview_plan_change(request)
    with pytest.raises(error):
        await subject.provider.schedule_plan_change(request, idempotency_key=key)
    assert await subject.scheduled_plan_change(request.provider_subscription_id) == before


async def plan_change_belongs_to_the_customer(
    subject: ProviderSubject,
) -> None:
    _, change = await _paid(subject)
    other = await subject.provider.create_customer("tenant-2", idempotency_key="k2")
    absent = replace(change, provider_subscription_id="sub_absent")
    with pytest.raises(NotFoundError):
        await subject.provider.preview_plan_change(absent)
    with pytest.raises(NotFoundError):
        await subject.provider.schedule_plan_change(absent, idempotency_key="r1")
    await _refuses(subject, replace(change, provider_customer_id=other), NotFoundError, "r2")
    await _refuses(
        subject, replace(change, target_plan_version_id="enterprise@9"), NotFoundError, "r3"
    )


async def plan_change_follows_the_billing_period(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject, "pro@1")
    end = change.effective_at
    dates = (
        seeded.created_at - timedelta(days=1),
        subject.now().replace(microsecond=0) + timedelta(days=1),
        end + timedelta(days=1),
    )
    for number, date in enumerate(dates):
        await _refuses(subject, replace(change, effective_at=date), ConflictError, f"r{number}")
    naive = replace(change, effective_at=end.replace(tzinfo=None))
    await _refuses(subject, naive, ValueError, "naive")
    inside = seeded.created_at + timedelta(seconds=1)
    cheaper = replace(change, target_plan_version_id="starter@1", effective_at=inside)
    await _refuses(subject, cheaper, ConflictError, "cheaper")
    await subject.pass_time()
    renewed_at = subject.now().replace(microsecond=0)
    await subject.start_period(seeded.subscription_id, renewed_at)
    stale = replace(change, target_plan_version_id="pro@1", effective_at=inside)
    await _refuses(subject, stale, ConflictError, "stale")
    upgrade = replace(stale, effective_at=renewed_at + timedelta(seconds=1))
    await subject.provider.preview_plan_change(upgrade)


async def an_upgrade_starts_at_once(subject: ProviderSubject) -> None:
    seeded, later = await _paid(subject, "pro@1")
    upgrade = replace(later, effective_at=seeded.created_at + timedelta(seconds=1))
    preview = await subject.provider.preview_plan_change(upgrade)
    assert preview.amount_due_minor > 0
    for _ in range(2):
        await subject.provider.schedule_plan_change(upgrade, idempotency_key="c1")
        seen = await subject.provider.retrieve_evidence(later.provider_customer_id)
        assert [item.plan_version_id for item in seen.subscriptions] == ["pro@1"]
    assert await subject.scheduled_plan_change(seeded.subscription_id) is None


async def an_upgrade_waits_for_the_debt(subject: ProviderSubject) -> None:
    later, upgrade = await _placed_change(subject, _retrying(subject.now()))
    await _refuses(subject, upgrade, ConflictError, "c1")
    await subject.provider.schedule_plan_change(later, idempotency_key="c2")
    assert await subject.scheduled_plan_change(later.provider_subscription_id) == later


async def an_ended_subscription_takes_no_plan_change(subject: ProviderSubject) -> None:
    ended = _ended(subject.now(), SubscriptionEnd.CUSTOMER)
    for number, change in enumerate(await _placed_change(subject, ended)):
        await _refuses(subject, change, ConflictError, f"c{number}")


async def a_new_choice_replaces_the_scheduled_plan_change(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    name = seeded.subscription_id
    schedule = subject.provider.schedule_plan_change
    dearer = replace(change, target_plan_version_id="pro@1")
    await schedule(change, idempotency_key="c1")
    await schedule(dearer, idempotency_key="c2")
    assert await subject.scheduled_plan_change(name) == dearer
    with pytest.raises(ConflictError):
        await schedule(
            replace(dearer, effective_at=seeded.created_at + timedelta(seconds=1)),
            idempotency_key="c3",
        )
    assert await subject.scheduled_plan_change(name) == dearer
    await schedule(replace(change, target_plan_version_id="farm@1"), idempotency_key="c4")
    assert await subject.scheduled_plan_change(name) is None


async def a_removed_plan_change_is_not_confirmed_again(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    schedule = subject.provider.schedule_plan_change
    await schedule(change, idempotency_key="c1")
    await schedule(replace(change, target_plan_version_id="farm@1"), idempotency_key="c2")
    with pytest.raises(ConflictError):
        await schedule(change, idempotency_key="c1")
    assert await subject.scheduled_plan_change(seeded.subscription_id) is None


async def a_choice_that_changes_nothing_leaves_its_key_free(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    kept = replace(change, target_plan_version_id="farm@1")
    await subject.provider.schedule_plan_change(kept, idempotency_key="c1")
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change
    for key in ("c2", "c1"):
        await subject.provider.schedule_plan_change(kept, idempotency_key=key)
        assert await subject.scheduled_plan_change(seeded.subscription_id) is None


async def a_plan_already_in_effect_needs_no_change(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    kept = replace(change, target_plan_version_id="farm@1", effective_at=seeded.created_at)
    await subject.provider.schedule_plan_change(kept, idempotency_key="c1")
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change
    with pytest.raises(ConflictError):
        await subject.provider.schedule_plan_change(kept, idempotency_key="c2")
    assert await subject.scheduled_plan_change(seeded.subscription_id) == change


async def a_request_for_a_passed_boundary_changes_nothing(subject: ProviderSubject) -> None:
    _, change = await _paid(subject)
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    await subject.start_next_period(change.provider_subscription_id)
    entered = await _plan_state(subject, change)
    kept = replace(change, target_plan_version_id="farm@1")
    dearer = replace(change, target_plan_version_id="pro@1")
    await _refuses(subject, kept, ConflictError, "c2")
    await _refuses(subject, dearer, ConflictError, "c3")
    await subject.provider.preview_plan_change(change)
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    assert await _plan_state(subject, change) == entered

    within = replace(dearer, effective_at=change.effective_at + timedelta(milliseconds=500))
    await _refuses(subject, within, ConflictError, "c8")
    upgrade = replace(dearer, effective_at=change.effective_at + timedelta(seconds=1))
    await subject.provider.schedule_plan_change(upgrade, idempotency_key="c4")
    await _refuses(subject, change, ConflictError, "c5")
    later = replace(change, effective_at=entered.period_end)
    await subject.provider.schedule_plan_change(later, idempotency_key="c6")
    await _refuses(subject, dearer, ConflictError, "c7")


async def plan_change_dates_count_whole_seconds(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    precise = replace(change, effective_at=change.effective_at + timedelta(milliseconds=500))
    preview = await subject.provider.preview_plan_change(precise)
    assert preview.effective_at == precise.effective_at
    for request in (precise, change):
        await subject.provider.schedule_plan_change(request, idempotency_key="c1")
        assert await subject.scheduled_plan_change(seeded.subscription_id) == change


async def an_upgrade_starts_at_most_a_minute_ahead(subject: ProviderSubject) -> None:
    _, change = await _paid(subject, "pro@1")
    latest = subject.now() + timedelta(minutes=1)
    late = replace(change, effective_at=latest + timedelta(milliseconds=1))
    await _refuses(subject, late, ConflictError, "c1")
    await subject.provider.schedule_plan_change(
        replace(change, effective_at=latest), idempotency_key="c2"
    )
    seen = await subject.provider.retrieve_evidence(change.provider_customer_id)
    assert [item.plan_version_id for item in seen.subscriptions] == ["pro@1"]
    assert await subject.scheduled_plan_change(change.provider_subscription_id) is None


async def a_replaced_plan_change_is_not_confirmed_again(subject: ProviderSubject) -> None:
    _, change = await _paid(subject)
    dearer = replace(change, target_plan_version_id="pro@1")
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    await subject.provider.schedule_plan_change(dearer, idempotency_key="c2")
    with pytest.raises(ConflictError):
        await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    assert await subject.scheduled_plan_change(change.provider_subscription_id) == dearer
    await subject.provider.schedule_plan_change(change, idempotency_key="c3")
    with pytest.raises(ConflictError):
        await subject.provider.schedule_plan_change(dearer, idempotency_key="c2")
    assert await subject.scheduled_plan_change(change.provider_subscription_id) == change


async def an_upgrade_waits_for_an_uncollectible_debt(subject: ProviderSubject) -> None:
    retrying = _retrying(subject.now())
    invoices = tuple(
        item.model_copy(update={"state": InvoiceState.UNCOLLECTIBLE})
        if item.state is InvoiceState.OPEN
        else item
        for item in retrying.invoices
    )
    _, upgrade = await _placed_change(subject, retrying.model_copy(update={"invoices": invoices}))
    await _refuses(subject, upgrade, ConflictError, "c1")


async def a_never_paid_subscription_takes_no_plan_change(subject: ProviderSubject) -> None:
    unpaid = _wanted(
        "unpaid",
        _wanted_invoice("unpaid", 0, InvoiceState.OPEN, _ago(subject.now(), 1), failed=True),
        created_at=_ago(subject.now(), 1),
    )
    for number, change in enumerate(await _placed_change(subject, unpaid)):
        await _refuses(subject, change, ConflictError, f"c{number}")


async def _plan_state(subject: ProviderSubject, change: PlanChangeRequest) -> PlanState:
    return await subject.provider.read_plan_state(
        change.provider_customer_id, change.provider_subscription_id
    )


async def plan_state_reports_the_running_period(subject: ProviderSubject) -> None:
    seeded, change = await _paid(subject)
    expected = PlanState(
        plan_version_id="farm@1",
        interval=seeded.interval,
        currency=seeded.currency,
        period_end=_period_end(seeded),
        ends_at=None,
        scheduled=None,
    )
    for _ in range(2):
        assert await _plan_state(subject, change) == expected


async def plan_state_reports_a_scheduled_change_until_it_is_removed(
    subject: ProviderSubject,
) -> None:
    _, change = await _paid(subject)
    before = await _plan_state(subject, change)
    change = replace(change, effective_at=before.period_end)
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    scheduled = ScheduledPlan("starter@1", before.period_end)
    assert await _plan_state(subject, change) == replace(before, scheduled=scheduled)
    kept = replace(change, target_plan_version_id="farm@1")
    await subject.provider.schedule_plan_change(kept, idempotency_key="c2")
    assert await _plan_state(subject, change) == before


async def plan_state_follows_a_change_into_effect(subject: ProviderSubject) -> None:
    _, change = await _paid(subject)
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
    await subject.start_next_period(change.provider_subscription_id)
    state = await _plan_state(subject, change)
    assert (state.plan_version_id, state.scheduled) == ("starter@1", None)
    assert state.period_end > change.effective_at
    later = replace(change, target_plan_version_id="pro@1", effective_at=state.period_end)
    await subject.provider.schedule_plan_change(later, idempotency_key="c2")
    scheduled = ScheduledPlan("pro@1", state.period_end)
    assert await _plan_state(subject, change) == replace(state, scheduled=scheduled)
    ends = [state.period_end]
    for _ in range(3):
        await subject.start_next_period(change.provider_subscription_id)
        renewed = await _plan_state(subject, change)
        assert (renewed.plan_version_id, renewed.scheduled) == ("pro@1", None)
        ends.append(renewed.period_end)
    assert ends == sorted(set(ends))


async def plan_state_reports_a_cancellation(subject: ProviderSubject) -> None:
    _, change = await _paid(subject)
    before = await _plan_state(subject, change)
    await subject.cancel_at_period_end(change.provider_subscription_id)
    assert await _plan_state(subject, change) == replace(before, ends_at=before.period_end)
    await _refuses(subject, change, ConflictError, "c1")
    kept = replace(change, target_plan_version_id="farm@1")
    await _refuses(subject, kept, ConflictError, "c2")
    await subject.start_next_period(change.provider_subscription_id)
    with pytest.raises(NotFoundError):
        await _plan_state(subject, change)
    seen = await subject.provider.retrieve_evidence(change.provider_customer_id)
    assert [item.ended_at for item in seen.subscriptions] == [before.period_end]


async def plan_state_belongs_to_the_customer(subject: ProviderSubject) -> None:
    _, change = await _paid(subject)
    other = await subject.provider.create_customer("tenant-2", idempotency_key="k2")
    ended = _ended(subject.now(), SubscriptionEnd.CUSTOMER)
    placed = await subject.put_subscription(other, ended)
    for refused in (
        replace(change, provider_customer_id=other),
        replace(change, provider_customer_id="cus_absent"),
        replace(change, provider_subscription_id="sub_absent"),
        PlanChangeRequest(other, placed.subscription_id, "farm@1", change.effective_at),
    ):
        with pytest.raises(NotFoundError):
            await _plan_state(subject, refused)


async def customer_key_belongs_to_one_tenant(subject: ProviderSubject) -> None:
    await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    with pytest.raises(ConflictError):
        await subject.provider.create_customer("tenant-2", idempotency_key="k1")


async def checkout_refuses_what_cannot_be_sold(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    for refused in (_request("cus_absent"), _request(customer, "enterprise@9")):
        with pytest.raises(NotFoundError):
            await subject.provider.open_checkout(refused)
    with pytest.raises(ValueError):
        await subject.provider.open_checkout(replace(_request(customer), success_url="https://"))
    with pytest.raises(ValueError):
        await subject.provider.open_portal(customer, return_url="https:///x")


BILLING_PROVIDER_CONTRACT: tuple[Callable[[ProviderSubject], Awaitable[None]], ...] = (
    customer_creation_is_idempotent,
    checkout_retry_returns_the_same_session,
    redirects_use_https,
    evidence_belongs_to_the_customer,
    evidence_reports_the_paid_subscription_and_its_invoices,
    plan_change_is_previewed_and_then_scheduled,
    only_a_signed_event_is_accepted,
    evidence_reports_every_invoice_state_and_ending,
    evidence_follows_a_change_at_the_provider,
    evidence_lists_only_the_subscriptions_of_the_customer,
    checkout_reports_what_was_requested,
    expiring_a_checkout_leaves_another_open,
    portal_belongs_to_the_requested_customer,
    plan_change_date_matters_under_one_key,
    a_live_event_is_reported_as_live,
    a_subscription_that_never_started_is_left_out,
    a_canceled_first_payment_in_process_is_reported,
    checkout_state_is_read_from_the_provider,
    a_closed_checkout_needs_a_new_key,
    checkout_key_belongs_to_one_tenant,
    plan_change_belongs_to_the_customer,
    plan_change_follows_the_billing_period,
    an_upgrade_starts_at_once,
    an_upgrade_waits_for_the_debt,
    an_ended_subscription_takes_no_plan_change,
    a_new_choice_replaces_the_scheduled_plan_change,
    a_removed_plan_change_is_not_confirmed_again,
    a_choice_that_changes_nothing_leaves_its_key_free,
    a_plan_already_in_effect_needs_no_change,
    a_request_for_a_passed_boundary_changes_nothing,
    plan_change_dates_count_whole_seconds,
    an_upgrade_starts_at_most_a_minute_ahead,
    a_replaced_plan_change_is_not_confirmed_again,
    an_upgrade_waits_for_an_uncollectible_debt,
    a_never_paid_subscription_takes_no_plan_change,
    plan_state_reports_the_running_period,
    plan_state_reports_a_scheduled_change_until_it_is_removed,
    plan_state_follows_a_change_into_effect,
    plan_state_reports_a_cancellation,
    plan_state_belongs_to_the_customer,
    customer_key_belongs_to_one_tenant,
    checkout_refuses_what_cannot_be_sold,
)
