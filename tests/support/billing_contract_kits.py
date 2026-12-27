import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import timedelta
from functools import partial
from typing import Protocol

import pytest

from limnopulse_core.core.errors import AuthError, ConflictError, NotFoundError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    BillingBasis,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    EnforcementMode,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    StopKind,
    SubscriptionFacts,
    assign_plan,
    open_account,
    project_snapshot,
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
    OpenCheckout,
    OpenCheckoutRepository,
    PlanChangeRequest,
    PlanVersionRepository,
    ProviderCustomerDirectory,
    ProviderEvent,
    ProviderEventReceiptRepository,
    SmsBudgetRepository,
    UsageCounterRepository,
)
from tests.support.billing_strategies import day

PROVIDER = "provider"
PERIOD = "2027-01"
NEXT_PERIOD = "2027-02"
AT = day(2)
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
) -> SmsLedger | SmsDenial:
    return await store.reserve_sms_budget(
        entitlements.snapshot.tenant_id, period, reservation_id, entitlements, SMS, at=AT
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
    sms_concurrent_reservations_stay_within_the_limit,
    sms_plan_change_applies_inside_a_period,
    sms_stale_plan_is_a_conflict,
    sms_suspension_stops_the_start_of_a_reserved_call,
    sms_general_save_cannot_start_a_call,
    sms_write_loses_against_a_concurrent_one,
    usage_counters_belong_to_one_tenant,
    open_checkout_belongs_to_one_tenant,
    sms_budget_belongs_to_one_tenant,
    sms_budget_belongs_to_one_month,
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
    sms_general_save_follows_the_transition_table,
    sms_unchanged_state_cannot_change_the_amounts,
    sms_reservation_refuses_the_entitlements_of_another_tenant,
    sms_start_refuses_the_entitlements_of_another_tenant,
)


class ProviderSubject(Protocol):
    provider: BillingProvider
    signed_payload: bytes
    signature: str
    event: ProviderEvent

    async def seed_paid_subscription(self, provider_customer_id: str) -> SubscriptionFacts: ...

    async def checkout_is_expired(self, session_id: str) -> bool: ...

    async def scheduled_plan_change(
        self, provider_subscription_id: str
    ) -> PlanChangeRequest | None: ...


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
    assert seen.subscriptions == (seeded,)
    assert seen.live_paid_subscriptions == 1


async def plan_change_is_previewed_and_then_scheduled(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    seeded = await subject.seed_paid_subscription(customer)
    change = PlanChangeRequest(
        customer, seeded.subscription_id, "starter@1", day(0) + timedelta(days=30)
    )
    preview = await subject.provider.preview_plan_change(change)

    assert preview.effective_at == change.effective_at
    assert preview.amount_due_minor >= 0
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


BILLING_PROVIDER_CONTRACT: tuple[Callable[[ProviderSubject], Awaitable[None]], ...] = (
    customer_creation_is_idempotent,
    checkout_retry_returns_the_same_session,
    redirects_use_https,
    evidence_belongs_to_the_customer,
    evidence_reports_the_paid_subscription_and_its_invoices,
    plan_change_is_previewed_and_then_scheduled,
    only_a_signed_event_is_accepted,
)
