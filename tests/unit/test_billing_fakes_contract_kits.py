import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, fields, replace
from datetime import datetime

import pytest

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain import billing
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.sms_budget import (
    SmsBudgetPeriod,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservationState,
    new_sms_budget_period,
    reserve_sms,
    start_provider_call,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories import billing as ports
from tests.support.billing_contract_kits import (
    BILLING_PROVIDER_CONTRACT,
    BILLING_STORE_CONTRACT,
    BillingStore,
    ProviderSubject,
    a_recount_does_not_lose_a_concurrent_change,
    checkout_retry_returns_the_same_session,
    concurrent_account_creations_keep_one,
    concurrent_account_writes_keep_one,
    concurrent_changes_are_all_counted,
    concurrent_checkouts_keep_one,
    concurrent_contract_plans_keep_one,
    concurrent_event_receipts_record_one,
    concurrent_first_checkouts_keep_one,
    concurrent_links_give_a_customer_to_one_tenant,
    concurrent_links_give_a_tenant_one_customer,
    concurrent_recounts_keep_one,
    evidence_reports_the_paid_subscription_and_its_invoices,
    open_checkout_belongs_to_one_tenant,
    plan_change_is_previewed_and_then_scheduled,
    sms_budget_belongs_to_one_month,
    sms_budget_belongs_to_one_tenant,
    sms_concurrent_reservations_of_one_identity_charge_once,
    sms_concurrent_reservations_stay_within_the_limit,
    sms_concurrent_starts_call_once,
    sms_general_save_cannot_start_a_call,
    sms_general_save_follows_the_transition_table,
    sms_plan_change_applies_inside_a_period,
    sms_release_and_start_do_not_both_apply,
    sms_released_identity_is_not_reserved_again,
    sms_reservation_refuses_the_entitlements_of_another_tenant,
    sms_stale_plan_is_a_conflict,
    sms_start_refuses_the_entitlements_of_another_tenant,
    sms_suspension_stops_the_start_of_a_reserved_call,
    sms_unchanged_state_cannot_change_the_amounts,
    usage_counters_belong_to_one_tenant,
)
from tests.support.billing_fakes import FakeBillingProvider, InMemoryBillingStore
from tests.support.billing_strategies import day, invoice, subscription

EVENT = ports.ProviderEvent(
    event_id="evt_1",
    event_type="invoice.paid",
    livemode=False,
    created_at=day(0),
    provider_customer_id="cus_1",
    provider_subscription_id="sub_1",
)
STORE_PORTS = (
    ports.EntitlementReader,
    ports.BillingAccountRepository,
    ports.UsageCounterRepository,
    ports.ProviderEventReceiptRepository,
    ports.ProviderCustomerDirectory,
    ports.BilledTenantRegistry,
    ports.PlanVersionRepository,
    ports.OpenCheckoutRepository,
    ports.SmsBudgetRepository,
)


@dataclass
class _Subject:
    provider: FakeBillingProvider
    signed_payload: bytes = b"{}"
    signature: str = "signed"
    event: ports.ProviderEvent = EVENT

    async def seed_paid_subscription(self, provider_customer_id: str) -> billing.SubscriptionFacts:
        paid = billing.InvoiceState.PAID
        seeded = subscription(
            invoice(0, paid, first=True, period_end=30, settled=0),
            invoice(1, paid, period_end=60, settled=30),
        )
        self.provider.subscriptions[provider_customer_id] = [seeded]
        return seeded

    async def checkout_is_expired(self, session_id: str) -> bool:
        return self.provider.checkouts[session_id].expires_at <= self.provider.now

    async def scheduled_plan_change(
        self, provider_subscription_id: str
    ) -> ports.PlanChangeRequest | None:
        return next(
            (
                change
                for change in self.provider.plan_changes.values()
                if change.provider_subscription_id == provider_subscription_id
            ),
            None,
        )


def _subject(provider: FakeBillingProvider) -> _Subject:
    provider.events[(b"{}", "signed")] = EVENT
    return _Subject(provider)


class StaleDefaultReads(InMemoryBillingStore):
    def __init__(self) -> None:
        super().__init__()
        self.previous: dict[str, billing.EntitlementSnapshot | None] = {}

    async def get_entitlement_snapshot(
        self, tenant_id: str, *, consistent: bool = False
    ) -> billing.EntitlementSnapshot | None:
        return (self.snapshots if consistent else self.previous).get(tenant_id)

    async def create_billing_account(
        self, account: billing.BillingAccount, snapshot: billing.EntitlementSnapshot
    ) -> None:
        before = self.snapshots.get(account.tenant_id)
        await super().create_billing_account(account, snapshot)
        self.previous[account.tenant_id] = before

    async def save_billing_account(
        self,
        account: billing.BillingAccount,
        snapshot: billing.EntitlementSnapshot,
        *,
        expected_version: int,
    ) -> billing.BillingAccount:
        before = self.snapshots.get(account.tenant_id)
        saved = await super().save_billing_account(
            account, snapshot, expected_version=expected_version
        )
        self.previous[account.tenant_id] = before
        return saved


@pytest.mark.asyncio
@pytest.mark.parametrize("store", [InMemoryBillingStore, StaleDefaultReads])
@pytest.mark.parametrize("scenario", BILLING_STORE_CONTRACT, ids=lambda item: item.__name__)
async def test_a_correct_store_follows_the_contract(
    scenario: Callable[[BillingStore], Awaitable[None]], store: type[InMemoryBillingStore]
) -> None:
    await scenario(store())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
async def test_the_fake_provider_follows_the_contract(
    scenario: Callable[[ProviderSubject], Awaitable[None]],
) -> None:
    await scenario(_subject(FakeBillingProvider()))


CONFLICTING_WRITES = (
    "change",
    "create_billing_account",
    "create_enterprise_plan_version",
    "link_provider_customer",
    "record_event_receipt",
    "replace_open_checkout",
    "reserve_sms_budget",
    "save_billing_account",
    "save_recount",
    "save_sms_ledger",
    "start_sms_call",
)


@dataclass(eq=False)
class _Flight:
    conflicted: bool = False


class _Conflicts(InMemoryBillingStore):
    def __init__(self, *, last_wins: bool) -> None:
        super().__init__()
        self.last_wins = last_wins
        self.flights: list[_Flight] = []


def _conflicting(method: str) -> Callable[..., Awaitable[object]]:
    async def write(self: _Conflicts, *args: object, **kwargs: object) -> object:
        mine = _Flight(conflicted=bool(self.flights) and not self.last_wins)
        for other in self.flights:
            other.conflicted = True
        self.flights.append(mine)
        try:
            await asyncio.sleep(0)
            if mine.conflicted:
                raise ConflictError("the transaction conflicts with another one")
            return await getattr(InMemoryBillingStore, method)(self, *args, **kwargs)
        finally:
            self.flights.remove(mine)

    return write


ConflictingStore = type(
    "ConflictingStore", (_Conflicts,), {name: _conflicting(name) for name in CONFLICTING_WRITES}
)


@pytest.mark.asyncio
@pytest.mark.parametrize("last_wins", [False, True], ids=["every-side-conflicts", "last-wins"])
@pytest.mark.parametrize("scenario", BILLING_STORE_CONTRACT, ids=lambda item: item.__name__)
async def test_a_store_with_transaction_conflicts_follows_the_contract(
    scenario: Callable[[BillingStore], Awaitable[None]], last_wins: bool
) -> None:
    await scenario(ConflictingStore(last_wins=last_wins))


@pytest.mark.asyncio
@pytest.mark.parametrize(("last_wins", "conflicts"), [(False, 2), (True, 1)])
async def test_the_conflicting_store_makes_overlapping_writes_conflict(
    last_wins: bool, conflicts: int
) -> None:
    store = ConflictingStore(last_wins=last_wins)
    writes = (store.change("tenant-1", QuotaDimension.SITES, net) for net in (1, 2))
    results = await asyncio.gather(*writes, return_exceptions=True)

    assert sum(isinstance(item, ConflictError) for item in results) == conflicts


class ChargesARepeatTwice(InMemoryBillingStore):
    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        existing = await self.get_sms_ledger(tenant_id, period, reservation_id)
        await asyncio.sleep(0)
        if existing is not None:
            return existing
        self._require_snapshot(tenant_id, entitlements)
        stored = await self.get_sms_budget_period(tenant_id, period)
        current = (
            new_sms_budget_period(period, entitlements)
            if stored is None
            else self._aligned(stored, entitlements)
        )
        result = reserve_sms(current, reservation_id, request, entitlements, at)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        elif stored is not None:
            self.sms_periods[(tenant_id, period)] = current
        return result


class FirstCheckoutUnconditional(InMemoryBillingStore):
    async def replace_open_checkout(
        self, checkout: ports.OpenCheckout, *, expected_session_id: str | None
    ) -> None:
        if expected_session_id is not None:
            await super().replace_open_checkout(checkout, expected_session_id=expected_session_id)
            return
        if checkout.tenant_id in self.checkouts:
            raise ConflictError("another checkout session is open")
        await asyncio.sleep(0)
        self.checkouts[checkout.tenant_id] = checkout


class OrphansTheCustomerIndex(InMemoryBillingStore):
    async def link_provider_customer(
        self, tenant_id: str, provider: str, provider_customer_id: str, *, expected_version: int
    ) -> billing.BillingAccount:
        account = self._require_version(tenant_id, expected_version)
        key = (provider, provider_customer_id)
        if account.provider_customer_id is not None or key in self.customers:
            raise ConflictError("the tenant or the provider customer is already linked")
        self.customers[key] = tenant_id
        await asyncio.sleep(0)
        self._require_version(tenant_id, expected_version)
        linked = {"provider_customer_id": provider_customer_id, "version": expected_version + 1}
        self.accounts[tenant_id] = account.model_copy(update=linked)
        return self.accounts[tenant_id]


class SavesAnyUnchangedState(InMemoryBillingStore):
    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        if ledger.reservation.state is expected.reservation.state:
            await self._require_ledger(expected)
            self._store_sms(ledger)
            return
        await super().save_sms_ledger(ledger, expected=expected)


EVERY = "every-tenant"
EVERY_PERIOD = "2000-01"


class NoAlign(InMemoryBillingStore):
    def _aligned(
        self, stored: SmsBudgetPeriod, entitlements: TenantEntitlements
    ) -> SmsBudgetPeriod:
        version = entitlements.snapshot.snapshot_version
        return stored.model_copy(update={"snapshot_version": version})


def _checks_then_writes(method: str) -> type[InMemoryBillingStore]:
    async def raced(self: InMemoryBillingStore, *args: object, **kwargs: object) -> object:
        before = {item.name: dict(getattr(self, item.name)) for item in fields(self)}
        read = InMemoryBillingStore(**{name: dict(held) for name, held in before.items()})
        result = await getattr(InMemoryBillingStore, method)(read, *args, **kwargs)
        await asyncio.sleep(0)
        for name, held in before.items():
            written = getattr(read, name).items()
            getattr(self, name).update({k: v for k, v in written if held.get(k) != v})
        return result

    return type(f"ChecksThenWrites_{method}", (InMemoryBillingStore,), {method: raced})


class ReleasedIdentityReused(InMemoryBillingStore):
    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        key = (tenant_id, period, reservation_id)
        held = self.sms_reservations.get(key)
        if held is not None and held.state is SmsReservationState.RELEASED:
            del self.sms_reservations[key]
        return await super().reserve_sms_budget(
            tenant_id, period, reservation_id, entitlements, request, at=at
        )


class SharedAcrossTenantsAndMonths(InMemoryBillingStore):
    async def get_usage_counter(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> billing.UsageCounter | None:
        counter = await super().get_usage_counter(EVERY, dimension)
        return None if counter is None else counter.model_copy(update={"tenant_id": tenant_id})

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
    ) -> billing.UsageCounter:
        return await super().save_recount(
            EVERY, dimension, read_version=read_version, counted=counted
        )

    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        await super().change(EVERY, dimension, net)

    async def get_open_checkout(self, tenant_id: str) -> ports.OpenCheckout | None:
        return await super().get_open_checkout(EVERY)

    async def replace_open_checkout(
        self, checkout: ports.OpenCheckout, *, expected_session_id: str | None
    ) -> None:
        await super().replace_open_checkout(
            replace(checkout, tenant_id=EVERY), expected_session_id=expected_session_id
        )

    async def get_sms_budget_period(self, tenant_id: str, period: str) -> SmsBudgetPeriod | None:
        shared = await super().get_sms_budget_period(EVERY, EVERY_PERIOD)
        owner = {"tenant_id": tenant_id, "period": period}
        return None if shared is None else shared.model_copy(update=owner)

    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None:
        budget = await self.get_sms_budget_period(tenant_id, period)
        held = self.sms_reservations.get((EVERY, EVERY_PERIOD, reservation_id))
        if budget is None or held is None:
            return None
        owner = {"tenant_id": tenant_id, "period": period}
        return SmsLedger(budget, held.model_copy(update=owner))

    def _store_sms(self, ledger: SmsLedger) -> None:
        owner = {"tenant_id": EVERY, "period": EVERY_PERIOD}
        super()._store_sms(
            SmsLedger(
                ledger.period.model_copy(update=owner),
                ledger.reservation.model_copy(update=owner),
            )
        )


class SavesAnyTransition(InMemoryBillingStore):
    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        await self._require_ledger(expected)
        self._store_sms(ledger)


class ForgetsTheAlignmentOnDenial(InMemoryBillingStore):
    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        before = dict(self.sms_periods)
        result = await super().reserve_sms_budget(
            tenant_id, period, reservation_id, entitlements, request, at=at
        )
        if isinstance(result, SmsDenial):
            self.sms_periods.update(before)
        return result


class AllowsRewinds(InMemoryBillingStore):
    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        await self._require_ledger(expected)
        unstarted = (SmsReservationState.RESERVED, SmsReservationState.RELEASED)
        if expected.reservation.state in unstarted and ledger.reservation.state not in unstarted:
            raise ConflictError("a general save does not start a call")
        self._store_sms(ledger)


class ReserveChecksTheWrongTenant(InMemoryBillingStore):
    def _require_snapshot(self, tenant_id: str, entitlements: TenantEntitlements) -> None:
        super()._require_snapshot(entitlements.snapshot.tenant_id, entitlements)


class StartChecksTheWrongTenant(InMemoryBillingStore):
    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        await self._require_ledger(expected)
        self._require_snapshot(entitlements.snapshot.tenant_id, entitlements)
        owner = {"tenant_id": expected.reservation.tenant_id}
        relabeled = replace(entitlements, snapshot=entitlements.snapshot.model_copy(update=owner))
        result = start_provider_call(expected, relabeled, at)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        return result


class IgnoresTheSnapshotVersion(InMemoryBillingStore):
    def _require_snapshot(self, tenant_id: str, entitlements: TenantEntitlements) -> None:
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("store", "scenario"),
    [
        (NoAlign, sms_plan_change_applies_inside_a_period),
        (ForgetsTheAlignmentOnDenial, sms_plan_change_applies_inside_a_period),
        (SavesAnyTransition, sms_general_save_cannot_start_a_call),
        (
            _checks_then_writes("reserve_sms_budget"),
            sms_concurrent_reservations_stay_within_the_limit,
        ),
        (_checks_then_writes("start_sms_call"), sms_concurrent_starts_call_once),
        (_checks_then_writes("save_sms_ledger"), sms_release_and_start_do_not_both_apply),
        (_checks_then_writes("create_billing_account"), concurrent_account_creations_keep_one),
        (_checks_then_writes("save_billing_account"), concurrent_account_writes_keep_one),
        (
            _checks_then_writes("link_provider_customer"),
            concurrent_links_give_a_customer_to_one_tenant,
        ),
        (_checks_then_writes("save_recount"), concurrent_recounts_keep_one),
        (_checks_then_writes("save_recount"), a_recount_does_not_lose_a_concurrent_change),
        (_checks_then_writes("change"), concurrent_changes_are_all_counted),
        (_checks_then_writes("record_event_receipt"), concurrent_event_receipts_record_one),
        (_checks_then_writes("create_enterprise_plan_version"), concurrent_contract_plans_keep_one),
        (_checks_then_writes("replace_open_checkout"), concurrent_checkouts_keep_one),
        (AllowsRewinds, sms_general_save_follows_the_transition_table),
        (SavesAnyUnchangedState, sms_unchanged_state_cannot_change_the_amounts),
        (ChargesARepeatTwice, sms_concurrent_reservations_of_one_identity_charge_once),
        (FirstCheckoutUnconditional, concurrent_first_checkouts_keep_one),
        (
            _checks_then_writes("replace_open_checkout"),
            concurrent_first_checkouts_keep_one,
        ),
        (
            _checks_then_writes("link_provider_customer"),
            concurrent_links_give_a_tenant_one_customer,
        ),
        (OrphansTheCustomerIndex, concurrent_links_give_a_tenant_one_customer),
        (ReserveChecksTheWrongTenant, sms_reservation_refuses_the_entitlements_of_another_tenant),
        (StartChecksTheWrongTenant, sms_start_refuses_the_entitlements_of_another_tenant),
        (ReleasedIdentityReused, sms_released_identity_is_not_reserved_again),
        (SharedAcrossTenantsAndMonths, usage_counters_belong_to_one_tenant),
        (SharedAcrossTenantsAndMonths, open_checkout_belongs_to_one_tenant),
        (SharedAcrossTenantsAndMonths, sms_budget_belongs_to_one_tenant),
        (SharedAcrossTenantsAndMonths, sms_budget_belongs_to_one_month),
        (IgnoresTheSnapshotVersion, sms_stale_plan_is_a_conflict),
        (IgnoresTheSnapshotVersion, sms_suspension_stops_the_start_of_a_reserved_call),
    ],
)
async def test_the_store_contract_rejects_a_wrong_store(
    store: type[InMemoryBillingStore],
    scenario: Callable[[BillingStore], Awaitable[None]],
) -> None:
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await scenario(store())


class NoSubscriptions(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        return seen.model_copy(update={"subscriptions": ()})


class NeverExpires(FakeBillingProvider):
    async def expire_checkout(self, session_id: str) -> None:
        if session_id not in self.checkouts:
            await super().expire_checkout(session_id)


class NeverSchedules(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        return None


class ReusedKeyOverwrites(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        self.plan_changes[idempotency_key] = request


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("provider", "scenario"),
    [
        (NoSubscriptions, evidence_reports_the_paid_subscription_and_its_invoices),
        (NeverExpires, checkout_retry_returns_the_same_session),
        (NeverSchedules, plan_change_is_previewed_and_then_scheduled),
        (ReusedKeyOverwrites, plan_change_is_previewed_and_then_scheduled),
    ],
)
async def test_the_provider_contract_rejects_a_wrong_provider(
    provider: type[FakeBillingProvider],
    scenario: Callable[[ProviderSubject], Awaitable[None]],
) -> None:
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await scenario(_subject(provider()))


def test_the_fakes_implement_every_port() -> None:
    store = InMemoryBillingStore()

    assert all(isinstance(store, port) for port in STORE_PORTS)
    assert isinstance(FakeBillingProvider(), ports.BillingProvider)


def test_a_provider_event_carries_identifiers_only() -> None:
    assert {field.name for field in fields(EVENT)} == {
        "event_id",
        "event_type",
        "livemode",
        "created_at",
        "provider_customer_id",
        "provider_subscription_id",
    }
