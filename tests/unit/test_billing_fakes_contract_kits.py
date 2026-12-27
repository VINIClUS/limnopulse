import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from unittest.mock import patch

import pytest

from limnopulse_core.core.errors import (
    BillingProviderError,
    BillingProviderErrorCode,
    ConflictError,
    NotFoundError,
    ProviderEventRejected,
    ProviderEventRejection,
)
from limnopulse_core.domain import billing
from limnopulse_core.domain.billing_audit import BillingAuditEvent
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
    PlacedSubscription,
    ProviderSubject,
    a_canceled_first_payment_in_process_is_reported,
    a_choice_that_changes_nothing_leaves_its_key_free,
    a_closed_checkout_needs_a_new_key,
    a_customer_link_is_audited_with_its_write,
    a_first_recount_does_not_lose_a_concurrent_change,
    a_live_event_is_reported_as_live,
    a_never_paid_subscription_takes_no_plan_change,
    a_new_account_has_no_provider_customer,
    a_new_choice_replaces_the_scheduled_plan_change,
    a_plan_already_in_effect_needs_no_change,
    a_processed_receipt_is_final_in_a_race,
    a_recount_does_not_lose_a_concurrent_change,
    a_recount_is_audited_with_its_write,
    a_removed_plan_change_is_not_confirmed_again,
    a_replaced_plan_change_is_not_confirmed_again,
    a_request_for_a_passed_boundary_changes_nothing,
    a_snapshot_version_names_one_content,
    a_subscription_that_never_started_is_left_out,
    a_write_with_a_recorded_event_changes_nothing,
    account_save_requires_an_existing_account,
    an_account_creation_is_audited_with_its_write,
    an_account_is_created_with_its_own_snapshot,
    an_account_is_saved_with_its_own_snapshot,
    an_account_save_is_audited_with_its_write,
    an_account_save_keeps_the_provider_customer,
    an_audit_record_is_identified_by_tenant_instant_and_event,
    an_ended_subscription_takes_no_plan_change,
    an_upgrade_starts_at_most_a_minute_ahead,
    an_upgrade_starts_at_once,
    an_upgrade_waits_for_an_uncollectible_debt,
    an_upgrade_waits_for_the_debt,
    changes_keep_a_counter_initialized_and_versioned,
    checkout_key_belongs_to_one_tenant,
    checkout_refuses_what_cannot_be_sold,
    checkout_reports_what_was_requested,
    checkout_retry_returns_the_same_session,
    checkout_state_is_read_from_the_provider,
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
    customer_key_belongs_to_one_tenant,
    event_receipt_belongs_to_one_provider,
    evidence_follows_a_change_at_the_provider,
    evidence_lists_only_the_subscriptions_of_the_customer,
    evidence_reports_every_invoice_state_and_ending,
    evidence_reports_the_paid_subscription_and_its_invoices,
    expiring_a_checkout_leaves_another_open,
    failed_event_receipt_can_be_processed_and_is_then_final,
    open_checkout_belongs_to_one_tenant,
    plan_change_belongs_to_the_customer,
    plan_change_date_matters_under_one_key,
    plan_change_dates_count_whole_seconds,
    plan_change_follows_the_billing_period,
    plan_change_is_previewed_and_then_scheduled,
    plan_state_belongs_to_the_customer,
    plan_state_follows_a_change_into_effect,
    plan_state_reports_a_cancellation,
    plan_state_reports_a_scheduled_change_until_it_is_removed,
    plan_state_reports_the_running_period,
    portal_belongs_to_the_requested_customer,
    provider_customer_belongs_to_one_provider,
    sms_budget_belongs_to_one_month,
    sms_budget_belongs_to_one_tenant,
    sms_concurrent_acceptance_and_reservation_keep_the_totals,
    sms_concurrent_ambiguity_and_reservation_keep_the_totals,
    sms_concurrent_denied_start_and_reservation_keep_the_totals,
    sms_concurrent_release_and_reservation_keep_the_totals,
    sms_concurrent_reservations_of_one_identity_charge_once,
    sms_concurrent_reservations_stay_within_the_limit,
    sms_concurrent_settlement_and_reservation_keep_the_totals,
    sms_concurrent_start_and_reservation_keep_the_totals,
    sms_concurrent_starts_call_once,
    sms_concurrent_uncharged_call_and_reservation_keep_the_totals,
    sms_general_save_cannot_start_a_call,
    sms_general_save_follows_the_transition_table,
    sms_plan_change_applies_inside_a_period,
    sms_realigning_denial_and_start_keep_the_totals,
    sms_release_and_start_do_not_both_apply,
    sms_released_identity_is_not_reserved_again,
    sms_reservation_identity_belongs_to_one_month,
    sms_reservation_refuses_a_country_that_is_not_ready,
    sms_reservation_refuses_a_price_above_the_cap,
    sms_reservation_refuses_the_entitlements_of_another_tenant,
    sms_save_advances_the_period_by_one_version,
    sms_save_never_writes_another_ledger,
    sms_stale_plan_is_a_conflict,
    sms_start_refuses_the_entitlements_of_another_tenant,
    sms_suspension_stops_the_start_of_a_reserved_call,
    sms_unchanged_state_cannot_change_the_amounts,
    usage_counters_belong_to_one_dimension,
    usage_counters_belong_to_one_tenant,
)
from tests.support.billing_fakes import (
    RETRYABLE_PROVIDER_ERRORS,
    FakeBillingProvider,
    InMemoryBillingStore,
)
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


def _held(
    wanted: billing.SubscriptionFacts, placed: PlacedSubscription
) -> billing.SubscriptionFacts:
    invoices = tuple(
        invoice.model_copy(update={"invoice_id": identity})
        for invoice, identity in zip(wanted.invoices, placed.invoice_ids, strict=True)
    )
    identifiers = {"subscription_id": placed.subscription_id, "price_id": placed.price_id}
    return wanted.model_copy(update={**identifiers, "invoices": invoices})


@dataclass
class _Subject:
    provider: FakeBillingProvider
    signed_payload: bytes = b"{}"
    signature: str = "signed"
    event: ports.ProviderEvent = EVENT
    placements: int = 0

    def now(self) -> datetime:
        return self.provider.now

    async def pass_time(self) -> None:
        self.provider.now += timedelta(minutes=1)

    async def put_subscription(
        self, provider_customer_id: str, wanted: billing.SubscriptionFacts
    ) -> PlacedSubscription:
        self.placements += 1
        number = self.placements
        placed = PlacedSubscription(
            subscription_id=f"sub_p{number}",
            price_id=f"price_p{number}",
            invoice_ids=tuple(f"in_p{number}_{index}" for index in range(len(wanted.invoices))),
        )
        held = self.provider.subscriptions.setdefault(provider_customer_id, [])
        held.append(_held(wanted, placed))
        return placed

    async def change_subscription(
        self, placed: PlacedSubscription, wanted: billing.SubscriptionFacts
    ) -> PlacedSubscription:
        added = range(len(placed.invoice_ids), len(wanted.invoices))
        invoice_ids = (
            *placed.invoice_ids,
            *(f"{placed.subscription_id}_in_{index}" for index in added),
        )
        placed = replace(placed, invoice_ids=invoice_ids)
        for held in self.provider.subscriptions.values():
            held[:] = [
                _held(wanted, placed) if item.subscription_id == placed.subscription_id else item
                for item in held
            ]
        return placed

    async def portal_customer(self, portal_url: str) -> str:
        return portal_url.removeprefix("https://portal.example/")

    def sign_event(self, event: ports.ProviderEvent) -> tuple[bytes, str]:
        payload = event.event_id.encode()
        self.provider.events[(payload, "signed")] = event
        return payload, "signed"

    async def seed_paid_subscription(self, provider_customer_id: str) -> billing.SubscriptionFacts:
        paid = billing.InvoiceState.PAID
        start = (self.provider.now.replace(microsecond=0) - day(0)) / timedelta(days=1)
        seeded = subscription(
            invoice(0, paid, first=True, period_end=start + 0.5, settled=start),
            invoice(1, paid, period_end=start + 30, settled=start + 0.5),
            created=start,
        )
        self.provider.subscriptions[provider_customer_id] = [seeded]
        return seeded

    async def start_period(self, provider_subscription_id: str, start: datetime) -> None:
        self.provider.period_starts[provider_subscription_id] = start

    async def start_next_period(self, provider_subscription_id: str) -> None:
        self.provider.start_next_period(
            self._customer_of(provider_subscription_id), provider_subscription_id
        )

    async def cancel_at_period_end(self, provider_subscription_id: str) -> None:
        self.provider.cancel_at_period_end(provider_subscription_id)

    def _customer_of(self, provider_subscription_id: str) -> str:
        return next(
            customer
            for customer, held in self.provider.subscriptions.items()
            if any(item.subscription_id == provider_subscription_id for item in held)
        )

    async def checkout_is_expired(self, session_id: str) -> bool:
        return self.provider.checkouts[session_id].expires_at <= self.provider.now

    async def complete_checkout(self, session_id: str) -> None:
        self.provider.completed_checkouts.add(session_id)

    async def scheduled_plan_change(
        self, provider_subscription_id: str
    ) -> ports.PlanChangeRequest | None:
        return self.provider.scheduled.get(provider_subscription_id)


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
        self,
        account: billing.BillingAccount,
        snapshot: billing.EntitlementSnapshot,
        *,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        before = self.snapshots.get(account.tenant_id)
        await super().create_billing_account(account, snapshot, audit=audit)
        self.previous[account.tenant_id] = before

    async def save_billing_account(
        self,
        account: billing.BillingAccount,
        snapshot: billing.EntitlementSnapshot,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> billing.BillingAccount:
        before = self.snapshots.get(account.tenant_id)
        saved = await super().save_billing_account(
            account, snapshot, expected_version=expected_version, audit=audit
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


class NewestFirst(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        listed = tuple(
            item.model_copy(update={"invoices": item.invoices[::-1]})
            for item in reversed(seen.subscriptions)
        )
        return seen.model_copy(update={"subscriptions": listed})


class RefusesPastChanges(FakeBillingProvider):
    async def preview_plan_change(
        self, request: ports.PlanChangeRequest
    ) -> ports.PlanChangePreview:
        self._require_future(request)
        return await super().preview_plan_change(request)

    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        self._require_future(request)
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)

    def _require_future(self, request: ports.PlanChangeRequest) -> None:
        if request.effective_at.tzinfo is not None and request.effective_at < self.now:
            raise ConflictError("the change is in the past")


class _RandomNames(_Subject):
    async def put_subscription(
        self, provider_customer_id: str, wanted: billing.SubscriptionFacts
    ) -> PlacedSubscription:
        placed = await super().put_subscription(provider_customer_id, wanted)
        renamed = replace(
            placed,
            subscription_id=f"sub_{_digest(placed.subscription_id)}",
            invoice_ids=tuple(f"in_{_digest(name)}" for name in placed.invoice_ids),
        )
        held = self.provider.subscriptions[provider_customer_id]
        held[-1] = _held(wanted, renamed)
        return renamed


def _digest(name: str) -> str:
    return sha256(name.encode()).hexdigest()[:16]


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
async def test_the_fake_provider_follows_the_contract_between_two_seconds(
    scenario: Callable[[ProviderSubject], Awaitable[None]],
) -> None:
    held = FakeBillingProvider(now=day(60) + timedelta(microseconds=123_456))
    held.events[(b"{}", "signed")] = EVENT
    await scenario(_Subject(held))


@pytest.mark.asyncio
@pytest.mark.parametrize("subject", [_Subject, _RandomNames])
@pytest.mark.parametrize("provider", [NewestFirst, RefusesPastChanges])
@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
async def test_the_contract_accepts_another_order_other_names_and_another_clock(
    scenario: Callable[[ProviderSubject], Awaitable[None]],
    provider: type[FakeBillingProvider],
    subject: type[_Subject],
) -> None:
    held = provider(now=day(60))
    held.events[(b"{}", "signed")] = EVENT
    await scenario(subject(held))


Call = Callable[[FakeBillingProvider], Awaitable[object]]
CHANGE = ports.PlanChangeRequest("cus_1", "sub_a", "starter@1", day(30))
CHECKOUT = ports.CheckoutRequest(
    tenant_id="tenant-1",
    provider_customer_id="cus_1",
    plan_version_id="farm@1",
    interval=billing.BillingInterval.MONTH,
    currency=billing.BillingCurrency.BRL,
    success_url="https://app.example/ok",
    cancel_url="https://app.example/back",
    idempotency_key="request-1",
)
PROVIDER_CALLS: dict[str, Call] = {
    "create_customer": lambda fake: fake.create_customer("tenant-2", idempotency_key="k2"),
    "open_checkout": lambda fake: fake.open_checkout(CHECKOUT),
    "read_checkout": lambda fake: fake.read_checkout("cs_1"),
    "expire_checkout": lambda fake: fake.expire_checkout("cs_1"),
    "open_portal": lambda fake: fake.open_portal("cus_1", return_url="https://app.example"),
    "retrieve_evidence": lambda fake: fake.retrieve_evidence("cus_1"),
    "read_plan_state": lambda fake: fake.read_plan_state("cus_1", "sub_a"),
    "preview_plan_change": lambda fake: fake.preview_plan_change(CHANGE),
    "schedule_plan_change": lambda fake: fake.schedule_plan_change(CHANGE, idempotency_key="c1"),
}


NAMES_MISSING_OBJECTS = ("expire_checkout", "read_plan_state", "retrieve_evidence")


@pytest.mark.asyncio
@pytest.mark.parametrize("code", BillingProviderErrorCode)
@pytest.mark.parametrize("name", PROVIDER_CALLS)
async def test_the_fake_fails_the_next_call_once_and_changes_nothing(
    name: str, code: BillingProviderErrorCode
) -> None:
    fake = FakeBillingProvider()
    await fake.create_customer("tenant-1", idempotency_key="k1")
    await fake.open_checkout(CHECKOUT)
    paid = invoice(0, billing.InvoiceState.PAID, first=True, period_end=30, settled=0)
    fake.subscriptions["cus_1"] = [subscription(paid)]
    before = deepcopy(fake)
    fake.fail_next_call(code)
    if code is BillingProviderErrorCode.OBJECT_MISSING and name in NAMES_MISSING_OBJECTS:
        with pytest.raises(NotFoundError):
            await PROVIDER_CALLS[name](fake)
        assert fake == before
        return
    with pytest.raises(BillingProviderError) as caught:
        await PROVIDER_CALLS[name](fake)
    assert (caught.value.code, caught.value.retryable) == (code, code in RETRYABLE_PROVIDER_ERRORS)
    assert fake == before
    await PROVIDER_CALLS[name](fake)


def test_every_asynchronous_call_of_the_port_can_fail() -> None:
    declared = {name for name in vars(ports.BillingProvider) if not name.startswith("_")}
    assert declared - {"verify_event"} == set(PROVIDER_CALLS)


@pytest.mark.parametrize("reason", ProviderEventRejection)
def test_the_fake_rejects_the_next_event_once(reason: ProviderEventRejection) -> None:
    fake = FakeBillingProvider(events={(b"{}", "signed"): EVENT})
    fake.reject_next_event(reason, event_id="evt_1")
    with pytest.raises(ProviderEventRejected) as caught:
        fake.verify_event(b"{}", "signed")
    assert (caught.value.reason, caught.value.event_id) == (reason, "evt_1")
    assert fake.verify_event(b"{}", "signed") == EVENT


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
    "settle_event_receipt",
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


def _copied(store: InMemoryBillingStore) -> InMemoryBillingStore:
    return InMemoryBillingStore(
        **{item.name: dict(getattr(store, item.name)) for item in fields(InMemoryBillingStore)}
    )


class StalePeriodPut(InMemoryBillingStore):
    yields_again = True

    async def _before_writing(self) -> None:
        if self.yields_again:
            await asyncio.sleep(0)

    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        read = _copied(self)
        result = await read.start_sms_call(expected, entitlements, at=at)
        await self._before_writing()
        self._require_row(expected)
        self._require_snapshot(expected.reservation.tenant_id, entitlements)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        return result

    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        read = _copied(self)
        await read.save_sms_ledger(ledger, expected=expected)
        await self._before_writing()
        self._require_row(expected)
        self._store_sms(ledger)

    def _require_row(self, expected: SmsLedger) -> None:
        row = expected.reservation
        key = (row.tenant_id, row.period, row.reservation_id)
        if self.sms_reservations.get(key) != row:
            raise ConflictError("the reservation changed")


class StalePeriodPutAtOnce(StalePeriodPut):
    yields_again = False


class UnfencedDenial(InMemoryBillingStore):
    always = False
    yields_again = True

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
        key = (tenant_id, period)
        before = self.sms_periods.get(key)
        read = _copied(self)
        result = await read.reserve_sms_budget(
            tenant_id, period, reservation_id, entitlements, request, at=at
        )
        if not isinstance(result, SmsDenial):
            return await super().reserve_sms_budget(
                tenant_id, period, reservation_id, entitlements, request, at=at
            )
        if self.yields_again:
            await asyncio.sleep(0)
        if before is not None and (self.always or read.sms_periods[key] != before):
            self.sms_periods[key] = read.sms_periods[key]
        return result


class UnfencedDenialAlways(UnfencedDenial):
    always = True


class UnfencedDenialAtOnce(UnfencedDenial):
    yields_again = False


class OneCounterForAllDimensions(InMemoryBillingStore):
    async def get_usage_counter(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> billing.UsageCounter | None:
        counter = await super().get_usage_counter(tenant_id, QuotaDimension.SITES)
        return None if counter is None else counter.model_copy(update={"dimension": dimension})

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
    ) -> billing.UsageCounter:
        saved = await super().save_recount(
            tenant_id, QuotaDimension.SITES, read_version=read_version, counted=counted
        )
        return saved.model_copy(update={"dimension": dimension})

    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        await super().change(tenant_id, QuotaDimension.SITES, net)


class ChangeClearsInitialized(InMemoryBillingStore):
    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        await super().change(tenant_id, dimension, net)
        key = (tenant_id, dimension)
        self.counters[key] = self.counters[key].model_copy(update={"initialized": False})


class ZeroNetDoesNotAdvanceVersion(InMemoryBillingStore):
    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        counter = self.counters.get((tenant_id, dimension))
        if net == 0 and counter is not None and counter.initialized:
            return
        await super().change(tenant_id, dimension, net)


class ReservationKeyWithoutMonth(InMemoryBillingStore):
    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None:
        budget = self.sms_periods.get((tenant_id, period))
        held = self.sms_reservations.get((tenant_id, EVERY_PERIOD, reservation_id))
        return None if budget is None or held is None else SmsLedger(budget, held)

    def _store_sms(self, ledger: SmsLedger) -> None:
        tenant_id, period = ledger.period.tenant_id, ledger.period.period
        self.sms_periods[(tenant_id, period)] = ledger.period
        key = (tenant_id, EVERY_PERIOD, ledger.reservation.reservation_id)
        self.sms_reservations[key] = ledger.reservation


class ReservationIdGlobalAcrossMonths(InMemoryBillingStore):
    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None:
        budget = self.sms_periods.get((tenant_id, period))
        held = next(
            (
                row
                for (owner, _, identity), row in self.sms_reservations.items()
                if (owner, identity) == (tenant_id, reservation_id)
            ),
            None,
        )
        return None if budget is None or held is None else SmsLedger(budget, held)


def _rewrites_the_request(
    name: str, rewrite: Callable[[SmsRequest], SmsRequest]
) -> type[InMemoryBillingStore]:
    async def reserve(
        self: InMemoryBillingStore,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        return await InMemoryBillingStore.reserve_sms_budget(
            self, tenant_id, period, reservation_id, entitlements, rewrite(request), at=at
        )

    return type(name, (InMemoryBillingStore,), {"reserve_sms_budget": reserve})


IgnoresTheCountryRule = _rewrites_the_request(
    "IgnoresTheCountryRule", lambda request: replace(request, destination_country="BR")
)
IgnoresThePriceCap = _rewrites_the_request(
    "IgnoresThePriceCap",
    lambda request: replace(request, price_minor=min(request.price_minor, 5)),
)


class SaveUpsertsMissingAccount(InMemoryBillingStore):
    async def save_billing_account(
        self,
        account: billing.BillingAccount,
        snapshot: billing.EntitlementSnapshot,
        *,
        expected_version: int,
    ) -> billing.BillingAccount:
        self.accounts.setdefault(
            account.tenant_id, account.model_copy(update={"version": expected_version})
        )
        return await super().save_billing_account(
            account, snapshot, expected_version=expected_version
        )


class ReceiptKeyedWithoutProvider(InMemoryBillingStore):
    def _key_of(self, event_id: str) -> tuple[str, str] | None:
        return next((key for key in self.receipts if key[1] == event_id), None)

    async def record_event_receipt(self, receipt: billing.ExternalProviderEventReceipt) -> bool:
        await asyncio.sleep(0)
        if self._key_of(receipt.event_id) is not None:
            return False
        self.receipts[(receipt.provider, receipt.event_id)] = receipt
        return True

    async def settle_event_receipt(self, receipt: billing.ExternalProviderEventReceipt) -> None:
        key = self._key_of(receipt.event_id)
        if key is None:
            raise NotFoundError("the provider event has no receipt")
        self.receipts[key] = receipt

    async def get_event_receipt(
        self, provider: str, event_id: str
    ) -> billing.ExternalProviderEventReceipt | None:
        key = self._key_of(event_id)
        return None if key is None else self.receipts[key]


class CustomerKeyedWithoutProvider(InMemoryBillingStore):
    async def link_provider_customer(
        self, tenant_id: str, provider: str, provider_customer_id: str, *, expected_version: int
    ) -> billing.BillingAccount:
        return await super().link_provider_customer(
            tenant_id, EVERY, provider_customer_id, expected_version=expected_version
        )

    async def find_customer_tenant(self, provider: str, provider_customer_id: str) -> str | None:
        return await super().find_customer_tenant(EVERY, provider_customer_id)


class SettlesAReceiptOnlyOnce(InMemoryBillingStore):
    async def settle_event_receipt(self, receipt: billing.ExternalProviderEventReceipt) -> None:
        stored = self.receipts.get((receipt.provider, receipt.event_id))
        if stored is not None and stored.status is not billing.ProviderEventStatus.RECEIVED:
            return
        await super().settle_event_receipt(receipt)


class ReopensAProcessedReceipt(InMemoryBillingStore):
    async def settle_event_receipt(self, receipt: billing.ExternalProviderEventReceipt) -> None:
        key = (receipt.provider, receipt.event_id)
        if key not in self.receipts:
            raise NotFoundError("the provider event has no receipt")
        self.receipts[key] = receipt


class DenialKeepsThePeriodVersion(InMemoryBillingStore):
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
        key = (tenant_id, period)
        before = self.sms_periods.get(key)
        read = _copied(self)
        result = await read.reserve_sms_budget(
            tenant_id, period, reservation_id, entitlements, request, at=at
        )
        if not isinstance(result, SmsDenial):
            return await super().reserve_sms_budget(
                tenant_id, period, reservation_id, entitlements, request, at=at
            )
        await asyncio.sleep(0)
        if before is not None:
            if self.sms_periods[key].version != before.version:
                raise ConflictError("the period changed")
            unversioned = {"version": before.version}
            self.sms_periods[key] = read.sms_periods[key].model_copy(update=unversioned)
        return result

    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        read = _copied(self)
        result = await read.start_sms_call(expected, entitlements, at=at)
        await asyncio.sleep(0)
        row = expected.reservation
        stored = self.sms_periods[(row.tenant_id, row.period)]
        held = self.sms_reservations.get((row.tenant_id, row.period, row.reservation_id))
        if held != row or stored.version != expected.period.version:
            raise ConflictError("the SMS budget changed")
        self._require_snapshot(row.tenant_id, entitlements)
        if isinstance(result, SmsLedger):
            self._store_sms(result)
        return result


def _without(rule: str) -> type[InMemoryBillingStore]:
    return type(f"Without{rule}", (InMemoryBillingStore,), {rule: lambda self, *_: None})


def _without_in(rule: str, method: str) -> type[InMemoryBillingStore]:
    async def write(self: InMemoryBillingStore, *args: object, **kwargs: object) -> object:
        with patch.object(self, rule, lambda *_: None):
            return await getattr(InMemoryBillingStore, method)(self, *args, **kwargs)

    return type(f"Without{rule}_in_{method}", (InMemoryBillingStore,), {method: write})


def _audits_a_lost_write(method: str) -> type[InMemoryBillingStore]:
    async def write(self: InMemoryBillingStore, *args: object, **kwargs: object) -> object:
        try:
            return await getattr(InMemoryBillingStore, method)(self, *args, **kwargs)
        except ConflictError:
            audit = kwargs.get("audit")
            if isinstance(audit, BillingAuditEvent):
                self._record(audit)
            raise

    return type(f"AuditsALost_{method}", (InMemoryBillingStore,), {method: write})


class RefusesOnlyAnOlderSnapshot(InMemoryBillingStore):
    def _require_new_snapshot_version(self, snapshot: billing.EntitlementSnapshot) -> None:
        if snapshot.snapshot_version < self.snapshots[snapshot.tenant_id].snapshot_version:
            raise ConflictError("the entitlement snapshot changed")


class ProcessedOverwritesProcessed(InMemoryBillingStore):
    async def settle_event_receipt(self, receipt: billing.ExternalProviderEventReceipt) -> None:
        processed = billing.ProviderEventStatus.PROCESSED
        key = (receipt.provider, receipt.event_id)
        if self.receipts[key].status is processed and receipt.status is not processed:
            raise ConflictError("a processed receipt is final")
        self.receipts[key] = receipt


class FirstRecountUnconditional(InMemoryBillingStore):
    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> billing.UsageCounter:
        read = _copied(self)
        saved = await read.save_recount(
            tenant_id, dimension, read_version=read_version, counted=counted
        )
        if read_version is not None:
            return await super().save_recount(
                tenant_id, dimension, read_version=read_version, counted=counted, audit=audit
            )
        self.counters[(tenant_id, dimension)] = saved
        return saved


class AuditIdAloneIsTheIdentity(InMemoryBillingStore):
    def _require_new_event(self, audit: BillingAuditEvent | None) -> None:
        if audit is not None and any(key[2] == audit.event_id for key in self.audits):
            raise ConflictError("the audit event is already recorded")


def _commits_before_its_audit(method: str) -> type[InMemoryBillingStore]:
    async def write(
        self: InMemoryBillingStore,
        subject: billing.BillingAccount | str,
        *args: object,
        audit: BillingAuditEvent | None = None,
        **kwargs: object,
    ) -> object:
        self._require_audit(subject if isinstance(subject, str) else subject.tenant_id, audit)
        written = await getattr(InMemoryBillingStore, method)(self, subject, *args, **kwargs)
        self._require_new_event(audit)
        self._record(audit)
        return written

    return type(f"CommitsBeforeItsAudit_{method}", (InMemoryBillingStore,), {method: write})


class FirstRecountForgetsItsAudit(InMemoryBillingStore):
    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> billing.UsageCounter:
        return await super().save_recount(
            tenant_id,
            dimension,
            read_version=read_version,
            counted=counted,
            audit=None if read_version is None else audit,
        )


class SavesByTheReservationIdentityAlone(InMemoryBillingStore):
    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        named = {"tenant_id": expected.period.tenant_id, "period": expected.period.period}
        own = SmsLedger(ledger.period.model_copy(update=named), ledger.reservation)
        await super().save_sms_ledger(own, expected=expected)
        self.sms_periods[(ledger.period.tenant_id, ledger.period.period)] = ledger.period


class ChangeKeepsAnEmptyRead(InMemoryBillingStore):
    async def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None:
        key = (tenant_id, dimension)
        read = self.counters.get(key)
        await asyncio.sleep(0)
        current = None if read is None else self.counters.get(key)
        self.counters[key] = billing.change_usage(current, tenant_id, dimension, net)


class RefusedAccountLeavesItsSnapshot(InMemoryBillingStore):
    async def create_billing_account(
        self,
        account: billing.BillingAccount,
        snapshot: billing.EntitlementSnapshot,
        *,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        if account.provider_customer_id is not None:
            self.snapshots[account.tenant_id] = snapshot
        await super().create_billing_account(account, snapshot, audit=audit)


class AuditIdentityIgnoresTheEventId(InMemoryBillingStore):
    def _require_new_event(self, audit: BillingAuditEvent | None) -> None:
        if audit is not None and any(
            key[:2] == (audit.tenant_id, audit.occurred_at) for key in self.audits
        ):
            raise ConflictError("the audit event is already recorded")


class DeniedStartWritesThePeriod(InMemoryBillingStore):
    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        result = await super().start_sms_call(expected, entitlements, at=at)
        if isinstance(result, SmsDenial):
            await asyncio.sleep(0)
            self.sms_periods[(expected.period.tenant_id, expected.period.period)] = expected.period
        return result


AUDITED_WRITES = {
    "create_billing_account": an_account_creation_is_audited_with_its_write,
    "save_billing_account": an_account_save_is_audited_with_its_write,
    "link_provider_customer": a_customer_link_is_audited_with_its_write,
    "save_recount": a_recount_is_audited_with_its_write,
}
SAVES_AGAINST_A_RESERVATION = (
    sms_concurrent_release_and_reservation_keep_the_totals,
    sms_concurrent_acceptance_and_reservation_keep_the_totals,
    sms_concurrent_ambiguity_and_reservation_keep_the_totals,
    sms_concurrent_uncharged_call_and_reservation_keep_the_totals,
)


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
        (StalePeriodPut, sms_concurrent_start_and_reservation_keep_the_totals),
        (StalePeriodPut, sms_concurrent_settlement_and_reservation_keep_the_totals),
        (UnfencedDenial, sms_realigning_denial_and_start_keep_the_totals),
        (UnfencedDenialAlways, sms_realigning_denial_and_start_keep_the_totals),
        (StalePeriodPutAtOnce, sms_concurrent_start_and_reservation_keep_the_totals),
        (StalePeriodPutAtOnce, sms_concurrent_settlement_and_reservation_keep_the_totals),
        (UnfencedDenialAtOnce, sms_realigning_denial_and_start_keep_the_totals),
        (DenialKeepsThePeriodVersion, sms_realigning_denial_and_start_keep_the_totals),
        (OneCounterForAllDimensions, usage_counters_belong_to_one_dimension),
        (ChangeClearsInitialized, changes_keep_a_counter_initialized_and_versioned),
        (ZeroNetDoesNotAdvanceVersion, changes_keep_a_counter_initialized_and_versioned),
        (ReservationKeyWithoutMonth, sms_reservation_identity_belongs_to_one_month),
        (ReservationIdGlobalAcrossMonths, sms_reservation_identity_belongs_to_one_month),
        (IgnoresTheCountryRule, sms_reservation_refuses_a_country_that_is_not_ready),
        (IgnoresThePriceCap, sms_reservation_refuses_a_price_above_the_cap),
        (SaveUpsertsMissingAccount, account_save_requires_an_existing_account),
        (ReceiptKeyedWithoutProvider, event_receipt_belongs_to_one_provider),
        (CustomerKeyedWithoutProvider, provider_customer_belongs_to_one_provider),
        (SettlesAReceiptOnlyOnce, failed_event_receipt_can_be_processed_and_is_then_final),
        (ReopensAProcessedReceipt, failed_event_receipt_can_be_processed_and_is_then_final),
        (_without("_require_new_account"), a_new_account_has_no_provider_customer),
        (
            _without_in("_require_pair", "create_billing_account"),
            an_account_is_created_with_its_own_snapshot,
        ),
        (
            _without_in("_require_pair", "save_billing_account"),
            an_account_is_saved_with_its_own_snapshot,
        ),
        (_without("_require_same_customer"), an_account_save_keeps_the_provider_customer),
        (_without("_require_new_snapshot_version"), a_snapshot_version_names_one_content),
        (RefusesOnlyAnOlderSnapshot, a_snapshot_version_names_one_content),
        *((_audits_a_lost_write(name), kit) for name, kit in AUDITED_WRITES.items()),
        *((_without_in("_record", name), kit) for name, kit in AUDITED_WRITES.items()),
        *((_without_in("_require_audit", name), kit) for name, kit in AUDITED_WRITES.items()),
        (_without("_require_new_event"), an_account_save_is_audited_with_its_write),
        (_without("_require_new_event"), a_recount_is_audited_with_its_write),
        (SavesAnyTransition, sms_save_never_writes_another_ledger),
        (SavesAnyTransition, sms_save_advances_the_period_by_one_version),
        (_checks_then_writes("settle_event_receipt"), a_processed_receipt_is_final_in_a_race),
        (ProcessedOverwritesProcessed, a_processed_receipt_is_final_in_a_race),
        (AuditIdAloneIsTheIdentity, an_audit_record_is_identified_by_tenant_instant_and_event),
        (AuditIdentityIgnoresTheEventId, an_audit_record_is_identified_by_tenant_instant_and_event),
        (FirstRecountUnconditional, a_first_recount_does_not_lose_a_concurrent_change),
        *(
            (_commits_before_its_audit(name), a_write_with_a_recorded_event_changes_nothing)
            for name in AUDITED_WRITES
        ),
        (FirstRecountForgetsItsAudit, a_write_with_a_recorded_event_changes_nothing),
        (SavesByTheReservationIdentityAlone, sms_save_never_writes_another_ledger),
        (ChangeKeepsAnEmptyRead, a_first_recount_does_not_lose_a_concurrent_change),
        (RefusedAccountLeavesItsSnapshot, a_new_account_has_no_provider_customer),
        *((StalePeriodPut, kit) for kit in SAVES_AGAINST_A_RESERVATION),
        *((StalePeriodPutAtOnce, kit) for kit in SAVES_AGAINST_A_RESERVATION),
        (
            DeniedStartWritesThePeriod,
            sms_concurrent_denied_start_and_reservation_keep_the_totals,
        ),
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
        self.scheduled[request.provider_subscription_id] = request


Reported = Callable[[billing.SubscriptionFacts], billing.SubscriptionFacts | None]


def _reports(name: str, change: Reported) -> type[FakeBillingProvider]:
    async def retrieve_evidence(
        self: FakeBillingProvider, provider_customer_id: str
    ) -> billing.ProviderEvidence:
        seen = await FakeBillingProvider.retrieve_evidence(self, provider_customer_id)
        changed = (change(item) for item in seen.subscriptions)
        kept = tuple(item for item in changed if item is not None)
        return seen.model_copy(update={"subscriptions": kept})

    return type(name, (FakeBillingProvider,), {"retrieve_evidence": retrieve_evidence})


def _reports_invoices(
    name: str, change: Callable[[billing.InvoiceFacts], billing.InvoiceFacts | None]
) -> type[FakeBillingProvider]:
    def rewritten(seen: billing.SubscriptionFacts) -> billing.SubscriptionFacts:
        changed = (change(item) for item in seen.invoices)
        kept = tuple(item for item in changed if item is not None)
        return seen.model_copy(update={"invoices": kept})

    return _reports(name, rewritten)


def _uncollectible_as_void(seen: billing.InvoiceFacts) -> billing.InvoiceFacts:
    if seen.state is not billing.InvoiceState.UNCOLLECTIBLE:
        return seen
    return seen.model_copy(
        update={"state": billing.InvoiceState.VOID, "settled_at": seen.period_end}
    )


def _ended_by_the_customer(seen: billing.SubscriptionFacts) -> billing.SubscriptionFacts:
    if seen.live:
        return seen
    return seen.model_copy(update={"end_reason": billing.SubscriptionEnd.CUSTOMER})


CLOSED_UNPAID = (billing.InvoiceState.VOID, billing.InvoiceState.UNCOLLECTIBLE)
DropsSettling = _reports_invoices(
    "DropsSettling", lambda seen: seen.model_copy(update={"settling": False})
)
DropsAttemptFailed = _reports_invoices(
    "DropsAttemptFailed", lambda seen: seen.model_copy(update={"attempt_failed": False})
)
DropsDueAt = _reports_invoices("DropsDueAt", lambda seen: seen.model_copy(update={"due_at": None}))
OnlyPaidInvoices = _reports_invoices(
    "OnlyPaidInvoices",
    lambda seen: seen if seen.state is billing.InvoiceState.PAID else None,
)
DropsVoidAndUncollectible = _reports_invoices(
    "DropsVoidAndUncollectible",
    lambda seen: None if seen.state in CLOSED_UNPAID else seen,
)
UncollectibleAsVoid = _reports_invoices("UncollectibleAsVoid", _uncollectible_as_void)
OnlyLiveSubscriptions = _reports("OnlyLiveSubscriptions", lambda seen: seen if seen.live else None)
EndedLooksLive = _reports(
    "EndedLooksLive",
    lambda seen: seen.model_copy(update={"ended_at": None, "end_reason": None}),
)
EndReasonAlwaysCustomer = _reports("EndReasonAlwaysCustomer", _ended_by_the_customer)
OnlyLatestTwoInvoices = _reports(
    "OnlyLatestTwoInvoices",
    lambda seen: seen.model_copy(update={"invoices": seen.invoices[-2:]}),
)


@dataclass
class CachedSubscriptionsForever(FakeBillingProvider):
    cached: dict[str, tuple[billing.SubscriptionFacts, ...]] = field(default_factory=dict)

    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        if seen.subscriptions:
            self.cached.setdefault(provider_customer_id, seen.subscriptions)
        return seen.model_copy(update={"subscriptions": self.cached.get(provider_customer_id, ())})


class RetrievedAtFrozen(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        return seen.model_copy(update={"retrieved_at": day(0)})


class RetrievedAtOneYearAhead(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        return seen.model_copy(update={"retrieved_at": seen.retrieved_at + timedelta(days=365)})


class EvidenceOfEveryCustomer(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        every = tuple(item for held in self.subscriptions.values() for item in held)
        return seen.model_copy(update={"subscriptions": every})


class CheckoutTenantConstant(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        return replace(await super().open_checkout(request), tenant_id="tenant-1")


class CheckoutIntervalConstant(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        return replace(
            await super().open_checkout(request),
            interval=billing.BillingInterval.MONTH,
            currency=billing.BillingCurrency.BRL,
        )


class CheckoutReturnsExpired(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        return replace(await super().open_checkout(request), expires_at=self.now)


class ExpireExpiresAll(FakeBillingProvider):
    async def expire_checkout(self, session_id: str) -> None:
        await super().expire_checkout(session_id)
        for other in tuple(self.checkouts):
            await super().expire_checkout(other)


class PortalIgnoresCustomer(FakeBillingProvider):
    async def open_portal(self, provider_customer_id: str, *, return_url: str) -> str:
        await super().open_portal(provider_customer_id, return_url=return_url)
        first = next(iter(self.customers.values()))
        return await super().open_portal(first, return_url=return_url)


class ScheduleIgnoresDateUnderKey(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        held = self.plan_changes.get(idempotency_key)
        if held is not None and replace(request, effective_at=held.effective_at) == held:
            return
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)


class EventAlwaysTestMode(FakeBillingProvider):
    def verify_event(self, payload: bytes, signature: str) -> ports.ProviderEvent:
        return replace(super().verify_event(payload, signature), livemode=False)


ConstantPlanVersion = _reports(
    "ConstantPlanVersion", lambda seen: seen.model_copy(update={"plan_version_id": "farm@1"})
)
ConstantInterval = _reports(
    "ConstantInterval",
    lambda seen: seen.model_copy(update={"interval": billing.BillingInterval.MONTH}),
)
DropsAttemptFailedOnClosedInvoices = _reports_invoices(
    "DropsAttemptFailedOnClosedInvoices",
    lambda seen: (
        seen.model_copy(update={"attempt_failed": False}) if seen.state in CLOSED_UNPAID else seen
    ),
)


@dataclass
class CachedSubscriptionIds(FakeBillingProvider):
    known: dict[str, set[str]] = field(default_factory=dict)

    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        listed = {item.subscription_id for item in seen.subscriptions}
        known = self.known.setdefault(provider_customer_id, listed)
        kept = tuple(item for item in seen.subscriptions if item.subscription_id in known)
        return seen.model_copy(update={"subscriptions": kept})


@dataclass
class CachedInvoiceIds(FakeBillingProvider):
    known: dict[str, set[str]] = field(default_factory=dict)

    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        kept = tuple(self._first_listed(item) for item in seen.subscriptions)
        return seen.model_copy(update={"subscriptions": kept})

    def _first_listed(self, seen: billing.SubscriptionFacts) -> billing.SubscriptionFacts:
        listed = {item.invoice_id for item in seen.invoices}
        known = self.known.setdefault(seen.subscription_id, listed)
        invoices = tuple(item for item in seen.invoices if item.invoice_id in known)
        return seen.model_copy(update={"invoices": invoices})


@dataclass
class CachedEndedSubscriptions(FakeBillingProvider):
    ended: dict[str, billing.SubscriptionFacts] = field(default_factory=dict)

    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        kept = tuple(
            item if item.live else self.ended.setdefault(item.subscription_id, item)
            for item in seen.subscriptions
        )
        return seen.model_copy(update={"subscriptions": kept})


def _limited_history(seen: billing.SubscriptionFacts) -> billing.SubscriptionFacts:
    if len(seen.invoices) <= 11:
        return seen
    return seen.model_copy(update={"invoices": (seen.invoices[0], *seen.invoices[-10:])})


ForgetsSettlingAfterAFailure = _reports_invoices(
    "ForgetsSettlingAfterAFailure",
    lambda seen: seen.model_copy(update={"settling": seen.settling and not seen.attempt_failed}),
)
ForgetsSettlingAfterTheDueDate = _reports_invoices(
    "ForgetsSettlingAfterTheDueDate",
    lambda seen: seen.model_copy(update={"settling": seen.settling and seen.due_at is None}),
)
DropsDueAtWhileSettling = _reports_invoices(
    "DropsDueAtWhileSettling",
    lambda seen: seen.model_copy(update={"due_at": None if seen.settling else seen.due_at}),
)
DropsAttemptFailedWhileSettling = _reports_invoices(
    "DropsAttemptFailedWhileSettling",
    lambda seen: seen.model_copy(
        update={"attempt_failed": seen.attempt_failed and not seen.settling}
    ),
)
DropsDueAtOnClosedInvoices = _reports_invoices(
    "DropsDueAtOnClosedInvoices",
    lambda seen: seen.model_copy(
        update={"due_at": None if seen.state in CLOSED_UNPAID else seen.due_at}
    ),
)
OnlyPaidSubscriptions = _reports(
    "OnlyPaidSubscriptions", lambda seen: seen if seen.first_paid_at is not None else None
)
DropsEveryUnpaidEnding = _reports(
    "DropsEveryUnpaidEnding",
    lambda seen: seen if seen.live or seen.first_paid_at is not None else None,
)
OnlyLatestTenInvoices = _reports(
    "OnlyLatestTenInvoices",
    lambda seen: seen.model_copy(update={"invoices": seen.invoices[-10:]}),
)
OnlyFirstAndLatestTenInvoices = _reports("OnlyFirstAndLatestTenInvoices", _limited_history)


class OnlyLatestTenSubscriptions(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        return seen.model_copy(update={"subscriptions": seen.subscriptions[-10:]})


class ReportsTheNeverStarted(FakeBillingProvider):
    async def retrieve_evidence(self, provider_customer_id: str) -> billing.ProviderEvidence:
        seen = await super().retrieve_evidence(provider_customer_id)
        every = tuple(self.subscriptions.get(provider_customer_id, []))
        return seen.model_copy(update={"subscriptions": every})


class AlwaysReadsOpen(FakeBillingProvider):
    async def read_checkout(self, session_id: str) -> ports.CheckoutState:
        await super().read_checkout(session_id)
        return ports.CheckoutState.OPEN


class ReadsCompleteAsExpired(FakeBillingProvider):
    async def read_checkout(self, session_id: str) -> ports.CheckoutState:
        state = await super().read_checkout(session_id)
        return state if state is ports.CheckoutState.OPEN else ports.CheckoutState.EXPIRED


class ReadsAnUnknownCheckoutAsExpired(FakeBillingProvider):
    async def read_checkout(self, session_id: str) -> ports.CheckoutState:
        if session_id not in self.checkouts:
            return ports.CheckoutState.EXPIRED
        return await super().read_checkout(session_id)


class ExpiresACompleteCheckout(FakeBillingProvider):
    async def expire_checkout(self, session_id: str) -> None:
        self.completed_checkouts.discard(session_id)
        await super().expire_checkout(session_id)


class ReplaysAClosedCheckout(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        try:
            return await super().open_checkout(request)
        except ConflictError:
            key = (request.tenant_id, request.idempotency_key)
            if self.checkout_requests[key] != request:
                raise
            return self.checkouts[f"cs_{list(self.checkout_requests).index(key) + 1}"]


class CheckoutKeyWithoutTenant(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        for (_, key), held in self.checkout_requests.items():
            if key == request.idempotency_key and held.tenant_id != request.tenant_id:
                return await super().open_checkout(held)
        return await super().open_checkout(request)


class SharesTheCustomerKey(FakeBillingProvider):
    async def create_customer(self, tenant_id: str, *, idempotency_key: str) -> str:
        known = self.customers.get(idempotency_key)
        return known or await super().create_customer(tenant_id, idempotency_key=idempotency_key)


class SellsAnything(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        return await super().open_checkout(replace(request, plan_version_id="farm@1"))


class OpensForAnyCustomer(FakeBillingProvider):
    def _require_customer(self, provider_customer_id: str) -> None:
        return None


class AcceptsARedirectWithoutAHost(FakeBillingProvider):
    async def open_checkout(self, request: ports.CheckoutRequest) -> ports.OpenCheckout:
        hosted = f"{request.success_url.removesuffix('//')}//app.example"
        return await super().open_checkout(replace(request, success_url=hosted))


class ChangesTheSubscriptionOfAnotherCustomer(FakeBillingProvider):
    def _subscription(self, request: ports.PlanChangeRequest) -> billing.SubscriptionFacts:
        for customer in self.subscriptions:
            with suppress(NotFoundError):
                return super()._subscription(replace(request, provider_customer_id=customer))
        return super()._subscription(request)


class ChangesAnEndedSubscription(FakeBillingProvider):
    def _require_service(self, current: billing.SubscriptionFacts) -> None:
        return None


class AcceptsAnyDate(FakeBillingProvider):
    def _is_immediate(
        self, request: ports.PlanChangeRequest, current: billing.SubscriptionFacts
    ) -> bool:
        try:
            return super()._is_immediate(request, current)
        except ConflictError:
            return False


class AcceptsANaiveDate(FakeBillingProvider):
    def _plan_change(
        self, request: ports.PlanChangeRequest
    ) -> tuple[billing.SubscriptionFacts, bool]:
        aware = request.effective_at.replace(tzinfo=UTC)
        return super()._plan_change(replace(request, effective_at=aware))


class DowngradesInsideThePeriod(FakeBillingProvider):
    def _require_no_downgrade(self, current: billing.SubscriptionFacts, target: str) -> None:
        return None


class UpgradesInDebt(FakeBillingProvider):
    def _require_nothing_owed(self, current: billing.SubscriptionFacts) -> None:
        return None


class UpgradesOverAScheduledChange(FakeBillingProvider):
    def _require_nothing_scheduled(self, subscription_id: str) -> None:
        self.scheduled.pop(subscription_id, None)


class ConfirmsARemovedChange(FakeBillingProvider):
    def _require_in_effect(
        self,
        held: ports.PlanChangeRequest,
        request: ports.PlanChangeRequest,
        current: billing.SubscriptionFacts,
    ) -> None:
        if held != request:
            raise ConflictError("the idempotency key belongs to another request")


class PreviewsWhatItRefuses(FakeBillingProvider):
    async def preview_plan_change(
        self, request: ports.PlanChangeRequest
    ) -> ports.PlanChangePreview:
        try:
            return await super().preview_plan_change(request)
        except ConflictError:
            return ports.PlanChangePreview(billing.BillingCurrency.BRL, 1, request.effective_at)


class PreviewsNothingToPay(FakeBillingProvider):
    async def preview_plan_change(
        self, request: ports.PlanChangeRequest
    ) -> ports.PlanChangePreview:
        return replace(await super().preview_plan_change(request), amount_due_minor=0)


class KeepsTheFirstChoice(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        first = self.scheduled.get(request.provider_subscription_id)
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)
        if first is not None:
            self.scheduled[request.provider_subscription_id] = first


class UpgradesNothing(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        before = deepcopy(self.subscriptions)
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)
        self.subscriptions = before


class RecordsTheKeyOfNoChange(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)
        self.plan_changes.setdefault(idempotency_key, request)


class IgnoresThePeriodStart(FakeBillingProvider):
    def _is_immediate(
        self, request: ports.PlanChangeRequest, current: billing.SubscriptionFacts
    ) -> bool:
        self.period_starts.clear()
        return super()._is_immediate(request, current)


class IgnoresAnUpgradeAhead(FakeBillingProvider):
    async def schedule_plan_change(
        self, request: ports.PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        _, immediate = self._plan_change(request)
        if not immediate or request.effective_at <= self.now:
            await super().schedule_plan_change(request, idempotency_key=idempotency_key)


class ConfirmsAReplacedChange(FakeBillingProvider):
    def _require_in_effect(
        self,
        held: ports.PlanChangeRequest,
        request: ports.PlanChangeRequest,
        current: billing.SubscriptionFacts,
    ) -> None:
        if held != request or current.subscription_id not in self.scheduled:
            super()._require_in_effect(held, request, current)


class CountsOnlyOpenInvoicesAsDebt(FakeBillingProvider):
    def _require_nothing_owed(self, current: billing.SubscriptionFacts) -> None:
        if any(item.state is billing.InvoiceState.OPEN for item in current.invoices):
            super()._require_nothing_owed(current)


class ChangesANeverPaidSubscription(FakeBillingProvider):
    def _require_service(self, current: billing.SubscriptionFacts) -> None:
        if not current.live:
            super()._require_service(current)


class HidesTheScheduledPlan(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        return replace(state, scheduled=None)


class RemembersTheScheduledPlan(FakeBillingProvider):
    seen: ports.ScheduledPlan | None = None

    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        self.seen = state.scheduled or self.seen
        return replace(state, scheduled=self.seen)


class ReportsTheScheduledPlanAsRunning(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        running = state.scheduled or state
        return replace(state, plan_version_id=running.plan_version_id)


class ReportsAnEnteredPlanAsScheduled(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        entered = self.period_starts.get(provider_subscription_id)
        if state.scheduled is not None or entered is None:
            return state
        return replace(state, scheduled=ports.ScheduledPlan(state.plan_version_id, entered))


class HidesTheCancellation(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        return replace(state, ends_at=None)


class ChangesASubscriptionThatIsSetToEnd(FakeBillingProvider):
    def _require_service(self, current: billing.SubscriptionFacts) -> None:
        kept, self.ending = self.ending, set()
        super()._require_service(current)
        self.ending = kept


class KeepsThePlanOfASubscriptionThatIsSetToEnd(FakeBillingProvider):
    def _plan_change(
        self, request: ports.PlanChangeRequest
    ) -> tuple[billing.SubscriptionFacts, bool]:
        kept = self.ending
        if self._subscription(request).plan_version_id == request.target_plan_version_id:
            self.ending = set()
        try:
            return super()._plan_change(request)
        finally:
            self.ending = kept


class ChargesForAPassedBoundary(FakeBillingProvider):
    def _require_a_boundary_ahead(
        self, request: ports.PlanChangeRequest, current: billing.SubscriptionFacts
    ) -> None:
        return None


class ReportsTheStartOfThePeriodAsItsEnd(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        state = await super().read_plan_state(provider_customer_id, provider_subscription_id)
        current = self._held(provider_customer_id, provider_subscription_id)
        return replace(state, period_end=current.created_at)


class ReadsThePlanStateOfAnotherCustomer(FakeBillingProvider):
    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> ports.PlanState:
        for customer, held in self.subscriptions.items():
            if any(item.subscription_id == provider_subscription_id for item in held):
                provider_customer_id = customer
        return await super().read_plan_state(provider_customer_id, provider_subscription_id)


class ReadsThePlanStateOfAnEndedSubscription(FakeBillingProvider):
    def _held(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> billing.SubscriptionFacts:
        current = super()._held(provider_customer_id, provider_subscription_id)
        return current.model_copy(update={"ended_at": None, "end_reason": None})


class TruncatesBeforeTheClockCheck(FakeBillingProvider):
    def _plan_change(
        self, request: ports.PlanChangeRequest
    ) -> tuple[billing.SubscriptionFacts, bool]:
        return super()._plan_change(self._in_whole_seconds(request))


class ComparesFractionsOfASecond(FakeBillingProvider):
    def _in_whole_seconds(self, request: ports.PlanChangeRequest) -> ports.PlanChangeRequest:
        return request


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("provider", "scenario"),
    [
        (NoSubscriptions, evidence_reports_the_paid_subscription_and_its_invoices),
        (NeverExpires, checkout_retry_returns_the_same_session),
        (NeverSchedules, plan_change_is_previewed_and_then_scheduled),
        (ReusedKeyOverwrites, plan_change_is_previewed_and_then_scheduled),
        (DropsSettling, evidence_reports_every_invoice_state_and_ending),
        (DropsAttemptFailed, evidence_reports_every_invoice_state_and_ending),
        (DropsDueAt, evidence_reports_every_invoice_state_and_ending),
        (OnlyPaidInvoices, evidence_reports_every_invoice_state_and_ending),
        (DropsVoidAndUncollectible, evidence_reports_every_invoice_state_and_ending),
        (UncollectibleAsVoid, evidence_reports_every_invoice_state_and_ending),
        (OnlyLiveSubscriptions, evidence_reports_every_invoice_state_and_ending),
        (EndedLooksLive, evidence_reports_every_invoice_state_and_ending),
        (EndReasonAlwaysCustomer, evidence_reports_every_invoice_state_and_ending),
        (OnlyLatestTwoInvoices, evidence_reports_every_invoice_state_and_ending),
        (CachedSubscriptionsForever, evidence_follows_a_change_at_the_provider),
        (RetrievedAtFrozen, evidence_follows_a_change_at_the_provider),
        (RetrievedAtOneYearAhead, evidence_reports_every_invoice_state_and_ending),
        (EvidenceOfEveryCustomer, evidence_lists_only_the_subscriptions_of_the_customer),
        (CheckoutTenantConstant, checkout_reports_what_was_requested),
        (CheckoutIntervalConstant, checkout_reports_what_was_requested),
        (CheckoutReturnsExpired, checkout_reports_what_was_requested),
        (ExpireExpiresAll, expiring_a_checkout_leaves_another_open),
        (PortalIgnoresCustomer, portal_belongs_to_the_requested_customer),
        (ScheduleIgnoresDateUnderKey, plan_change_date_matters_under_one_key),
        (EventAlwaysTestMode, a_live_event_is_reported_as_live),
        (ConstantPlanVersion, evidence_reports_every_invoice_state_and_ending),
        (ConstantInterval, evidence_reports_every_invoice_state_and_ending),
        (DropsAttemptFailedOnClosedInvoices, evidence_reports_every_invoice_state_and_ending),
        (CachedSubscriptionIds, evidence_follows_a_change_at_the_provider),
        (CachedInvoiceIds, evidence_follows_a_change_at_the_provider),
        (CachedEndedSubscriptions, evidence_follows_a_change_at_the_provider),
        (ForgetsSettlingAfterAFailure, evidence_reports_every_invoice_state_and_ending),
        (ForgetsSettlingAfterTheDueDate, evidence_reports_every_invoice_state_and_ending),
        (DropsDueAtWhileSettling, evidence_reports_every_invoice_state_and_ending),
        (DropsAttemptFailedWhileSettling, evidence_reports_every_invoice_state_and_ending),
        (DropsDueAtOnClosedInvoices, evidence_reports_every_invoice_state_and_ending),
        (OnlyPaidSubscriptions, evidence_reports_every_invoice_state_and_ending),
        (OnlyLatestTenInvoices, evidence_reports_every_invoice_state_and_ending),
        (OnlyFirstAndLatestTenInvoices, evidence_reports_every_invoice_state_and_ending),
        (OnlyLatestTenSubscriptions, evidence_reports_every_invoice_state_and_ending),
        (ReportsTheNeverStarted, a_subscription_that_never_started_is_left_out),
        (DropsEveryUnpaidEnding, a_canceled_first_payment_in_process_is_reported),
        (AlwaysReadsOpen, checkout_state_is_read_from_the_provider),
        (ReadsCompleteAsExpired, checkout_state_is_read_from_the_provider),
        (ReadsAnUnknownCheckoutAsExpired, checkout_state_is_read_from_the_provider),
        (ExpiresACompleteCheckout, checkout_state_is_read_from_the_provider),
        (ReplaysAClosedCheckout, a_closed_checkout_needs_a_new_key),
        (CheckoutKeyWithoutTenant, checkout_key_belongs_to_one_tenant),
        (SharesTheCustomerKey, customer_key_belongs_to_one_tenant),
        (SellsAnything, checkout_refuses_what_cannot_be_sold),
        (OpensForAnyCustomer, checkout_refuses_what_cannot_be_sold),
        (AcceptsARedirectWithoutAHost, checkout_refuses_what_cannot_be_sold),
        (
            ChangesTheSubscriptionOfAnotherCustomer,
            plan_change_belongs_to_the_customer,
        ),
        (ChangesAnEndedSubscription, an_ended_subscription_takes_no_plan_change),
        (AcceptsAnyDate, plan_change_follows_the_billing_period),
        (AcceptsANaiveDate, plan_change_follows_the_billing_period),
        (DowngradesInsideThePeriod, plan_change_follows_the_billing_period),
        (PreviewsWhatItRefuses, plan_change_follows_the_billing_period),
        (PreviewsWhatItRefuses, an_upgrade_waits_for_the_debt),
        (PreviewsWhatItRefuses, an_ended_subscription_takes_no_plan_change),
        (PreviewsNothingToPay, an_upgrade_starts_at_once),
        (PreviewsNothingToPay, plan_change_is_previewed_and_then_scheduled),
        (UpgradesNothing, an_upgrade_starts_at_once),
        (UpgradesInDebt, an_upgrade_waits_for_the_debt),
        (KeepsTheFirstChoice, a_new_choice_replaces_the_scheduled_plan_change),
        (UpgradesOverAScheduledChange, a_new_choice_replaces_the_scheduled_plan_change),
        (ConfirmsARemovedChange, a_removed_plan_change_is_not_confirmed_again),
        (TruncatesBeforeTheClockCheck, an_upgrade_starts_at_most_a_minute_ahead),
        (HidesTheScheduledPlan, plan_state_reports_a_scheduled_change_until_it_is_removed),
        (RemembersTheScheduledPlan, plan_state_reports_a_scheduled_change_until_it_is_removed),
        (
            ReportsTheScheduledPlanAsRunning,
            plan_state_reports_a_scheduled_change_until_it_is_removed,
        ),
        (ReportsAnEnteredPlanAsScheduled, plan_state_follows_a_change_into_effect),
        (HidesTheCancellation, plan_state_reports_a_cancellation),
        (ChangesASubscriptionThatIsSetToEnd, plan_state_reports_a_cancellation),
        (KeepsThePlanOfASubscriptionThatIsSetToEnd, plan_state_reports_a_cancellation),
        (ChargesForAPassedBoundary, a_request_for_a_passed_boundary_changes_nothing),
        (ReportsTheStartOfThePeriodAsItsEnd, plan_state_reports_the_running_period),
        (ReadsThePlanStateOfAnotherCustomer, plan_state_belongs_to_the_customer),
        (ReadsThePlanStateOfAnEndedSubscription, plan_state_belongs_to_the_customer),
        (IgnoresThePeriodStart, plan_change_follows_the_billing_period),
        (IgnoresAnUpgradeAhead, an_upgrade_starts_at_most_a_minute_ahead),
        (ConfirmsAReplacedChange, a_replaced_plan_change_is_not_confirmed_again),
        (CountsOnlyOpenInvoicesAsDebt, an_upgrade_waits_for_an_uncollectible_debt),
        (ChangesANeverPaidSubscription, a_never_paid_subscription_takes_no_plan_change),
    ],
)
async def test_the_provider_contract_rejects_a_wrong_provider(
    provider: type[FakeBillingProvider],
    scenario: Callable[[ProviderSubject], Awaitable[None]],
) -> None:
    with pytest.raises((AssertionError, pytest.fail.Exception)):
        await scenario(_subject(provider()))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("provider", "scenario", "refusal"),
    [
        (
            RecordsTheKeyOfNoChange,
            a_choice_that_changes_nothing_leaves_its_key_free,
            "the idempotency key belongs to another request",
        ),
        (
            RecordsTheKeyOfNoChange,
            a_plan_already_in_effect_needs_no_change,
            "the idempotency key belongs to another request",
        ),
        (
            ComparesFractionsOfASecond,
            plan_change_dates_count_whole_seconds,
            "the billing period does not match the plan change",
        ),
    ],
)
async def test_the_provider_contract_rejects_a_provider_that_refuses_too_much(
    provider: type[FakeBillingProvider],
    scenario: Callable[[ProviderSubject], Awaitable[None]],
    refusal: str,
) -> None:
    with pytest.raises(ConflictError, match=refusal):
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
