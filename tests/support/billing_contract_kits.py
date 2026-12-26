from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
from typing import Protocol

import pytest

from limnopulse_core.core.errors import AuthError, ConflictError, NotFoundError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    BillingCurrency,
    BillingInterval,
    EnforcementMode,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    assign_plan,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.plans import LAUNCH_CATALOG, parse_enterprise_plan_version
from limnopulse_core.domain.sms_budget import (
    SmsCountry,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservationState,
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
FARM = LAUNCH_CATALOG[2]
SMS = SmsRequest(True, "BR", frozenset(SmsCountry), 5)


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

    def change(self, tenant_id: str, dimension: QuotaDimension, net: int) -> None: ...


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
    before = await store.get_entitlement_snapshot("tenant-1")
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
    assert await store.get_entitlement_snapshot("tenant-1") == snapshot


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
    store.change("tenant-1", sites, -1)
    counter = await store.get_usage_counter("tenant-1", sites)
    assert counter is not None
    assert (counter.used, counter.initialized) == (-1, False)
    store.change("tenant-1", sites, 0)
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


async def _reserved(store: BillingStore, reservation_id: str) -> SmsLedger:
    ledger = await store.reserve_sms_budget("tenant-1", PERIOD, reservation_id, FARM, SMS)
    assert isinstance(ledger, SmsLedger)
    return ledger


async def sms_reservation_identity_is_spent_once(store: BillingStore) -> None:
    assert await store.get_sms_budget_period("tenant-1", PERIOD) is None
    first = await _reserved(store, "r1")
    again = await _reserved(store, "r1")
    period = await store.get_sms_budget_period("tenant-1", PERIOD)

    assert again == first
    assert period is not None
    assert (period.calls_reserved, period.monetary_reserved_minor) == (1, 5)
    assert await store.get_sms_ledger("tenant-1", PERIOD, "r2") is None


async def sms_budget_is_never_oversubscribed(store: BillingStore) -> None:
    results = [
        await store.reserve_sms_budget("tenant-1", PERIOD, f"r{number}", FARM, SMS)
        for number in range(12)
    ]

    assert [isinstance(item, SmsLedger) for item in results] == [True] * 10 + [False] * 2
    assert results[-1] is SmsDenial.CALLS_EXHAUSTED


async def sms_write_loses_against_a_concurrent_one(store: BillingStore) -> None:
    first = await _reserved(store, "r1")
    second = await _reserved(store, "r2")
    with pytest.raises(ConflictError):
        await store.save_sms_ledger(start_provider_call(first), expected=first)
    await store.save_sms_ledger(start_provider_call(second), expected=second)
    current = await store.get_sms_ledger("tenant-1", PERIOD, "r1")
    assert current is not None
    await store.save_sms_ledger(release_before_call(current), expected=current)

    started = await store.get_sms_ledger("tenant-1", PERIOD, "r2")
    assert started is not None
    await store.save_sms_ledger(settle_cost(started, 2), expected=started)
    settled = await store.get_sms_ledger("tenant-1", PERIOD, "r2")
    assert settled is not None
    assert settled.reservation.state is SmsReservationState.SETTLED
    assert (settled.period.calls_reserved, settled.period.calls_started) == (0, 1)
    assert settled.period.monetary_settled_minor == 2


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
    sms_budget_is_never_oversubscribed,
    sms_write_loses_against_a_concurrent_one,
)


class ProviderSubject(Protocol):
    provider: BillingProvider
    signed_payload: bytes
    signature: str
    event: ProviderEvent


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
    await subject.provider.expire_checkout(first.session_id)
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


async def plan_change_is_previewed_and_then_scheduled(subject: ProviderSubject) -> None:
    customer = await subject.provider.create_customer("tenant-1", idempotency_key="k1")
    change = PlanChangeRequest(customer, "sub_1", "starter@1", day(0) + timedelta(days=30))
    preview = await subject.provider.preview_plan_change(change)

    assert preview.effective_at == change.effective_at
    assert preview.amount_due_minor >= 0
    assert preview.currency in BillingCurrency
    await subject.provider.schedule_plan_change(change, idempotency_key="c1")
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
    plan_change_is_previewed_and_then_scheduled,
    only_a_signed_event_is_accepted,
)
