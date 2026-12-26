from collections.abc import Awaitable, Callable
from dataclasses import dataclass, fields

import pytest

from limnopulse_core.repositories import billing as ports
from tests.support.billing_contract_kits import (
    BILLING_PROVIDER_CONTRACT,
    BILLING_STORE_CONTRACT,
    BillingStore,
    ProviderSubject,
)
from tests.support.billing_fakes import FakeBillingProvider, InMemoryBillingStore
from tests.support.billing_strategies import day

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


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_STORE_CONTRACT, ids=lambda item: item.__name__)
async def test_the_in_memory_store_follows_the_contract(
    scenario: Callable[[BillingStore], Awaitable[None]],
) -> None:
    await scenario(InMemoryBillingStore())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_PROVIDER_CONTRACT, ids=lambda item: item.__name__)
async def test_the_fake_provider_follows_the_contract(
    scenario: Callable[[ProviderSubject], Awaitable[None]],
) -> None:
    await scenario(_Subject(FakeBillingProvider(events={(b"{}", "signed"): EVENT})))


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
