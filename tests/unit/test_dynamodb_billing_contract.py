from collections.abc import Awaitable, Callable

import pytest

from limnopulse_core.repositories import billing as ports
from tests.support.billing_contract_kits import BILLING_STORE_CONTRACT, BillingStore
from tests.support.billing_dynamo_kits import DYNAMO_BILLING_CONTRACT, DynamoWorld
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient


def _world() -> DynamoWorld:
    return DynamoWorld(IngestionDynamoClient(), "LimnopulseDomain", "LimnopulseAudit")


def _store() -> DynamoBillingStore:
    return _world().store()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_STORE_CONTRACT, ids=lambda item: item.__name__)
async def test_the_dynamodb_adapter_follows_the_store_contract(
    scenario: Callable[[BillingStore], Awaitable[None]],
) -> None:
    await scenario(_store())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", DYNAMO_BILLING_CONTRACT, ids=lambda item: item.__name__)
async def test_the_transactions_of_the_adapter(
    scenario: Callable[[DynamoWorld], Awaitable[None]],
) -> None:
    await scenario(_world())


@pytest.mark.parametrize(
    "port",
    [
        ports.BillingAccountRepository,
        ports.UsageCounterRepository,
        ports.ProviderEventReceiptRepository,
        ports.ProviderCustomerDirectory,
        ports.BilledTenantRegistry,
        ports.PlanVersionRepository,
        ports.OpenCheckoutRepository,
        ports.SmsBudgetRepository,
    ],
)
def test_the_dynamodb_adapter_implements_every_port(port: type) -> None:
    assert isinstance(_store(), port)
