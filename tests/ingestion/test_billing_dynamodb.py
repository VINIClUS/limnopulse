from collections.abc import Awaitable, Callable

import pytest

from tests.support.billing_contract_kits import BILLING_STORE_CONTRACT, BillingStore
from tests.support.billing_dynamo_kits import DYNAMO_BILLING_CONTRACT, DynamoWorld
from tests.support.ingestion_harness import IngestionTables, dynamodb_client


def _world(tables: IngestionTables) -> DynamoWorld:
    return DynamoWorld(dynamodb_client(), domain_table=tables.domain, audit_table=tables.audit)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_STORE_CONTRACT, ids=lambda item: item.__name__)
async def test_the_store_contract_on_dynamodb_local(
    scenario: Callable[[BillingStore], Awaitable[None]], ingestion_tables: IngestionTables
) -> None:
    await scenario(_world(ingestion_tables).store())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", DYNAMO_BILLING_CONTRACT, ids=lambda item: item.__name__)
async def test_the_transactions_on_dynamodb_local(
    scenario: Callable[[DynamoWorld], Awaitable[None]], ingestion_tables: IngestionTables
) -> None:
    await scenario(_world(ingestion_tables))
