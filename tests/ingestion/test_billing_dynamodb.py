from collections.abc import Awaitable, Callable

import pytest

from tests.support.billing_contract_kits import (
    BILLING_STORE_CONTRACT,
    BILLING_STORE_RACES,
    BillingStore,
)
from tests.support.billing_dynamo_kits import (
    DYNAMO_BILLING_CONTRACT,
    DynamoWorld,
    concurrent_creates_stop_at_the_limit,
    concurrent_releases_all_succeed,
)
from tests.support.billing_notice_kits import NOTICE_OUTBOX_CONTRACT
from tests.support.billing_notice_stages import DynamoNoticeStage, NoticeStage
from tests.support.billing_worker_kits import BILLING_WORKER_SCENARIOS
from tests.support.ingestion_harness import IngestionTables, dynamodb_client, table_pair

RACE_REPEATS = 5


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


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_WORKER_SCENARIOS, ids=lambda item: item.__name__)
async def test_the_worker_on_dynamodb_local(
    scenario: Callable[[DynamoWorld], Awaitable[None]], ingestion_tables: IngestionTables
) -> None:
    await scenario(_world(ingestion_tables))


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", NOTICE_OUTBOX_CONTRACT, ids=lambda item: item.__name__)
async def test_the_notice_outbox_on_dynamodb_local(
    scenario: Callable[[NoticeStage], Awaitable[None]], ingestion_tables: IngestionTables
) -> None:
    await scenario(DynamoNoticeStage(_world(ingestion_tables).store()))


@pytest.mark.asyncio
@pytest.mark.usefixtures("ingestion_tables")
@pytest.mark.parametrize("scenario", BILLING_STORE_RACES, ids=lambda item: item.__name__)
async def test_every_store_race_holds_again_on_dynamodb_local(
    scenario: Callable[[BillingStore], Awaitable[None]],
) -> None:
    for _ in range(RACE_REPEATS):
        with table_pair(dynamodb_client()) as tables:
            await scenario(_world(tables).store())


@pytest.mark.asyncio
@pytest.mark.usefixtures("ingestion_tables")
@pytest.mark.parametrize(
    "scenario", [concurrent_creates_stop_at_the_limit, concurrent_releases_all_succeed]
)
async def test_every_counter_race_holds_again_on_dynamodb_local(
    scenario: Callable[[DynamoWorld], Awaitable[None]],
) -> None:
    for _ in range(RACE_REPEATS):
        with table_pair(dynamodb_client()) as tables:
            await scenario(_world(tables))
