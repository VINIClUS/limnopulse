from collections.abc import Awaitable, Callable

import pytest

from tests.support.billing_dynamo_kits import ContendedClient, DynamoWorld
from tests.support.ingestion_harness import dynamodb_client, table_pair
from tests.support.quota_races import QUOTA_RACES

type Race = Callable[..., Awaitable[None]]

RACE_REPEATS = 5


@pytest.mark.asyncio
@pytest.mark.usefixtures("ingestion_tables")
@pytest.mark.parametrize("contended", [False, True], ids=["plain", "contended"])
@pytest.mark.parametrize("race", QUOTA_RACES, ids=lambda item: item.__name__)
async def test_every_quota_race_holds_on_dynamodb_local(race: Race, contended: bool) -> None:
    for _ in range(RACE_REPEATS):
        with table_pair(dynamodb_client()) as tables:
            world = DynamoWorld(dynamodb_client(), tables.domain, tables.audit)
            client = ContendedClient(world.client, hold_seconds=0.005) if contended else None
            await race(world, client)
