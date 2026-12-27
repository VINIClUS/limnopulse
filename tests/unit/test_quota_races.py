from collections.abc import Awaitable, Callable

import pytest

from limnopulse_core.adapters.transaction_retry import (
    CONFLICT_ATTEMPTS,
    CONFLICT_MAX_WAIT_SECONDS,
)
from tests.support.billing_dynamo_kits import ContendedClient, DynamoWorld
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_races import QUOTA_RACES, slowest_release

type Race = Callable[..., Awaitable[None]]


def _world() -> DynamoWorld:
    return DynamoWorld(IngestionDynamoClient(), "LimnopulseDomain", "LimnopulseAudit")


@pytest.mark.asyncio
@pytest.mark.parametrize("race", QUOTA_RACES, ids=lambda item: item.__name__)
async def test_a_race_holds_on_the_fake(race: Race) -> None:
    await race(_world())


@pytest.mark.asyncio
@pytest.mark.parametrize("race", QUOTA_RACES, ids=lambda item: item.__name__)
async def test_a_race_holds_when_the_transactions_conflict(race: Race) -> None:
    world = _world()
    client = ContendedClient(world.client, hold_seconds=0.005)

    await race(world, client)

    assert client.conflicts > 0


@pytest.mark.asyncio
async def test_a_burst_of_releases_ends_within_the_published_wait() -> None:
    world = _world()
    client = ContendedClient(world.client, hold_seconds=0.01)

    slowest, failed = await slowest_release(world, client, 20)

    assert failed == 0
    assert slowest < CONFLICT_MAX_WAIT_SECONDS + CONFLICT_ATTEMPTS
