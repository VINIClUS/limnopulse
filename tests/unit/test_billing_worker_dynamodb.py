from collections.abc import Awaitable, Callable

import pytest

from tests.support.billing_dynamo_kits import DynamoWorld
from tests.support.billing_worker_kits import BILLING_WORKER_SCENARIOS
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_WORKER_SCENARIOS, ids=lambda item: item.__name__)
async def test_the_worker_on_the_dynamodb_adapter(
    scenario: Callable[[DynamoWorld], Awaitable[None]],
) -> None:
    await scenario(DynamoWorld(IngestionDynamoClient(), "LimnopulseDomain", "LimnopulseAudit"))
