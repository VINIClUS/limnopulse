import pytest

from tests.support.billing_request_dynamo_subject import DynamoBillingRequestStore
from tests.support.billing_request_kits import BILLING_REQUEST_CONTRACT, Scenario
from tests.support.ingestion_harness import dynamodb_client, table_pair

REPEATS = 3


@pytest.mark.asyncio
@pytest.mark.usefixtures("ingestion_tables")
@pytest.mark.parametrize("scenario", BILLING_REQUEST_CONTRACT, ids=lambda item: item.__name__)
async def test_the_request_contract_on_dynamodb_local(scenario: Scenario) -> None:
    for _ in range(REPEATS):
        with table_pair(dynamodb_client()) as tables:
            await scenario(
                DynamoBillingRequestStore(
                    tables.domain, dynamodb_client(), audit_table_name=tables.audit
                )
            )
