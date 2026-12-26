from collections.abc import Mapping
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_health_evidence import DynamoHealthEvidenceReader
from tests.support.health_evidence_kits import HEALTH_EVIDENCE_CONTRACT, HealthEvidenceCase
from tests.support.ingestion_harness import IngestionTables, dynamodb_client


class DynamoSubject:
    def __init__(self, table_name: str) -> None:
        self.reader = DynamoHealthEvidenceReader(table_name, dynamodb_client())

    def seed(self, item: Mapping[str, Any]) -> None:
        self.reader.put_item_sync(self.reader.put_request(item))


@pytest.mark.asyncio
@pytest.mark.parametrize("case", HEALTH_EVIDENCE_CONTRACT, ids=lambda case: case.__name__)
async def test_the_adapter_passes_the_contract_on_dynamodb_local(
    case: HealthEvidenceCase, ingestion_tables: IngestionTables
) -> None:
    await case(DynamoSubject(ingestion_tables.domain))
