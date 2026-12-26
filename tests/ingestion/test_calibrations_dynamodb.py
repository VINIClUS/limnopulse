from collections.abc import Callable
from typing import Any

import pytest

from tests.support.calibration_kit import CALIBRATION_CONTRACT, DynamoCalibrationSubject
from tests.support.ingestion_harness import IngestionTables, dynamodb_client


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", CALIBRATION_CONTRACT, ids=lambda item: item.__name__)
async def test_calibration_contract_on_dynamodb_local(
    ingestion_tables: IngestionTables, scenario: Callable[[Any], Any]
) -> None:
    await scenario(
        DynamoCalibrationSubject(
            dynamodb_client(),
            domain_table=ingestion_tables.domain,
            audit_table=ingestion_tables.audit,
        )
    )
