"""#116 audit follow-ups: the non-blocking findings of the AUDIT APPROVED comment on #128 (new
file, so no frozen test changes). Each test pins a mutant the audit found surviving.

- Finding 1: the quarantine lookahead keeps the cursor when a short last read still shows a row.
- Finding 4: the EXTERNAL_ID lookup row is fenced on the exact version.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_integrations import external_identity_lookup_to_item
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.ingestion import QuarantineEntryStatus
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from tests.support.ingestion_contract_kits import (
    AUDIT,
    RECEIVED,
    TENANT,
    device_integration,
    fenced_entries,
)
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject, fake_subject
from tests.unit.test_dynamodb_quarantine import DynamoQuarantineSubject

ROOT = Path(__file__).resolve().parents[2]


# Finding 1: the quarantine lookahead -------------------------------------------------------------


async def two_page_listing(repository: Any) -> None:
    """Rows 0-4 with rows 0 and 1 dismissed, listed `status=open, limit=2`. The second Query
    reads rows 3 and 4 and ends the partition, but row 4 still shows, so page 1 is [2, 3] with a
    cursor and page 2 is [4] without one. Without the lookahead, row 4 is never listed."""
    await repository.put_quarantine_entries(fenced_entries(4))
    ordered = (await repository.list_quarantine_entries(TENANT, after_sk=None, limit=10)).entries
    assert len(ordered) == 5
    for index in (0, 1):
        await repository.transition_quarantine_entry(
            TENANT,
            ordered[index].entry_key,
            QuarantineEntryStatus.DISMISSED,
            expected_version=1,
            at=RECEIVED,
        )

    first = await repository.list_quarantine_entries(
        TENANT, status=QuarantineEntryStatus.OPEN, after_sk=None, limit=2
    )
    assert [entry.entry_key for entry in first.entries] == [
        ordered[2].entry_key,
        ordered[3].entry_key,
    ]
    assert first.next_after_sk == ordered[3].entry_key
    rest = await repository.list_quarantine_entries(
        TENANT, status=QuarantineEntryStatus.OPEN, after_sk=first.next_after_sk, limit=2
    )
    assert [entry.entry_key for entry in rest.entries] == [ordered[4].entry_key]
    assert rest.next_after_sk is None


@pytest.mark.asyncio
async def test_a_short_last_read_that_still_shows_a_row_keeps_the_cursor() -> None:
    await two_page_listing(DynamoQuarantineSubject().repository)


# Finding 4: the lookup-row fence ----------------------------------------------------------------


@pytest.fixture
def dynamo_lifecycle() -> DynamoIngestionSubject:
    """The real adapter on the unit Dynamo fake; the DynamoDB Local twin overrides it."""
    return fake_subject()


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", [-1, 1], ids=["behind", "ahead"])
async def test_a_drifted_lookup_row_version_fails_the_transition(
    dynamo_lifecycle: DynamoIngestionSubject, drift: int
) -> None:
    """#116 audit finding 4: the EXTERNAL_ID lookup row is fenced on the exact version (`=`, not
    `>=` or `<=`), so a lookup row that drifted from its DeviceIntegration stops the move."""
    integration = device_integration()
    await dynamo_lifecycle.seed_device_integration(integration)
    keys = dynamo_lifecycle.integrations.keys
    dynamo_lifecycle.put(
        {**external_identity_lookup_to_item(integration, keys), "version": 1 + drift}
    )

    with pytest.raises(ConflictError):
        await dynamo_lifecycle.repository.transition_device_integration(
            TENANT,
            integration.device_integration_id,
            DeviceIntegrationStatus.ERROR,
            expected_version=1,
            updated_at=RECEIVED,
            audit=AUDIT,
        )

    row = dynamo_lifecycle.item(keys.device_integration(TENANT, integration.device_integration_id))
    assert row is not None and (row["status"], row["version"]) == ("active", 1)
    assert dynamo_lifecycle.audit_items() == []
