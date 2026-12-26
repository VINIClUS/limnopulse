import asyncio
import random
from collections.abc import Mapping, Sequence
from itertools import batched
from typing import Any

from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2RepositoryBase,
    component_ingest_state_from_item,
    connector_health_from_item,
    device_ingest_state_from_item,
)
from limnopulse_core.domain.ingestion import ConnectorHealth
from limnopulse_core.repositories.health_evidence import DeviceDurableEvidence

MAX_TRANSACTION_READS = 100
_READ_ATTEMPTS = 4
_CONFLICT_PAUSE_SECONDS = 0.025


def _is_transaction_conflict(error: ClientError) -> bool:
    if error.response.get("Error", {}).get("Code") != "TransactionCanceledException":
        return False
    reasons = error.response.get("CancellationReasons") or []
    codes = {reason.get("Code") for reason in reasons} - {"None", None}
    return codes == {"TransactionConflict"}


class DynamoHealthEvidenceReader(DynamoV2RepositoryBase):
    async def read_device_evidence(
        self, tenant_id: str, device_id: str, component_ids: Sequence[str]
    ) -> DeviceDurableEvidence:
        ids = tuple(dict.fromkeys(component_ids))
        rows = await self._read_rows(
            tenant_id,
            [
                self.keys.device_ingest_state(device_id),
                *(self.keys.component_ingest_state(item) for item in ids),
                *(self.keys.current_deployment(item) for item in ids),
            ],
        )
        device, marks, deployments = rows[0], rows[1 : 1 + len(ids)], rows[1 + len(ids) :]
        return DeviceDurableEvidence(
            device=None if device is None else device_ingest_state_from_item(device),
            components={
                component_id: component_ingest_state_from_item(row)
                for component_id, row in zip(ids, marks, strict=True)
                if row is not None
            },
            deployed_component_ids=frozenset(
                component_id
                for component_id, row in zip(ids, deployments, strict=True)
                if row is not None
            ),
        )

    async def read_connector_health(
        self, tenant_id: str, integration_account_id: str
    ) -> ConnectorHealth | None:
        item = await self.get_item(
            self.keys.connector_health(integration_account_id), consistent=True
        )
        if item is None or item.get("tenant_id") != tenant_id:
            return None
        return connector_health_from_item(item)

    async def _read_rows(
        self, tenant_id: str, keys: Sequence[Mapping[str, str]]
    ) -> list[dict[str, Any] | None]:
        rows: list[dict[str, Any] | None] = []
        for page in batched(keys, MAX_TRANSACTION_READS):
            rows += [
                row if row is not None and row.get("tenant_id") == tenant_id else None
                for row in await self._read_page(page)
            ]
        return rows

    async def _read_page(self, keys: Sequence[Mapping[str, str]]) -> list[dict[str, Any] | None]:
        for attempt in range(1, _READ_ATTEMPTS):
            try:
                return await asyncio.to_thread(self._read_page_sync, keys)
            except ClientError as error:
                if not _is_transaction_conflict(error):
                    raise
            await asyncio.sleep(random.uniform(0, _CONFLICT_PAUSE_SECONDS * (1 << attempt)))
        return await asyncio.to_thread(self._read_page_sync, keys)

    def _read_page_sync(self, keys: Sequence[Mapping[str, str]]) -> list[dict[str, Any] | None]:
        response = self.client.transact_get_items(
            TransactItems=[
                {"Get": {"TableName": self.table_name, "Key": self.serialize_item(key)}}
                for key in keys
            ]
        )
        return [
            self.deserialize_item(entry["Item"]) if entry.get("Item") else None
            for entry in response["Responses"]
        ]
