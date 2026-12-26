import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2RepositoryBase,
    component_ingest_state_from_item,
    connector_health_from_item,
    device_ingest_state_from_item,
)
from limnopulse_core.domain.ingestion import ConnectorHealth
from limnopulse_core.repositories.health_evidence import DeviceDurableEvidence

MAX_CONCURRENT_ROW_READS = 8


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
        item = await self._read_row(tenant_id, self.keys.connector_health(integration_account_id))
        return None if item is None else connector_health_from_item(item)

    async def _read_rows(
        self, tenant_id: str, keys: Sequence[Mapping[str, str]]
    ) -> list[dict[str, Any] | None]:
        slots = asyncio.Semaphore(MAX_CONCURRENT_ROW_READS)

        async def read(key: Mapping[str, str]) -> dict[str, Any] | None:
            async with slots:
                return await self._read_row(tenant_id, key)

        return list(await asyncio.gather(*(read(key) for key in keys)))

    async def _read_row(self, tenant_id: str, key: Mapping[str, str]) -> dict[str, Any] | None:
        item = await self.get_item(key, consistent=True)
        return item if item is not None and item.get("tenant_id") == tenant_id else None
