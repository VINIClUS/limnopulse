from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from limnopulse_core.domain.ingestion import (
    ComponentIngestState,
    ConnectorHealth,
    DeviceIngestState,
)


@dataclass(frozen=True)
class DeviceDurableEvidence:
    device: DeviceIngestState | None
    components: Mapping[str, ComponentIngestState]
    deployed_component_ids: frozenset[str]


@runtime_checkable
class HealthEvidenceReader(Protocol):
    async def read_device_evidence(
        self, tenant_id: str, device_id: str, component_ids: Sequence[str]
    ) -> DeviceDurableEvidence: ...

    async def read_connector_health(
        self, tenant_id: str, integration_account_id: str
    ) -> ConnectorHealth | None: ...
