from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from functools import cache
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient

from limnopulse_api.api.v2 import telemetry_dependencies
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.adapters.dynamodb_deployments import deployment_to_item
from limnopulse_core.adapters.dynamodb_devices_v2 import (
    DynamoDeviceComponentRepository,
    capability_to_item,
    component_to_item,
    device_v2_to_item,
)
from limnopulse_core.adapters.dynamodb_health_evidence import DynamoHealthEvidenceReader
from limnopulse_core.adapters.dynamodb_integrations import (
    DynamoIntegrationRepository,
    integration_account_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2KeyBuilder,
    component_ingest_state_to_item,
    connector_health_to_item,
    device_ingest_state_to_item,
)
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import (
    CapabilityDeclaration,
    ComponentKind,
    ComponentStatus,
    DeviceComponent,
    DeviceStatus,
    DeviceV2,
    ProbeProfile,
)
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.integrations import IntegrationAccount, IntegrationAccountStatus
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.telemetry_v2 import StoredObservation
from limnopulse_core.repositories.calibrations import CalibrationHistory
from tests.support.health_evidence import ACCOUNT, COMPONENT, DEVICE, NOW, PROBE, TENANT
from tests.support.health_evidence_kits import (
    component_mark,
    connector_mark,
    deployment,
    device_mark,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.live_observation_kits import InMemoryObservationStore

TABLE = "LimnopulseDomain"
HEADERS = {"X-Dev-User-Sub": "sub_1"}
STAMPS: dict[str, Any] = {"created_at": NOW, "updated_at": NOW, "version": 1}


@dataclass
class InMemoryCalibrations:
    records: list[CalibrationRecord] = field(default_factory=list)
    latest_calls: list[str] = field(default_factory=list)

    async def list_calibrations(
        self, tenant_id: str, component_id: str, *, limit: int
    ) -> CalibrationHistory:
        raise AssertionError("health reads the latest calibrations, never the bounded history")

    async def latest_calibrations(
        self, tenant_id: str, component_id: str
    ) -> tuple[CalibrationRecord, ...]:
        self.latest_calls.append(component_id)
        return tuple(
            item
            for item in self.records
            if (item.tenant_id, item.component_id) == (tenant_id, component_id)
        )


@dataclass
class Memberships:
    role: TenantRole = TenantRole.VIEWER

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        if (cognito_sub, tenant_id) != ("sub_1", TENANT):
            return None
        return Membership(tenant_id=tenant_id, cognito_sub=cognito_sub, role=self.role, **STAMPS)


@cache
def _shared_app() -> FastAPI:
    return create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))


class HealthWorld:
    def __init__(self) -> None:
        self.dynamo = IngestionDynamoClient()
        self.observations = InMemoryObservationStore()
        self.calibrations = InMemoryCalibrations()
        self.memberships = Memberships()
        self.clock_reads = 0
        self.now = NOW
        self.app = _shared_app()
        state = self.app.state
        state.membership_service = self.memberships
        state.device_component_repository = DynamoDeviceComponentRepository(TABLE, self.dynamo)
        state.integration_repository = DynamoIntegrationRepository(TABLE, self.dynamo)
        state.health_evidence_reader = DynamoHealthEvidenceReader(TABLE, self.dynamo)
        state.calibration_repository = self.calibrations
        state.observation_reader = self.observations
        self.app.dependency_overrides[telemetry_dependencies.get_clock] = lambda: self._clock

    def _clock(self) -> datetime:
        self.clock_reads += 1
        return self.now

    def add_device(
        self, *, tenant_id: str = TENANT, status: DeviceStatus = DeviceStatus.ACTIVE
    ) -> None:
        self.dynamo.seed(
            device_v2_to_item(
                DeviceV2(
                    tenant_id=tenant_id, device_id=DEVICE, name="Gateway", status=status, **STAMPS
                )
            )
        )

    def add_component(
        self,
        component_id: str = COMPONENT,
        *,
        tenant_id: str = TENANT,
        expected: tuple[str, ...] = (),
        status: ComponentStatus = ComponentStatus.ACTIVE,
        deployed: bool = True,
        marked_at: datetime | None = NOW,
    ) -> None:
        component = DeviceComponent(
            tenant_id=tenant_id,
            component_id=component_id,
            device_id=DEVICE,
            kind=ComponentKind.PROBE,
            name="Probe",
            probe_profile=ProbeProfile(probe_profile_id=PROBE, measurement_metric_keys=expected),
            status=status,
            **STAMPS,
        )
        for canonical in (True, False):
            self.dynamo.seed(component_to_item(component, canonical=canonical))
        if deployed:
            self.dynamo.seed(
                deployment_to_item(deployment(component_id, tenant_id), form="current")
            )
        if marked_at is not None:
            mark = component_mark(component_id, tenant_id)
            self.dynamo.seed(
                component_ingest_state_to_item(
                    mark.model_copy(update={"last_received_at": marked_at})
                )
            )

    def mark_device(self, at: datetime = NOW) -> None:
        mark = device_mark().model_copy(update={"last_received_at": at})
        self.dynamo.seed(device_ingest_state_to_item(mark))

    def add_capability(self, declaration: CapabilityDeclaration) -> None:
        self.dynamo.seed(capability_to_item(declaration))

    def add_account(
        self,
        *,
        tenant_id: str = TENANT,
        status: IntegrationAccountStatus = IntegrationAccountStatus.ACTIVE,
        **marks: Any,
    ) -> None:
        account = IntegrationAccount(
            tenant_id=tenant_id,
            integration_account_id=ACCOUNT,
            provider_key="mqtt_direct",
            display_name="Farm",
            credential_reference="secret-reference",
            public_identifier="public-identifier",
            status=status,
            **STAMPS,
        )
        self.dynamo.seed(integration_account_to_item(account, DynamoV2KeyBuilder()))
        self.dynamo.seed(connector_health_to_item(connector_mark(tenant_id, **marks)))

    def observe(self, items: Iterable[StoredObservation]) -> None:
        self.observations.add(TENANT, items)

    def get(self, path: str, *, tenant_id: str = TENANT) -> Any:
        client = TestClient(self.app, headers=HEADERS, raise_server_exceptions=False)
        return client.get(f"/v2/tenants/{tenant_id}{path}")
