from dataclasses import dataclass
from datetime import datetime, timedelta

from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.domain.health import (
    CURRENT_HEALTH_POLICY,
    ComponentHealthAssessment,
    ComponentHealthEvidence,
    ConnectorHealthAssessment,
    ConnectorHealthEvidence,
    DeviceHealthAssessment,
    DeviceHealthEvidence,
    EvidenceCompleteness,
    HealthAssessment,
    HealthReasonCode,
    HealthState,
    assess_component,
    assess_connector,
    assess_device,
)
from limnopulse_core.domain.telemetry_v2 import P2_WRITTEN_QUALITY_STATES, StoredObservation
from limnopulse_core.repositories.telemetry_v2 import ObservationSelector
from limnopulse_workers.adapters.dynamodb_ingest_state import DynamoIngestStateRepository
from tests.support.influx_harness import influx_clients, influx_settings
from tests.support.ingestion_contract_kits import ACCOUNT, COMPONENT, DEVICE, TENANT
from tests.support.ingestion_harness import IngestionTables, dynamodb_client
from tests.support.ingestion_probes import state_rows

MAX_CLOCK_LEAD = timedelta(days=2)
READ_LIMIT = 10_000

Finding = tuple[HealthReasonCode, str | None]


@dataclass(frozen=True)
class StoredHealth:
    evidence: ComponentHealthEvidence
    component: ComponentHealthAssessment
    device: DeviceHealthAssessment
    connector: ConnectorHealthAssessment


async def stored_observations(bucket: str, at: datetime) -> tuple[StoredObservation, ...]:
    with influx_clients(bucket) as (query_api, _write_api):
        reader = InfluxObservationReader(
            query_api=query_api, org=influx_settings().org, bucket=bucket
        )
        found = await reader.query_observations(
            tenant_id=TENANT,
            selector=ObservationSelector(kind="component", entity_id=COMPONENT),
            metric_keys=None,
            quality_states=None,
            start=at - CURRENT_HEALTH_POLICY.metric_memory,
            stop=at + MAX_CLOCK_LEAD,
            limit=READ_LIMIT,
        )
    assert len(found) < READ_LIMIT
    assert {item.quality_state for item in found} <= P2_WRITTEN_QUALITY_STATES
    return tuple(found)


async def stored_health(tables: IngestionTables, bucket: str, at: datetime) -> StoredHealth:
    client = dynamodb_client()
    devices = DynamoDeviceComponentRepository(tables.domain, client)
    device = await devices.get_device(TENANT, DEVICE)
    component = await devices.get_component(TENANT, COMPONENT)
    account = await DynamoIntegrationRepository(tables.domain, client).get_integration_account(
        TENANT, ACCOUNT
    )
    deployment = await DynamoDeploymentRepository(tables.domain, client).get_current_deployment(
        TENANT, COMPONENT
    )
    ingest = DynamoIngestStateRepository(tables.domain, client)
    component_state = (await ingest.get_component_states(TENANT, [COMPONENT])).get(COMPONENT)
    device_state = (await state_rows(tables))["device"]
    assert device is not None and component is not None and account is not None
    assert component.probe_profile is not None
    evidence = ComponentHealthEvidence(
        component_id=component.component_id,
        device_id=component.device_id,
        kind=component.kind,
        status=component.status,
        has_current_deployment=deployment is not None,
        expected_metric_keys=component.probe_profile.measurement_metric_keys,
        last_received_at=component_state and component_state.last_received_at,
        observations=await stored_observations(bucket, at),
        completeness=EvidenceCompleteness.COMPLETE,
        calibrations=(),
    )
    assessment = assess_component(evidence, evaluated_at=at)
    return StoredHealth(
        evidence=evidence,
        component=assessment,
        device=assess_device(
            DeviceHealthEvidence(
                device_id=device.device_id,
                status=device.status,
                last_received_at=device_state and device_state["last_received_at"],
                components=(assessment,),
            ),
            evaluated_at=at,
        ),
        connector=assess_connector(
            ConnectorHealthEvidence(
                integration_account_id=account.integration_account_id,
                account_status=account.status,
                marks=await ingest.get_connector_health(TENANT, ACCOUNT),
            ),
            evaluated_at=at,
        ),
    )


def verdict(assessment: HealthAssessment) -> tuple[HealthState, set[Finding]]:
    return assessment.state, {(item.code, item.metric_key) for item in assessment.reasons}
