from collections.abc import Callable, Coroutine, Mapping
from datetime import timedelta
from typing import Any, Protocol

from limnopulse_core.adapters.dynamodb_deployments import deployment_to_item
from limnopulse_core.adapters.dynamodb_v2 import (
    component_ingest_state_to_item,
    connector_health_to_item,
    device_ingest_state_to_item,
)
from limnopulse_core.domain.deployments import Deployment
from limnopulse_core.domain.ingestion import (
    ComponentIngestState,
    ConnectorHealth,
    DeviceIngestState,
)
from limnopulse_core.repositories.health_evidence import DeviceDurableEvidence, HealthEvidenceReader
from tests.support.health_evidence import ACCOUNT, COMPONENT, DEVICE, NOW, TENANT

OTHER_TENANT = "tnt_" + "9" * 32
OTHER_COMPONENT = "cmp_" + "4" * 32


class HealthEvidenceSubject(Protocol):
    reader: HealthEvidenceReader

    def seed(self, item: Mapping[str, Any]) -> None: ...


def device_mark(tenant_id: str = TENANT) -> DeviceIngestState:
    return DeviceIngestState(tenant_id=tenant_id, device_id=DEVICE, last_received_at=NOW)


def component_mark(component_id: str = COMPONENT, tenant_id: str = TENANT) -> ComponentIngestState:
    return ComponentIngestState(
        tenant_id=tenant_id, component_id=component_id, device_id=DEVICE, last_received_at=NOW
    )


def connector_mark(tenant_id: str = TENANT, **changes: Any) -> ConnectorHealth:
    return ConnectorHealth(
        **{
            "tenant_id": tenant_id,
            "integration_account_id": ACCOUNT,
            "last_received_at": NOW,
            "last_accepted_at": NOW,
            **changes,
        }
    )


def deployment(component_id: str = COMPONENT, tenant_id: str = TENANT) -> Deployment:
    return Deployment(
        tenant_id=tenant_id,
        deployment_id="dep_" + component_id[-32:],
        component_id=component_id,
        site_id="site_" + "5" * 32,
        asset_id="ast_" + "6" * 32,
        started_at=NOW - timedelta(days=30),
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


async def the_durable_rows_of_a_device_are_read(subject: HealthEvidenceSubject) -> None:
    subject.seed(device_ingest_state_to_item(device_mark()))
    subject.seed(component_ingest_state_to_item(component_mark()))
    subject.seed(deployment_to_item(deployment(), form="current"))
    subject.seed(component_ingest_state_to_item(component_mark(OTHER_COMPONENT)))

    found = await subject.reader.read_device_evidence(TENANT, DEVICE, [COMPONENT, OTHER_COMPONENT])

    assert found == DeviceDurableEvidence(
        device=device_mark(),
        components={
            COMPONENT: component_mark(),
            OTHER_COMPONENT: component_mark(OTHER_COMPONENT),
        },
        deployed_component_ids=frozenset({COMPONENT}),
    )


async def missing_rows_are_absent_evidence(subject: HealthEvidenceSubject) -> None:
    assert await subject.reader.read_device_evidence(
        TENANT, DEVICE, [COMPONENT]
    ) == DeviceDurableEvidence(device=None, components={}, deployed_component_ids=frozenset())
    assert await subject.reader.read_connector_health(TENANT, ACCOUNT) is None


async def rows_of_another_tenant_are_ignored(subject: HealthEvidenceSubject) -> None:
    subject.seed(device_ingest_state_to_item(device_mark(OTHER_TENANT)))
    subject.seed(component_ingest_state_to_item(component_mark(tenant_id=OTHER_TENANT)))
    subject.seed(deployment_to_item(deployment(tenant_id=OTHER_TENANT), form="current"))
    subject.seed(connector_health_to_item(connector_mark(OTHER_TENANT)))

    assert await subject.reader.read_device_evidence(
        TENANT, DEVICE, [COMPONENT]
    ) == DeviceDurableEvidence(device=None, components={}, deployed_component_ids=frozenset())
    assert await subject.reader.read_connector_health(TENANT, ACCOUNT) is None


async def the_connector_row_is_read(subject: HealthEvidenceSubject) -> None:
    subject.seed(connector_health_to_item(connector_mark()))

    assert await subject.reader.read_connector_health(TENANT, ACCOUNT) == connector_mark()


async def more_components_than_one_transaction_holds_are_read(
    subject: HealthEvidenceSubject,
) -> None:
    ids = [f"cmp_{index:032x}" for index in range(60)]
    for component_id in ids:
        subject.seed(component_ingest_state_to_item(component_mark(component_id)))
    subject.seed(deployment_to_item(deployment(ids[-1]), form="current"))

    found = await subject.reader.read_device_evidence(TENANT, DEVICE, ids)

    assert found.components == {item: component_mark(item) for item in ids}
    assert found.deployed_component_ids == {ids[-1]}


HealthEvidenceCase = Callable[[HealthEvidenceSubject], Coroutine[Any, Any, None]]
HEALTH_EVIDENCE_CONTRACT: tuple[HealthEvidenceCase, ...] = (
    the_durable_rows_of_a_device_are_read,
    missing_rows_are_absent_evidence,
    rows_of_another_tenant_are_ignored,
    the_connector_row_is_read,
    more_components_than_one_transaction_holds_are_read,
)
