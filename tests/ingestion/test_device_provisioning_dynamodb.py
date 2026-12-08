from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from tests.support import device_provisioning_contract_kits as kits
from tests.support.device_provisioning_contract_kits import DEVICE_PROVISIONING_CONTRACT
from tests.support.ingestion_contract_kits import kit_ids
from tests.support.ingestion_harness import IngestionTables, dynamodb_client
from tests.unit.test_dynamodb_device_provisioning import DynamoProvisioningSubject

pytestmark = pytest.mark.asyncio
S = kits.S
DI = kits.DI
Action = kits.ProviderAuditAction


@pytest.fixture
def subject(ingestion_tables: IngestionTables) -> DynamoProvisioningSubject:
    return DynamoProvisioningSubject(
        dynamodb_client(), domain_table=ingestion_tables.domain, audit_table=ingestion_tables.audit
    )


def racer(subject: DynamoProvisioningSubject) -> DynamoDeviceProvisioningRepository:
    return DynamoDeviceProvisioningRepository(
        subject.domain_table, subject.store, audit_table_name=subject.audit_table
    )


def race(subject: DynamoProvisioningSubject, write: Callable[[], Any]) -> None:
    subject.client.before_next("transact_write_items", lambda: asyncio.run(write()))


@pytest.mark.parametrize(
    "scenario", DEVICE_PROVISIONING_CONTRACT, ids=kit_ids(DEVICE_PROVISIONING_CONTRACT)
)
async def test_the_contract_kit_on_dynamodb_local(
    subject: DynamoProvisioningSubject, scenario: Callable[[Any], Any]
) -> None:
    await scenario(subject)

    operations = {call.operation for call in subject.client.calls}
    assert operations <= {"get_item", "query", "transact_write_items", "update_item"}
    for call in subject.client.calls:
        assert "IndexName" not in call.request
        if call.operation in {"get_item", "query"}:
            assert call.consistent, call


async def test_a_decommission_conflicts_when_an_intent_lands_after_its_read(
    subject: DynamoProvisioningSubject,
) -> None:
    target = kits.integration()
    await subject.seed_device_integration(target)
    absent = await subject.repository.get_provisioning_state(kits.INTEGRATION)
    intent = kits.enroll_intent(target)
    race(subject, lambda: racer(subject).record_credential_intent(intent))

    with pytest.raises(kits.ProvisioningConflict) as caught:
        await subject.repository.commit_decommission(
            kits.DecommissionCommit(
                integration_change=kits.moved_integration(target, DI.DECOMMISSIONED),
                state=absent,
                fenced=(),
                command=kits.command_record(kits.decommission_command()),
                event=kits.audit_event(50, Action.DEVICE_DECOMMISSIONED),
            )
        )

    assert caught.value.reason is kits.Reason.CREDENTIAL_STATUS
    assert await subject.repository.get_device_integration(kits.TENANT, kits.INTEGRATION) == target
    stored = await subject.repository.get_device_credential(kits.INTEGRATION, kits.credential_id(1))
    assert stored == intent.credential


async def test_an_intent_reports_the_rotation_in_flight_when_another_lands_first(
    subject: DynamoProvisioningSubject,
) -> None:
    target = kits.integration()
    await subject.seed_device_integration(target)
    first = kits.enroll_intent(target)
    second = kits.enroll_intent(target, 2, key=1)
    race(subject, lambda: racer(subject).record_credential_intent(first))

    with pytest.raises(kits.ProvisioningConflict) as caught:
        await subject.repository.record_credential_intent(second)

    assert caught.value.reason is kits.Reason.ROTATION_IN_FLIGHT
    assert (
        await subject.repository.get_device_credential(kits.INTEGRATION, kits.credential_id(2))
        is None
    )
    state = await subject.repository.get_provisioning_state(kits.INTEGRATION)
    assert state is not None
    assert (state.in_flight_credential_id, state.live_credential_count) == (
        kits.credential_id(1),
        1,
    )


async def test_revoking_the_last_enabled_credential_loses_to_a_rotation_activation(
    subject: DynamoProvisioningSubject,
) -> None:
    active, enabled = await kits._enabled_credential(subject)
    rotation = kits.rotation_intent(active, enabled, 2, key=1)
    await subject.repository.record_credential_intent(rotation)
    issued = await kits._issue(subject, active, rotation.credential, 1, number=300)
    replacement = kits.moved(issued, S.ENABLED)
    retired = kits.moved(enabled, S.DISABLED)
    activation = kits.transition(
        active,
        (issued, replacement),
        (enabled, retired),
        events=[kits.audit_event(301, Action.CREDENTIAL_ACTIVATED)],
        guard=frozenset({DI.ACTIVE}),
        released_marker=issued.credential_id,
    )
    race(subject, lambda: racer(subject).apply_credential_transition(activation))

    with pytest.raises(kits.ProvisioningConflict) as caught:
        await subject.repository.apply_credential_transition(
            kits.transition(
                active,
                (enabled, kits.moved(enabled, S.REVOKED)),
                events=[kits.audit_event(302, Action.CREDENTIAL_REVOKED)],
                integration_change=kits.moved_integration(active, DI.ERROR),
            )
        )

    assert caught.value.reason is kits.Reason.CREDENTIAL_STATUS
    assert await subject.repository.get_device_integration(kits.TENANT, kits.INTEGRATION) == active
    credentials = await subject.repository.list_device_credentials(kits.INTEGRATION)
    assert {item.credential_id: item.status for item in credentials} == {
        enabled.credential_id: S.DISABLED,
        issued.credential_id: S.ENABLED,
    }
    page = await subject.repository.list_provider_audit_events(
        kits.INTEGRATION, after_sk=None, limit=10
    )
    assert kits.event_id(302) not in {event.event_id for event in page.events}


async def test_an_issue_after_a_concurrent_decommission_is_rejected(
    subject: DynamoProvisioningSubject,
) -> None:
    target = kits.integration()
    await subject.seed_device_integration(target)
    intent = kits.enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    state = await subject.repository.get_provisioning_state(kits.INTEGRATION)
    commit = kits.DecommissionCommit(
        integration_change=kits.moved_integration(target, DI.DECOMMISSIONED),
        state=state,
        fenced=(intent.credential,),
        command=kits.command_record(kits.decommission_command()),
        event=kits.audit_event(50, Action.DEVICE_DECOMMISSIONED),
    )
    race(subject, lambda: racer(subject).commit_decommission(commit))

    with pytest.raises(kits.ProvisioningConflict) as caught:
        await kits._issue(subject, target, intent.credential, 0, number=60)

    assert caught.value.reason is kits.Reason.INTEGRATION_STATUS
    stored = await subject.repository.get_device_credential(kits.INTEGRATION, kits.credential_id(1))
    assert stored is not None and stored.status is S.REQUESTED
    row = subject.item(
        subject.repository.keys.device_credential(kits.INTEGRATION, kits.credential_id(1))
    )
    assert row is not None and row["fenced_at"] == "2026-12-08T12:00:00.000000Z"
