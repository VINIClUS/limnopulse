from datetime import timedelta

import pytest

from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.provider_audit import ProviderAuditAction, ProviderAuditOutcome
from limnopulse_core.repositories.device_credentials import CertificateBinding
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_provisioning import ProviderCertificateStatus
from tests.support.device_identity_fakes import unavailable
from tests.support.device_provisioning_contract_kits import (
    INTEGRATION,
    OTHER_INTEGRATION,
    credential_id,
    other_integration,
    request_pem,
)
from tests.support.provisioning_world import IN_FLIGHT_TIMEOUT, ProvisioningWorld

pytestmark = pytest.mark.asyncio

S = CredentialStatus
P = ProviderCertificateStatus


async def test_an_unmapped_certificate_on_the_identity_is_deactivated_detached_and_deleted() -> (
    None
):
    world = ProvisioningWorld()
    enabled = await world.enabled()
    orphan = world.provider.adopt(INTEGRATION, request_pem(4))

    await world.flows.reconcile(INTEGRATION)

    assert orphan in world.provider.deleted
    assert orphan not in world.provider.attached
    assert orphan not in world.provider.policies
    calls = [call for call in world.provider.calls if orphan in call]
    assert [call[0] for call in calls] == [
        "set_certificate_status",
        "detach_certificate",
        "delete_certificate",
    ]
    assert calls[0][2] == P.INACTIVE.value
    assert enabled.certificate_fingerprint is not None
    assert world.provider.status[enabled.certificate_fingerprint] is P.ACTIVE
    assert world.provider.attached[enabled.certificate_fingerprint] == INTEGRATION


async def test_a_certificate_bound_to_another_integration_is_only_detached() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    await world.store.seed_device_integration(other_integration())
    foreign = world.provider.adopt(INTEGRATION, request_pem(5))
    world.store.bindings[("mqtt_direct", foreign)] = CertificateBinding(
        provider_key="mqtt_direct",
        certificate_fingerprint=foreign,
        tenant_id="tenant-b",
        device_integration_id=OTHER_INTEGRATION,
        credential_id=credential_id(7),
        status=S.ENABLED,
    )

    await world.flows.reconcile(INTEGRATION)

    assert foreign not in world.provider.attached
    assert world.provider.status[foreign] is P.ACTIVE
    assert foreign not in world.provider.deleted


async def test_a_disabled_credential_left_attached_is_deactivated_and_detached() -> None:
    world = ProvisioningWorld()
    old = await world.enabled()
    record = await world.rotate(number=2, key=1)
    await world.flows.run_command(record)
    new = await world.credential(2)
    assert new.certificate_fingerprint is not None and old.certificate_fingerprint is not None
    world.provider.fail_next("set_certificate_status", unavailable())
    with pytest.raises(Exception):
        await world.connect(new.certificate_fingerprint)
    assert world.provider.attached.get(old.certificate_fingerprint) == INTEGRATION

    await world.flows.reconcile(INTEGRATION)

    assert world.provider.status[old.certificate_fingerprint] is P.INACTIVE
    assert old.certificate_fingerprint not in world.provider.attached
    assert world.provider.status[new.certificate_fingerprint] is P.ACTIVE
    assert world.provider.attached[new.certificate_fingerprint] == INTEGRATION


async def test_backing_certificates_are_never_touched() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    world.provider.calls.clear()

    await world.flows.reconcile(INTEGRATION)

    assert world.provider.provider_calls() == ["list_identity_certificates"]


async def test_a_stranded_rotation_marker_fails_after_the_timeout() -> None:
    world = ProvisioningWorld()
    old = await world.enabled()
    record = await world.rotate(number=2, key=1)
    await world.flows.run_command(record)
    new = await world.credential(2)
    assert new.certificate_fingerprint is not None
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))

    await world.flows.reconcile(INTEGRATION)

    assert (await world.credential(2)).status is S.FAILED
    assert (await world.credential(1)).status is S.ENABLED
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id is None
    assert world.provider.status[new.certificate_fingerprint] is P.REVOKED
    assert new.certificate_fingerprint not in world.provider.attached
    assert old.certificate_fingerprint is not None
    assert world.provider.status[old.certificate_fingerprint] is P.ACTIVE
    failed = [
        event.action
        for event in world.store.audit[INTEGRATION].values()
        if event.outcome is ProviderAuditOutcome.FAILED
    ]
    assert failed == [ProviderAuditAction.CREDENTIAL_ROTATED]
    assert (await world.command(record)).status is ProvisioningCommandStatus.SUCCEEDED
    next_rotation = await world.rotate(number=3, key=2)
    assert (await world.credential(3)).status is S.REQUESTED
    assert next_rotation.credential_id == credential_id(3)


async def test_a_young_rotation_marker_is_kept() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    record = await world.rotate(number=2, key=1)
    await world.flows.run_command(record)
    world.advance(IN_FLIGHT_TIMEOUT - timedelta(seconds=1))

    await world.flows.reconcile(INTEGRATION)

    assert (await world.credential(2)).status is S.ISSUED
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id == credential_id(2)


async def test_a_stranded_requested_enrollment_fails_after_the_timeout() -> None:
    world = ProvisioningWorld()
    await world.seed()
    record = await world.enroll()
    world.provider.fail_next("create_certificate", unavailable())
    with pytest.raises(Exception):
        await world.flows.run_command(record)
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))

    await world.flows.reconcile(INTEGRATION)

    assert (await world.credential(1)).status is S.FAILED
    assert await world.flows.run_command(record) is ProvisioningCommandStatus.FAILED


async def test_the_scheduled_pass_visits_every_listed_identity_and_isolates_failures() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    orphan = world.provider.adopt(INTEGRATION, request_pem(4))
    world.provider.identities["di_" + "8" * 32] = {"thing_name": "lp-test-di_" + "8" * 32}

    result = await world.flows.reconcile_all(world.provider)

    assert result.visited == 2
    assert result.failed == 0
    assert orphan in world.provider.deleted

    world.provider.fail_next("list_identity_certificates", unavailable())
    again = await world.flows.reconcile_all(world.provider)
    assert again.visited == 2
    assert again.failed == 1


async def test_reconcile_after_decommission_revokes_and_removes_the_identity() -> None:
    world = ProvisioningWorld()
    enabled = await world.enabled()
    await world.decommission()
    assert enabled.certificate_fingerprint is not None

    await world.flows.reconcile(INTEGRATION)

    assert (await world.credential(1)).status is S.REVOKED
    assert world.provider.status[enabled.certificate_fingerprint] is P.REVOKED
    assert world.provider.attached == {}
    assert INTEGRATION not in world.provider.identities
