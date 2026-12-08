from typing import Any

import boto3
import pytest
from botocore.stub import Stubber

from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditAction
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_provisioning import (
    ProviderCertificateStatus,
    TransitionOutcome,
)
from tests.support.device_provisioning_contract_kits import INTEGRATION, TENANT
from tests.support.provisioning_world import ProvisioningWorld

pytestmark = pytest.mark.asyncio

S = CredentialStatus
P = ProviderCertificateStatus
C = ProvisioningCommandStatus


def silent_adapter() -> tuple[AwsIotDeviceIdentityProvider, Stubber, list[str]]:
    client: Any = boto3.client(
        "iot", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    operations: list[str] = []
    client.meta.events.register(
        "before-parameter-build.iot.*", lambda model, **_: operations.append(model.name)
    )
    adapter = AwsIotDeviceIdentityProvider(
        client,
        naming=AwsIotThingNaming("test"),
        policy_name="lp-test-device",
        account_id="123456789012",
    )
    return adapter, Stubber(client), operations


async def test_a_queued_enroll_after_decommission_makes_no_provider_call() -> None:
    world = ProvisioningWorld()
    await world.seed()
    enroll = await world.enroll()
    await world.decommission()
    adapter, stub, operations = silent_adapter()
    world.flows.provider = adapter

    with stub:
        assert await world.flows.run_command(enroll) is C.FENCED

    assert operations == []
    assert (await world.command(enroll)).status is C.FENCED
    assert (await world.credential(1)).status is S.REQUESTED


async def test_a_queued_rotate_after_decommission_makes_no_provider_call() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    rotate = await world.rotate(number=2, key=1)
    await world.decommission()
    world.provider.calls.clear()

    assert await world.flows.run_command(rotate) is C.FENCED

    assert world.provider.calls == []
    assert (await world.command(rotate)).status is C.FENCED
    assert (await world.credential(2)).status is S.REQUESTED


async def test_a_decommission_between_steps_stops_before_the_next_provider_call() -> None:
    world = ProvisioningWorld()
    await world.seed()
    enroll = await world.enroll()
    original = world.provider.create_identity

    async def create_identity(device_integration_id: str) -> Any:
        details = await original(device_integration_id)
        await world.decommission()
        return details

    world.provider.create_identity = create_identity

    assert await world.flows.run_command(enroll) is C.FENCED

    assert world.provider.provider_calls() == ["create_identity"]
    assert (await world.integration()).status is DeviceIntegrationStatus.DECOMMISSIONED


async def test_a_certificate_created_across_the_fence_is_never_recorded_or_attached() -> None:
    world = ProvisioningWorld()
    await world.seed()
    enroll = await world.enroll()
    original = world.provider.create_certificate

    async def create_certificate(device_integration_id: str, csr_pem: str) -> Any:
        issued = await original(device_integration_id, csr_pem)
        await world.decommission()
        return issued

    world.provider.create_certificate = create_certificate

    assert await world.flows.run_command(enroll) is C.FENCED

    assert (await world.credential(1)).status is S.REQUESTED
    assert (await world.credential(1)).certificate_fingerprint is None
    assert world.provider.attached == {}
    assert world.provider.policies == set()
    assert len(world.provider.deleted) == 1
    assert "attach_certificate" not in world.provider.provider_calls()


async def test_decommission_revokes_every_credential_and_removes_the_identity() -> None:
    world = ProvisioningWorld()
    old = await world.enabled()
    rotate = await world.rotate(number=2, key=1)
    await world.flows.run_command(rotate)
    new = await world.credential(2)
    assert old.certificate_fingerprint is not None and new.certificate_fingerprint is not None
    decommission = await world.decommission()

    assert await world.flows.run_command(decommission) is C.SUCCEEDED

    assert (await world.credential(1)).status is S.REVOKED
    assert (await world.credential(2)).status is S.REVOKED
    for fingerprint in (old.certificate_fingerprint, new.certificate_fingerprint):
        assert world.provider.status[fingerprint] is P.REVOKED
    assert world.provider.attached == {}
    assert world.provider.policies == set()
    assert INTEGRATION not in world.provider.identities
    calls = world.provider.provider_calls()
    assert calls.index("delete_identity") > max(
        index for index, name in enumerate(calls) if name == "detach_certificate"
    )
    integration = await world.integration()
    assert integration.status is DeviceIntegrationStatus.DECOMMISSIONED
    assert integration.tenant_id == TENANT
    assert len(await world.store.list_device_credentials(INTEGRATION)) == 2
    actions = [event.action for event in world.store.audit[INTEGRATION].values()]
    assert ProviderAuditAction.DEVICE_DECOMMISSIONED in actions
    assert actions.count(ProviderAuditAction.CREDENTIAL_REVOKED) == 2
    assert (await world.command(decommission)).status is C.SUCCEEDED


async def test_decommission_sweeps_requested_and_issued_credentials() -> None:
    world = ProvisioningWorld()
    await world.seed()
    enroll = await world.enroll()
    world.provider.fail_next("attach_certificate", Exception("crash"))
    with pytest.raises(Exception, match="crash"):
        await world.flows.run_command(enroll)
    issued = await world.credential(1)
    assert issued.status is S.ISSUED and issued.certificate_fingerprint is not None
    decommission = await world.decommission()

    assert await world.flows.run_command(decommission) is C.SUCCEEDED

    assert (await world.credential(1)).status is S.REVOKED
    assert world.provider.status[issued.certificate_fingerprint] is P.REVOKED
    assert INTEGRATION not in world.provider.identities


async def test_decommission_of_a_requested_credential_makes_no_certificate_call() -> None:
    world = ProvisioningWorld()
    await world.seed()
    await world.enroll()
    decommission = await world.decommission()

    assert await world.flows.run_command(decommission) is C.SUCCEEDED

    assert (await world.credential(1)).status is S.REVOKED
    assert "set_certificate_status" not in world.provider.provider_calls()


async def test_an_event_after_decommission_never_enables() -> None:
    world = ProvisioningWorld()
    await world.seed()
    enroll = await world.enroll()
    await world.flows.run_command(enroll)
    issued = await world.credential(1)
    assert issued.certificate_fingerprint is not None
    await world.decommission()

    assert await world.connect(issued.certificate_fingerprint) is TransitionOutcome.FENCED

    assert (await world.credential(1)).status is S.ISSUED


async def test_a_redelivered_decommission_is_idempotent() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    decommission = await world.decommission()
    assert await world.flows.run_command(decommission) is C.SUCCEEDED
    world.provider.calls.clear()
    writes = world.store.writes

    settled = await world.command(decommission)
    assert await world.flows.run_command(settled) is C.SUCCEEDED

    assert world.provider.calls == []
    assert world.store.writes == writes
