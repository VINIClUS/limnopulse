from typing import Any

import boto3
import pytest
from botocore.stub import Stubber

from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditAction, ProviderAuditOutcome
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_identity import DeviceIdentityFailure
from limnopulse_core.services.device_provisioning import (
    ProviderCertificateStatus,
    TransitionOutcome,
)
from tests.support.device_identity_fakes import conflict, rejected, unavailable
from tests.support.device_provisioning_contract_kits import INTEGRATION, credential_id
from tests.support.provisioning_world import ProvisioningWorld

pytestmark = pytest.mark.asyncio

S = CredentialStatus
P = ProviderCertificateStatus
ACCOUNT = "123456789012"
REGION = "us-east-1"


def cert_arn(fingerprint: str) -> str:
    return f"arn:aws:iot:{REGION}:{ACCOUNT}:cert/{fingerprint}"


async def rotated_world() -> tuple[ProvisioningWorld, str, str]:
    world = ProvisioningWorld()
    old = await world.enabled()
    record = await world.rotate(number=2, key=1)
    assert await world.flows.run_command(record) is ProvisioningCommandStatus.SUCCEEDED
    new = await world.credential(2)
    assert old.certificate_fingerprint is not None and new.certificate_fingerprint is not None
    return world, old.certificate_fingerprint, new.certificate_fingerprint


async def test_a_rotation_issues_the_new_certificate_and_keeps_the_old_one_enabled() -> None:
    world, old, new = await rotated_world()

    assert (await world.credential(1)).status is S.ENABLED
    assert (await world.credential(2)).status is S.ISSUED
    assert world.provider.status[old] is P.ACTIVE
    assert world.provider.status[new] is P.ACTIVE
    assert world.provider.attached == {old: INTEGRATION, new: INTEGRATION}
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id == credential_id(2)


async def test_the_old_credential_is_disabled_only_after_the_new_one_connects() -> None:
    world, old, new = await rotated_world()
    world.journal.clear()

    assert await world.connect(new) is TransitionOutcome.APPLIED

    assert (await world.credential(2)).status is S.ENABLED
    assert (await world.credential(1)).status is S.DISABLED
    assert world.provider.status[old] is P.INACTIVE
    assert world.provider.status[new] is P.ACTIVE
    assert world.provider.attached == {new: INTEGRATION}
    assert old not in world.provider.policies
    disabled_in_store = world.journal.index(f"store:{credential_id(1)}:disabled")
    deactivated = world.journal.index(f"provider:set_certificate_status:{old}:inactive")
    assert world.journal.index(f"store:{credential_id(2)}:enabled") <= disabled_in_store
    assert disabled_in_store < deactivated
    assert not any(
        entry.startswith(f"provider:set_certificate_status:{old}")
        for entry in world.journal[:disabled_in_store]
    )
    actions = {event.action for event in world.store.audit[INTEGRATION].values()}
    assert ProviderAuditAction.CREDENTIAL_ROTATED in actions
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id is None


async def test_an_event_for_the_old_certificate_during_rotation_changes_nothing() -> None:
    world, old, new = await rotated_world()
    world.provider.calls.clear()

    assert await world.connect(old) is TransitionOutcome.UNCHANGED

    assert (await world.credential(1)).status is S.ENABLED
    assert (await world.credential(2)).status is S.ISSUED
    assert world.provider.calls == []
    assert world.provider.status[old] is P.ACTIVE


async def test_a_duplicate_activation_event_is_a_noop() -> None:
    world, _, new = await rotated_world()
    assert await world.connect(new) is TransitionOutcome.APPLIED
    world.provider.calls.clear()
    writes = world.store.writes

    assert await world.connect(new) is TransitionOutcome.UNCHANGED

    assert world.provider.calls == []
    assert world.store.writes == writes


async def test_a_disconnected_or_foreign_event_never_activates() -> None:
    world, _, new = await rotated_world()
    world.provider.calls.clear()

    disconnected = world.event(new, event_type="disconnected")
    assert await world.flows.activate(disconnected, redelivered=False) is TransitionOutcome.STALE
    foreign = world.event(new, device_integration_id="di_" + "9" * 32)
    assert await world.flows.activate(foreign, redelivered=False) is TransitionOutcome.MISMATCH
    assert await world.connect("f" * 64) is TransitionOutcome.MISMATCH

    assert (await world.credential(2)).status is S.ISSUED
    assert world.provider.calls == []


async def test_a_redelivered_activation_finishes_the_retirement() -> None:
    world, old, new = await rotated_world()
    world.provider.fail_next("set_certificate_status", unavailable())

    with pytest.raises(DeviceIdentityFailure) as caught:
        await world.connect(new)
    assert caught.value.retryable
    assert (await world.credential(1)).status is S.DISABLED
    assert world.provider.status[old] is P.ACTIVE

    assert await world.connect(new, redelivered=True) is TransitionOutcome.UNCHANGED

    assert world.provider.status[old] is P.INACTIVE
    assert old not in world.provider.attached


async def test_a_rejected_replacement_fails_only_the_new_credential() -> None:
    world = ProvisioningWorld()
    old = await world.enabled()
    record = await world.rotate(number=2, key=1)
    world.provider.fail_next("create_certificate", rejected())
    world.provider.calls.clear()

    assert await world.flows.run_command(record) is ProvisioningCommandStatus.FAILED

    assert (await world.credential(2)).status is S.FAILED
    assert (await world.credential(1)).status is S.ENABLED
    assert old.certificate_fingerprint is not None
    assert world.provider.status[old.certificate_fingerprint] is P.ACTIVE
    assert world.provider.attached == {old.certificate_fingerprint: INTEGRATION}
    assert all(old.certificate_fingerprint not in call for call in world.provider.calls)
    assert (await world.command(record)).status is ProvisioningCommandStatus.FAILED
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id is None
    failed = [
        event
        for event in world.store.audit[INTEGRATION].values()
        if event.outcome is ProviderAuditOutcome.FAILED
    ]
    assert [event.action for event in failed] == [ProviderAuditAction.CREDENTIAL_ROTATED]


async def test_a_conflicting_attach_revokes_only_the_new_certificate() -> None:
    world = ProvisioningWorld()
    old = await world.enabled()
    record = await world.rotate(number=2, key=1)
    world.provider.fail_next("attach_certificate", conflict())

    assert await world.flows.run_command(record) is ProvisioningCommandStatus.FAILED

    new = await world.credential(2)
    assert new.status is S.FAILED
    assert new.certificate_fingerprint is not None
    assert world.provider.status[new.certificate_fingerprint] is P.REVOKED
    assert new.certificate_fingerprint not in world.provider.attached
    assert (await world.credential(1)).status is S.ENABLED
    assert old.certificate_fingerprint is not None
    assert world.provider.status[old.certificate_fingerprint] is P.ACTIVE


async def test_a_retryable_failure_resumes_without_a_second_certificate() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    record = await world.rotate(number=2, key=1)
    world.provider.fail_next("attach_certificate", unavailable())

    with pytest.raises(DeviceIdentityFailure):
        await world.flows.run_command(record)
    issued = await world.credential(2)
    assert issued.status is S.ISSUED
    assert issued.certificate_fingerprint is not None

    assert await world.flows.run_command(record) is ProvisioningCommandStatus.SUCCEEDED

    assert world.provider.provider_calls().count("create_certificate") == 2
    assert world.provider.status[issued.certificate_fingerprint] is P.ACTIVE
    assert (await world.credential(2)).certificate_fingerprint == issued.certificate_fingerprint


async def test_the_new_certificate_is_activated_only_after_it_is_recorded_and_attached() -> None:
    world = ProvisioningWorld()
    await world.enabled()
    record = await world.rotate(number=2, key=1)
    world.journal.clear()

    await world.flows.run_command(record)

    new = await world.credential(2)
    fingerprint = new.certificate_fingerprint
    assert fingerprint is not None
    recorded = world.journal.index(f"store:{credential_id(2)}:issued")
    attached = world.journal.index(f"provider:attach_certificate:{INTEGRATION}:{fingerprint}")
    activated = world.journal.index(f"provider:set_certificate_status:{fingerprint}:active")
    assert recorded < attached < activated
    assert new.provider_details["certificate_arn"].endswith(fingerprint)
    assert new.provider_details["thing_name"] == world.naming.identity_name(INTEGRATION)


def stubbed_adapter() -> tuple[AwsIotDeviceIdentityProvider, Stubber, list[str]]:
    client: Any = boto3.client(
        "iot", region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test"
    )
    operations: list[str] = []
    client.meta.events.register(
        "before-parameter-build.iot.*", lambda model, **_: operations.append(model.name)
    )
    adapter = AwsIotDeviceIdentityProvider(
        client,
        naming=AwsIotThingNaming("test"),
        policy_name="lp-test-device",
        account_id=ACCOUNT,
    )
    return adapter, Stubber(client), operations


async def test_the_adapter_retires_the_old_certificate_after_activation() -> None:
    world, old, new = await rotated_world()
    adapter, stub, operations = stubbed_adapter()
    world.flows.provider = adapter
    thing = AwsIotThingNaming("test").identity_name(INTEGRATION)
    stub.add_response("update_certificate", {}, {"certificateId": old, "newStatus": "INACTIVE"})
    stub.add_response(
        "list_attached_policies",
        {"policies": [{"policyName": "lp-test-device"}]},
        {"target": cert_arn(old), "pageSize": 250},
    )
    stub.add_response(
        "detach_policy", {}, {"policyName": "lp-test-device", "target": cert_arn(old)}
    )
    stub.add_response(
        "list_principal_things",
        {"things": [thing]},
        {"principal": cert_arn(old), "maxResults": 250},
    )
    stub.add_response(
        "detach_thing_principal", {}, {"thingName": thing, "principal": cert_arn(old)}
    )

    with stub:
        assert await world.connect(new) is TransitionOutcome.APPLIED
        stub.assert_no_pending_responses()

    assert operations == [
        "UpdateCertificate",
        "ListAttachedPolicies",
        "DetachPolicy",
        "ListPrincipalThings",
        "DetachThingPrincipal",
    ]
    assert (await world.credential(1)).status is S.DISABLED
    assert (await world.integration()).status is DeviceIntegrationStatus.ACTIVE
