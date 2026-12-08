import logging
from collections.abc import Callable
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from botocore.stub import Stubber

from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.provisioning import EnrollCommand
from limnopulse_core.repositories.device_credentials import (
    CredentialTransition,
    ProvisioningConflict,
    ProvisioningConflictReason,
)
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from tests.support.device_identity_fakes import pem_fingerprint, sign_request
from tests.support.device_provisioning_contract_kits import INTEGRATION
from tests.support.provisioning_world import ProvisioningWorld

pytestmark = pytest.mark.asyncio

REGION = "us-east-1"
ACCOUNT = "123456789012"
POLICY = "lp-test-device"
NAMING = AwsIotThingNaming("test")
THING = NAMING.identity_name(INTEGRATION)
THING_ARN = f"arn:aws:iot:{REGION}:{ACCOUNT}:thing/{THING}"


def cert_arn(certificate_id: str) -> str:
    return f"arn:aws:iot:{REGION}:{ACCOUNT}:cert/{certificate_id}"


def transaction_cancelled() -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": "None"}, {"Code": "TransactionConflict"}],
        },
        "TransactWriteItems",
    )


def internal_error() -> ClientError:
    return ClientError(
        {"Error": {"Code": "InternalServerError", "Message": "try again"}},
        "TransactWriteItems",
    )


def read_timeout() -> ReadTimeoutError:
    return ReadTimeoutError(endpoint_url="https://dynamodb.us-east-1.amazonaws.com")


DEFINITIVE: dict[str, Callable[[], Exception]] = {
    "transaction-cancelled": transaction_cancelled,
    "credential-conflict": lambda: ProvisioningConflict(
        ProvisioningConflictReason.CREDENTIAL_STATUS
    ),
}
AMBIGUOUS: dict[str, Callable[[], Exception]] = {
    "internal-error": internal_error,
    "read-timeout": read_timeout,
}


class StubbedIot:
    def __init__(self) -> None:
        client: Any = boto3.client(
            "iot", region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test"
        )
        self.operations: list[str] = []
        client.meta.events.register(
            "before-parameter-build.iot.*", lambda model, **_: self.operations.append(model.name)
        )
        self.adapter = AwsIotDeviceIdentityProvider(
            client, naming=NAMING, policy_name=POLICY, account_id=ACCOUNT
        )
        self.stub = Stubber(client)
        self.created: list[str] = []
        self.deleted: list[str] = []
        self._serial = 500

    def create_thing(self) -> None:
        self.stub.add_response(
            "create_thing",
            {"thingName": THING, "thingArn": THING_ARN, "thingId": "thing-1"},
            {
                "thingName": THING,
                "attributePayload": {"attributes": {"device_integration_id": INTEGRATION}},
            },
        )

    def create_certificate(self, csr_pem: str) -> str:
        self._serial += 1
        pem = sign_request(csr_pem, self._serial)
        certificate_id = pem_fingerprint(pem)
        self.stub.add_response(
            "create_certificate_from_csr",
            {
                "certificateArn": cert_arn(certificate_id),
                "certificateId": certificate_id,
                "certificatePem": pem,
            },
            {"certificateSigningRequest": csr_pem, "setAsActive": False},
        )
        self.created.append(certificate_id)
        return certificate_id

    def delete_certificate(self, certificate_id: str) -> None:
        self.stub.add_response("delete_certificate", {}, {"certificateId": certificate_id})
        self.deleted.append(certificate_id)

    def attach_and_activate(self, certificate_id: str) -> None:
        target = cert_arn(certificate_id)
        self.stub.add_response(
            "list_principal_things", {"things": []}, {"principal": target, "maxResults": 250}
        )
        self.stub.add_response("attach_policy", {}, {"policyName": POLICY, "target": target})
        self.stub.add_response(
            "attach_thing_principal",
            {},
            {"thingName": THING, "principal": target, "thingPrincipalType": "EXCLUSIVE_THING"},
        )
        self.stub.add_response(
            "update_certificate", {}, {"certificateId": certificate_id, "newStatus": "ACTIVE"}
        )


async def enrolled() -> tuple[ProvisioningWorld, StubbedIot, ProvisioningCommandRecord, str]:
    iot = StubbedIot()
    world = ProvisioningWorld(provider=iot.adapter)
    await world.seed()
    record = await world.enroll()
    command = record.command()
    assert isinstance(command, EnrollCommand)
    return world, iot, record, command.csr_pem


async def recorded_fingerprints(world: ProvisioningWorld) -> set[str]:
    return {
        credential.certificate_fingerprint
        for credential in await world.store.list_device_credentials(INTEGRATION)
        if credential.certificate_fingerprint is not None
    }


async def assert_no_orphan(world: ProvisioningWorld, iot: StubbedIot) -> None:
    iot.stub.assert_no_pending_responses()
    recorded = await recorded_fingerprints(world)
    assert set(iot.created) <= recorded | set(iot.deleted)
    assert not recorded & set(iot.deleted)


def fail_transition_once(
    world: ProvisioningWorld,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    *,
    commit: bool,
    after: Callable[[], None] = lambda: None,
) -> None:
    original = world.store.apply_credential_transition
    armed = [True]

    async def transition(change: CredentialTransition) -> None:
        if not armed[0]:
            await original(change)
            return
        armed[0] = False
        if commit:
            await original(change)
        after()
        raise error

    monkeypatch.setattr(world.store, "apply_credential_transition", transition)


@pytest.mark.parametrize("failure", list(DEFINITIVE), ids=list(DEFINITIVE))
async def test_a_definitive_record_failure_deletes_the_new_certificate(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    first = iot.create_certificate(csr_pem)
    iot.delete_certificate(first)
    fail_transition_once(world, monkeypatch, DEFINITIVE[failure](), commit=False)

    with iot.stub, pytest.raises(type(DEFINITIVE[failure]())):
        await world.flows.run_command(record)

    await assert_no_orphan(world, iot)
    assert iot.operations == ["CreateThing", "CreateCertificateFromCsr", "DeleteCertificate"]
    credential = await world.credential(1)
    assert credential.status is CredentialStatus.REQUESTED
    assert credential.certificate_fingerprint is None
    assert (await world.command(record)).status is ProvisioningCommandStatus.ACCEPTED


@pytest.mark.parametrize("failure", list(DEFINITIVE), ids=list(DEFINITIVE))
async def test_the_next_delivery_after_a_definitive_failure_issues_a_fresh_certificate(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    first = iot.create_certificate(csr_pem)
    iot.delete_certificate(first)
    iot.create_thing()
    second = iot.create_certificate(csr_pem)
    iot.attach_and_activate(second)
    fail_transition_once(world, monkeypatch, DEFINITIVE[failure](), commit=False)

    with iot.stub:
        with pytest.raises(type(DEFINITIVE[failure]())):
            await world.flows.run_command(record)
        settled = await world.flows.run_command(record)

    assert settled is ProvisioningCommandStatus.SUCCEEDED
    await assert_no_orphan(world, iot)
    credential = await world.credential(1)
    assert credential.status is CredentialStatus.ISSUED
    assert credential.certificate_fingerprint == second
    assert iot.deleted == [first]


@pytest.mark.parametrize("failure", list(AMBIGUOUS), ids=list(AMBIGUOUS))
async def test_an_ambiguous_failure_that_committed_keeps_and_attaches_the_certificate(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    certificate = iot.create_certificate(csr_pem)
    iot.attach_and_activate(certificate)
    fail_transition_once(world, monkeypatch, AMBIGUOUS[failure](), commit=True)

    with iot.stub:
        settled = await world.flows.run_command(record)

    assert settled is ProvisioningCommandStatus.SUCCEEDED
    await assert_no_orphan(world, iot)
    assert iot.deleted == []
    credential = await world.credential(1)
    assert credential.status is CredentialStatus.ISSUED
    assert credential.certificate_fingerprint == certificate


@pytest.mark.parametrize("failure", list(AMBIGUOUS), ids=list(AMBIGUOUS))
async def test_an_ambiguous_failure_that_did_not_commit_deletes_the_certificate(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    certificate = iot.create_certificate(csr_pem)
    iot.delete_certificate(certificate)
    fail_transition_once(world, monkeypatch, AMBIGUOUS[failure](), commit=False)

    with iot.stub, pytest.raises(type(AMBIGUOUS[failure]())):
        await world.flows.run_command(record)

    await assert_no_orphan(world, iot)
    credential = await world.credential(1)
    assert credential.status is CredentialStatus.REQUESTED
    assert credential.certificate_fingerprint is None


async def test_an_unknown_outcome_keeps_the_certificate_when_the_re_read_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    iot.create_certificate(csr_pem)
    unreadable = internal_error()
    fail_transition_once(
        world,
        monkeypatch,
        internal_error(),
        commit=False,
        after=lambda: world.store.fail_next("get_device_credential", unreadable),
    )

    with iot.stub, pytest.raises(ClientError) as caught:
        await world.flows.run_command(record)

    assert caught.value is unreadable
    iot.stub.assert_no_pending_responses()
    assert iot.operations == ["CreateThing", "CreateCertificateFromCsr"]
    assert (await world.credential(1)).status is CredentialStatus.REQUESTED


async def test_a_failed_discard_logs_the_certificate_id(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    world, iot, record, csr_pem = await enrolled()
    iot.create_thing()
    certificate = iot.create_certificate(csr_pem)
    iot.stub.add_client_error(
        "delete_certificate",
        service_error_code="ServiceUnavailableException",
        expected_params={"certificateId": certificate},
    )
    fail_transition_once(world, monkeypatch, transaction_cancelled(), commit=False)

    with (
        caplog.at_level(logging.WARNING, logger="limnopulse.provisioning"),
        iot.stub,
        pytest.raises(ClientError),
    ):
        await world.flows.run_command(record)

    iot.stub.assert_no_pending_responses()
    assert any(certificate in entry.getMessage() for entry in caplog.records)
