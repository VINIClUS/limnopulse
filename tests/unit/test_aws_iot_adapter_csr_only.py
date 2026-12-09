import logging
import re
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.stub import Stubber
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa

from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_identity import (
    DeviceIdentityFailure,
    DeviceIdentityFailureReason,
)
from tests.support.device_identity_fakes import authority_key, pem_fingerprint, sign_request
from tests.support.device_provisioning_contract_kits import INTEGRATION, request_pem
from tests.support.provisioning_world import ProvisioningWorld

ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = "123456789012"
REGION = "us-east-1"
POLICY = "lp-test-device"
THING = AwsIotThingNaming("test").identity_name(INTEGRATION)
KEY_MARKERS = re.compile(r"private key|-----BEGIN [A-Z ]*PRIVATE KEY", re.IGNORECASE)


def cert_arn(fingerprint: str) -> str:
    return f"arn:aws:iot:{REGION}:{ACCOUNT}:cert/{fingerprint}"


def stubbed() -> tuple[AwsIotDeviceIdentityProvider, Stubber, list[str]]:
    client: Any = boto3.client(
        "iot", region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test"
    )
    operations: list[str] = []
    client.meta.events.register(
        "before-parameter-build.iot.*", lambda model, **_: operations.append(model.name)
    )
    adapter = AwsIotDeviceIdentityProvider(
        client, naming=AwsIotThingNaming("test"), policy_name=POLICY, account_id=ACCOUNT
    )
    return adapter, Stubber(client), operations


@pytest.fixture
def no_key_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    request_pem(0)
    authority_key()

    def refuse(*_: object, **__: object) -> None:
        raise AssertionError("a private key was generated")

    monkeypatch.setattr(rsa, "generate_private_key", refuse)
    monkeypatch.setattr(ec, "generate_private_key", refuse)
    monkeypatch.setattr(ed25519.Ed25519PrivateKey, "generate", refuse)


def enroll_responses(stub: Stubber, csr: str, pem: str) -> str:
    fingerprint = pem_fingerprint(pem)
    stub.add_response(
        "create_thing",
        {"thingName": THING, "thingArn": f"arn:aws:iot:{REGION}:{ACCOUNT}:thing/{THING}"},
        {
            "thingName": THING,
            "attributePayload": {"attributes": {"device_integration_id": INTEGRATION}},
        },
    )
    stub.add_response(
        "create_certificate_from_csr",
        {
            "certificateArn": cert_arn(fingerprint),
            "certificateId": fingerprint,
            "certificatePem": pem,
        },
        {"certificateSigningRequest": csr, "setAsActive": False},
    )
    stub.add_response(
        "list_principal_things",
        {"things": []},
        {"principal": cert_arn(fingerprint), "maxResults": 250},
    )
    stub.add_response("attach_policy", {}, {"policyName": POLICY, "target": cert_arn(fingerprint)})
    stub.add_response(
        "attach_thing_principal",
        {},
        {
            "thingName": THING,
            "principal": cert_arn(fingerprint),
            "thingPrincipalType": "EXCLUSIVE_THING",
        },
    )
    stub.add_response(
        "update_certificate", {}, {"certificateId": fingerprint, "newStatus": "ACTIVE"}
    )
    return fingerprint


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_key_generation")
async def test_enrollment_sends_only_the_csr_and_never_creates_keys(
    caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world = ProvisioningWorld()
    adapter, stub, operations = stubbed()
    world.flows.provider = adapter
    await world.seed()
    record = await world.enroll()
    csr = request_pem(0)
    fingerprint = enroll_responses(stub, csr, sign_request(csr, 7))

    with stub:
        assert await world.flows.run_command(record) is ProvisioningCommandStatus.SUCCEEDED
        stub.assert_no_pending_responses()

    assert operations == [
        "CreateThing",
        "CreateCertificateFromCsr",
        "ListPrincipalThings",
        "AttachPolicy",
        "AttachThingPrincipal",
        "UpdateCertificate",
    ]
    assert "CreateKeysAndCertificate" not in operations
    assert "UpdateThing" not in operations
    credential = await world.credential(1)
    assert credential.status is CredentialStatus.ISSUED
    assert credential.certificate_fingerprint == fingerprint
    assert credential.provider_details == {
        "certificate_arn": cert_arn(fingerprint),
        "thing_name": THING,
    }
    stored = credential.model_dump_json()
    assert not KEY_MARKERS.search(stored)
    assert not KEY_MARKERS.search(caplog.text)
    integration = await world.integration()
    assert integration.provider_details == {
        "thing_name": THING,
        "thing_arn": f"arn:aws:iot:{REGION}:{ACCOUNT}:thing/{THING}",
    }


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_key_generation")
async def test_create_certificate_requests_an_inactive_certificate() -> None:
    adapter, stub, operations = stubbed()
    csr = request_pem(0)
    pem = sign_request(csr, 8)
    fingerprint = pem_fingerprint(pem)
    stub.add_response(
        "create_certificate_from_csr",
        {
            "certificateArn": cert_arn(fingerprint),
            "certificateId": fingerprint,
            "certificatePem": pem,
        },
        {"certificateSigningRequest": csr, "setAsActive": False},
    )

    with stub:
        issued = await adapter.create_certificate(INTEGRATION, csr)

    assert issued.certificate_fingerprint == fingerprint
    assert issued.certificate_pem == pem
    assert operations == ["CreateCertificateFromCsr"]


@pytest.mark.asyncio
async def test_a_certificate_id_that_is_not_the_der_thumbprint_is_refused_and_deleted() -> None:
    adapter, stub, operations = stubbed()
    csr = request_pem(0)
    pem = sign_request(csr, 9)
    wrong = "0" * 64
    stub.add_response(
        "create_certificate_from_csr",
        {"certificateArn": cert_arn(wrong), "certificateId": wrong, "certificatePem": pem},
        {"certificateSigningRequest": csr, "setAsActive": False},
    )
    stub.add_response("delete_certificate", {}, {"certificateId": wrong})

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.create_certificate(INTEGRATION, csr)

    assert caught.value.reason is DeviceIdentityFailureReason.CONTRACT_VIOLATION
    assert not caught.value.retryable
    assert operations == ["CreateCertificateFromCsr", "DeleteCertificate"]


@pytest.mark.asyncio
async def test_a_response_carrying_key_material_is_refused() -> None:
    adapter, stub, _ = stubbed()
    csr = request_pem(0)
    pem = sign_request(csr, 10)
    fingerprint = pem_fingerprint(pem)
    stub.add_response(
        "create_certificate_from_csr",
        {
            "certificateArn": cert_arn(fingerprint),
            "certificateId": fingerprint,
            "certificatePem": pem
            + "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        },
        {"certificateSigningRequest": csr, "setAsActive": False},
    )
    stub.add_response("delete_certificate", {}, {"certificateId": fingerprint})

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.create_certificate(INTEGRATION, csr)

    assert caught.value.reason is DeviceIdentityFailureReason.CONTRACT_VIOLATION
    assert "PRIVATE" not in str(caught.value)


@pytest.mark.asyncio
async def test_a_rejected_csr_is_a_permanent_failure() -> None:
    adapter, stub, _ = stubbed()
    stub.add_client_error(
        "create_certificate_from_csr",
        service_error_code="InvalidRequestException",
        service_message="the CSR is invalid",
    )

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.create_certificate(INTEGRATION, request_pem(0))

    assert caught.value.reason is DeviceIdentityFailureReason.REJECTED
    assert not caught.value.retryable
    assert "the CSR is invalid" not in str(caught.value)


def test_no_runtime_module_can_create_keys_or_update_things() -> None:
    sources = [
        ROOT / "packages/core/src/limnopulse_core/adapters/aws_iot.py",
        *sorted(
            (ROOT / "packages/workers/src/limnopulse_workers").glob("aws_iot_provisioning*.py")
        ),
        ROOT / "packages/workers/src/limnopulse_workers/services/provisioning_flows.py",
        ROOT / "packages/workers/src/limnopulse_workers/services/provisioning_messages.py",
    ]
    for source in sources:
        text = source.read_text(encoding="utf-8")
        for forbidden in (
            "create_keys_and_certificate",
            "CreateKeysAndCertificate",
            "update_thing",
            "generate_private_key",
            "private_bytes",
        ):
            assert forbidden not in text, (source.name, forbidden)
