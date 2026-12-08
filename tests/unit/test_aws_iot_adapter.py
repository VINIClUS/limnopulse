import re
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.exceptions import EndpointConnectionError
from botocore.stub import Stubber

from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AWS_IOT_PROVIDER_KEY, AwsIotThingNaming
from limnopulse_core.services.device_identity import (
    DeviceIdentityDirectory,
    DeviceIdentityFailure,
    DeviceIdentityFailureReason,
)
from limnopulse_core.services.device_provisioning import (
    DeviceIdentityProvider,
    ProviderCertificateStatus,
)
from tests.support.device_provisioning_contract_kits import INTEGRATION, OTHER_INTEGRATION

ROOT = Path(__file__).resolve().parents[2]
CORE = ROOT / "packages/core/src/limnopulse_core"
ACCOUNT = "123456789012"
REGION = "us-east-1"
POLICY = "lp-test-device"
NAMING = AwsIotThingNaming("test")
THING = NAMING.identity_name(INTEGRATION)
FINGERPRINT = "ab" * 32
OTHER = "cd" * 32
PROVIDER_TOKENS = frozenset(
    {"aws", "iot", "thing", "things", "arn", "shadow", "shadows", "greengrass", "amazon"}
)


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
        client, naming=NAMING, policy_name=POLICY, account_id=ACCOUNT
    )
    return adapter, Stubber(client), operations


def test_the_adapter_implements_the_neutral_ports() -> None:
    adapter, _, _ = stubbed()

    assert isinstance(adapter, DeviceIdentityProvider)
    assert isinstance(adapter, DeviceIdentityDirectory)
    assert adapter.provider_key == AWS_IOT_PROVIDER_KEY


def test_the_adapter_refuses_a_malformed_account_or_policy() -> None:
    client: Any = boto3.client(
        "iot", region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test"
    )
    with pytest.raises(ValueError):
        AwsIotDeviceIdentityProvider(client, naming=NAMING, policy_name=POLICY, account_id="12")
    with pytest.raises(ValueError):
        AwsIotDeviceIdentityProvider(client, naming=NAMING, policy_name="", account_id=ACCOUNT)


@pytest.mark.asyncio
async def test_create_identity_sets_the_attribute_only_at_creation() -> None:
    adapter, stub, operations = stubbed()
    arn = f"arn:aws:iot:{REGION}:{ACCOUNT}:thing/{THING}"
    stub.add_response(
        "create_thing",
        {"thingName": THING, "thingArn": arn, "thingId": "id-1"},
        {
            "thingName": THING,
            "attributePayload": {"attributes": {"device_integration_id": INTEGRATION}},
        },
    )

    with stub:
        details = await adapter.create_identity(INTEGRATION)

    assert dict(details) == {"thing_name": THING, "thing_arn": arn}
    assert operations == ["CreateThing"]


@pytest.mark.asyncio
async def test_an_existing_identity_with_another_configuration_is_a_conflict() -> None:
    adapter, stub, operations = stubbed()
    stub.add_client_error("create_thing", service_error_code="ResourceAlreadyExistsException")

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.create_identity(INTEGRATION)

    assert caught.value.reason is DeviceIdentityFailureReason.CONFLICT
    assert not caught.value.retryable
    assert operations == ["CreateThing"]


@pytest.mark.asyncio
async def test_attach_refuses_a_certificate_attached_elsewhere() -> None:
    adapter, stub, operations = stubbed()
    stub.add_response(
        "list_principal_things",
        {"things": [NAMING.identity_name(OTHER_INTEGRATION)]},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.attach_certificate(INTEGRATION, FINGERPRINT)

    assert caught.value.reason is DeviceIdentityFailureReason.CONFLICT
    assert operations == ["ListPrincipalThings"]


@pytest.mark.asyncio
async def test_attach_after_a_completed_attach_only_reattaches_the_policy() -> None:
    adapter, stub, operations = stubbed()
    stub.add_response(
        "list_principal_things",
        {"things": [THING]},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )
    stub.add_response("attach_policy", {}, {"policyName": POLICY, "target": cert_arn(FINGERPRINT)})

    with stub:
        await adapter.attach_certificate(INTEGRATION, FINGERPRINT)
        stub.assert_no_pending_responses()

    assert operations == ["ListPrincipalThings", "AttachPolicy"]


@pytest.mark.asyncio
async def test_attach_pages_through_every_principal_thing() -> None:
    adapter, stub, operations = stubbed()
    stub.add_response(
        "list_principal_things",
        {"things": [], "nextToken": "page-2"},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )
    stub.add_response(
        "list_principal_things",
        {"things": ["lp-other-di_" + "3" * 32]},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250, "nextToken": "page-2"},
    )

    with stub, pytest.raises(DeviceIdentityFailure):
        await adapter.attach_certificate(INTEGRATION, FINGERPRINT)

    assert operations == ["ListPrincipalThings", "ListPrincipalThings"]


@pytest.mark.parametrize(
    ("status", "wire"),
    [
        (ProviderCertificateStatus.ACTIVE, "ACTIVE"),
        (ProviderCertificateStatus.INACTIVE, "INACTIVE"),
        (ProviderCertificateStatus.REVOKED, "REVOKED"),
    ],
)
@pytest.mark.asyncio
async def test_set_certificate_status_maps_the_neutral_status(
    status: ProviderCertificateStatus, wire: str
) -> None:
    adapter, stub, _ = stubbed()
    stub.add_response("update_certificate", {}, {"certificateId": FINGERPRINT, "newStatus": wire})

    with stub:
        await adapter.set_certificate_status(FINGERPRINT, status)
        stub.assert_no_pending_responses()


@pytest.mark.asyncio
async def test_a_terminal_certificate_state_is_tolerated_only_when_deactivating() -> None:
    adapter, stub, _ = stubbed()
    stub.add_client_error("update_certificate", service_error_code="CertificateStateException")
    stub.add_client_error("update_certificate", service_error_code="CertificateStateException")

    with stub:
        await adapter.set_certificate_status(FINGERPRINT, ProviderCertificateStatus.INACTIVE)
        with pytest.raises(DeviceIdentityFailure) as caught:
            await adapter.set_certificate_status(FINGERPRINT, ProviderCertificateStatus.ACTIVE)

    assert caught.value.reason is DeviceIdentityFailureReason.CONFLICT


@pytest.mark.asyncio
async def test_detach_removes_the_policies_before_the_thing_principal() -> None:
    adapter, stub, operations = stubbed()
    stub.add_response(
        "list_attached_policies",
        {"policies": [{"policyName": POLICY}, {"policyName": "legacy"}], "nextMarker": "m"},
        {"target": cert_arn(FINGERPRINT), "pageSize": 250},
    )
    stub.add_response(
        "list_attached_policies",
        {"policies": []},
        {"target": cert_arn(FINGERPRINT), "pageSize": 250, "marker": "m"},
    )
    stub.add_response("detach_policy", {}, {"policyName": POLICY, "target": cert_arn(FINGERPRINT)})
    stub.add_client_error("detach_policy", service_error_code="ResourceNotFoundException")
    stub.add_response(
        "list_principal_things",
        {"things": [THING]},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )
    stub.add_response(
        "detach_thing_principal", {}, {"thingName": THING, "principal": cert_arn(FINGERPRINT)}
    )

    with stub:
        await adapter.detach_certificate(INTEGRATION, FINGERPRINT)
        stub.assert_no_pending_responses()

    assert operations == [
        "ListAttachedPolicies",
        "ListAttachedPolicies",
        "DetachPolicy",
        "DetachPolicy",
        "ListPrincipalThings",
        "DetachThingPrincipal",
    ]


@pytest.mark.asyncio
async def test_detach_skips_a_principal_not_attached_to_this_thing() -> None:
    adapter, stub, operations = stubbed()
    stub.add_response(
        "list_attached_policies",
        {"policies": []},
        {"target": cert_arn(FINGERPRINT), "pageSize": 250},
    )
    stub.add_response(
        "list_principal_things",
        {"things": []},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )

    with stub:
        await adapter.detach_certificate(INTEGRATION, FINGERPRINT)

    assert operations == ["ListAttachedPolicies", "ListPrincipalThings"]


@pytest.mark.asyncio
async def test_delete_certificate_and_identity_tolerate_absence() -> None:
    adapter, stub, operations = stubbed()
    stub.add_client_error("delete_certificate", service_error_code="ResourceNotFoundException")
    stub.add_client_error("delete_thing", service_error_code="ResourceNotFoundException")

    with stub:
        await adapter.delete_certificate(FINGERPRINT)
        await adapter.delete_identity(INTEGRATION)

    assert operations == ["DeleteCertificate", "DeleteThing"]


@pytest.mark.asyncio
async def test_list_identity_certificates_keeps_only_this_accounts_certificates() -> None:
    adapter, stub, _ = stubbed()
    stub.add_response(
        "list_thing_principals",
        {
            "principals": [
                cert_arn(FINGERPRINT),
                f"arn:aws:iot:{REGION}:999999999999:cert/{OTHER}",
                "us-east-1:cognito-identity",
            ],
            "nextToken": "next",
        },
        {"thingName": THING, "maxResults": 250},
    )
    stub.add_response(
        "list_thing_principals",
        {"principals": [cert_arn(OTHER.upper())]},
        {"thingName": THING, "maxResults": 250, "nextToken": "next"},
    )

    with stub:
        listed = await adapter.list_identity_certificates(INTEGRATION)

    assert listed == frozenset({FINGERPRINT, OTHER})


@pytest.mark.asyncio
async def test_list_identity_certificates_of_a_missing_thing_is_empty() -> None:
    adapter, stub, _ = stubbed()
    stub.add_client_error("list_thing_principals", service_error_code="ResourceNotFoundException")

    with stub:
        assert await adapter.list_identity_certificates(INTEGRATION) == frozenset()


@pytest.mark.asyncio
async def test_list_certificate_identities_returns_thing_names() -> None:
    adapter, stub, _ = stubbed()
    stub.add_response(
        "list_principal_things",
        {"things": [THING]},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )

    with stub:
        assert await adapter.list_certificate_identities(FINGERPRINT) == frozenset({THING})


@pytest.mark.asyncio
async def test_list_device_integration_ids_filters_by_the_attribute_prefix_and_name() -> None:
    adapter, stub, operations = stubbed()
    query = {
        "attributeName": "device_integration_id",
        "attributeValue": "di_",
        "usePrefixAttributeValue": True,
        "maxResults": 250,
    }
    stub.add_response(
        "list_things",
        {
            "things": [
                {"thingName": THING, "attributes": {"device_integration_id": INTEGRATION}},
                {
                    "thingName": NAMING.identity_name(OTHER_INTEGRATION),
                    "attributes": {"device_integration_id": INTEGRATION},
                },
                {
                    "thingName": "lp-cloud-" + OTHER_INTEGRATION,
                    "attributes": {"device_integration_id": OTHER_INTEGRATION},
                },
            ],
            "nextToken": "more",
        },
        query,
    )
    stub.add_response(
        "list_things",
        {
            "things": [
                {
                    "thingName": NAMING.identity_name(OTHER_INTEGRATION),
                    "attributes": {"device_integration_id": OTHER_INTEGRATION},
                }
            ]
        },
        {**query, "nextToken": "more"},
    )

    with stub:
        listed = await adapter.list_device_integration_ids()

    assert listed == frozenset({INTEGRATION, OTHER_INTEGRATION})
    assert operations == ["ListThings", "ListThings"]


@pytest.mark.parametrize(
    ("code", "reason", "retryable"),
    [
        ("ThrottlingException", DeviceIdentityFailureReason.THROTTLED, True),
        ("ServiceUnavailableException", DeviceIdentityFailureReason.UNAVAILABLE, True),
        ("InternalFailureException", DeviceIdentityFailureReason.UNAVAILABLE, True),
        ("LimitExceededException", DeviceIdentityFailureReason.THROTTLED, True),
        ("UnauthorizedException", DeviceIdentityFailureReason.UNAUTHORIZED, True),
        ("AccessDeniedException", DeviceIdentityFailureReason.UNAUTHORIZED, True),
        ("ResourceNotFoundException", DeviceIdentityFailureReason.NOT_FOUND, True),
        ("InvalidRequestException", DeviceIdentityFailureReason.REJECTED, False),
        ("DeleteConflictException", DeviceIdentityFailureReason.CONFLICT, False),
    ],
)
@pytest.mark.asyncio
async def test_provider_errors_map_to_neutral_failures(
    code: str, reason: DeviceIdentityFailureReason, retryable: bool
) -> None:
    adapter, stub, _ = stubbed()
    stub.add_response(
        "list_principal_things",
        {"things": []},
        {"principal": cert_arn(FINGERPRINT), "maxResults": 250},
    )
    stub.add_response("attach_policy", {}, {"policyName": POLICY, "target": cert_arn(FINGERPRINT)})
    stub.add_client_error(
        "attach_thing_principal", service_error_code=code, service_message="echoed detail"
    )

    with stub, pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.attach_certificate(INTEGRATION, FINGERPRINT)

    assert caught.value.reason is reason
    assert caught.value.retryable is retryable
    assert "echoed detail" not in str(caught.value)


@pytest.mark.asyncio
async def test_a_network_failure_is_retryable() -> None:
    adapter, _, _ = stubbed()

    def fail(**_: object) -> None:
        raise EndpointConnectionError(endpoint_url="https://iot.invalid")

    adapter._client.update_certificate = fail

    with pytest.raises(DeviceIdentityFailure) as caught:
        await adapter.set_certificate_status(FINGERPRINT, ProviderCertificateStatus.REVOKED)

    assert caught.value.reason is DeviceIdentityFailureReason.UNAVAILABLE
    assert caught.value.retryable


def words(path: Path) -> set[str]:
    return {word.lower() for word in re.findall(r"[A-Za-z]+", path.read_text(encoding="utf-8"))}


def test_the_failure_port_never_names_the_provider() -> None:
    assert words(CORE / "services/device_identity.py") & PROVIDER_TOKENS == set()


def test_only_adapters_and_the_worker_name_the_provider() -> None:
    allowed = {
        CORE / "adapters/aws_iot.py",
        CORE / "adapters/aws_iot_naming.py",
        CORE / "adapters/aws_clients.py",
    }
    for path in sorted((CORE / "services").glob("*.py")):
        if path not in allowed:
            assert "aws_iot" not in path.read_text(encoding="utf-8"), path.name
