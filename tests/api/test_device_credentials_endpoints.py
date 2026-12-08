import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import pytest
import yaml
from botocore.exceptions import BotoCoreError, ClientError
from botocore.stub import ANY, Stubber
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from pydantic import ValidationError

from limnopulse_api.adapters.sqs_provisioning_commands import SqsProvisioningCommandPublisher
from limnopulse_api.api.v2.router import build_v2_router
from limnopulse_api.api.v2.routers import device_credentials
from limnopulse_api.auth.dev import DevAuthProvider
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_api.services.device_credentials import (
    ProvisioningQueueUnavailable,
    decommission_command_id,
    idempotent_command_id,
)
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from limnopulse_core.adapters.dynamodb_devices_v2 import (
    DynamoDeviceComponentRepository,
    device_v2_to_item,
)
from limnopulse_core.adapters.dynamodb_integrations import (
    DynamoIntegrationRepository,
    device_integration_to_item,
    external_identity_lookup_to_item,
    integration_account_to_item,
)
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.devices_v2 import DeviceV2
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccount,
    IntegrationAccountStatus,
)
from limnopulse_core.domain.provider_audit import ProviderAuditActor, ProviderAuditActorKind
from limnopulse_core.domain.provisioning import (
    PROVISIONING_COMMAND_SCHEMA,
    ConnectionEvent,
    DecommissionCommand,
    EnrollCommand,
    RotateCommand,
    parse_provisioning_command,
)
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from limnopulse_core.services.device_provisioning import (
    DeviceProvisioningService,
    IssuedCertificate,
)
from limnopulse_core.services.trusted_mapping import provider_identity_hash
from tests.support.device_provisioning_contract_kits import (
    certificate,
    fingerprint,
    public_key,
    request_pem,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.provider_certificates import (
    csr_pem,
    ed25519_key,
    private_key_pem,
    with_tampered_signature,
)
from tests.unit.test_dynamodb_integration_resolver import (
    AUDIT_TABLE,
    DOMAIN_TABLE,
    FaultingClient,
)

ROOT = Path(__file__).resolve().parents[2]
TENANT = "tnt_a"
OTHER_TENANT = "tnt_b"
SUB = "sub_1"
DEVICE = "dev_" + "3" * 32
OTHER_DEVICE = "dev_" + "4" * 32
ACCOUNT = "ia_" + "1" * 32
HTTPS_ACCOUNT = "ia_" + "6" * 32
OTHER_ACCOUNT = "ia_" + "8" * 32
INTEGRATION = "di_" + "2" * 32
SECOND_INTEGRATION = "di_" + "9" * 32
HTTPS_INTEGRATION = "di_" + "5" * 32
FOREIGN_INTEGRATION = "di_" + "7" * 32
ENVIRONMENT = "cloud"
QUEUE_URL = (
    "https://sqs.us-east-2.amazonaws.com/123456789012/limnopulse-cloud-provisioning-commands"
)
CREATED = datetime(2026, 12, 1, tzinfo=UTC)
WORKER = ProviderAuditActor(kind=ProviderAuditActorKind.WORKER, id="provisioning-worker")
USER = {"kind": "user", "id": SUB}
COMMAND_ID = re.compile(r"^cmd_[0-9a-f]{32}$")
CREDENTIAL_ID = re.compile(r"^cred_[0-9a-f]{32}$")
WRITE_OPERATIONS = frozenset({"put_item", "update_item", "delete_item", "transact_write_items"})
NAMING = AwsIotThingNaming(ENVIRONMENT)


def base(tenant: str = TENANT, integration: str = INTEGRATION) -> str:
    return f"/v2/tenants/{tenant}/device-integrations/{integration}"


def credentials_path(tenant: str = TENANT, integration: str = INTEGRATION) -> str:
    return f"{base(tenant, integration)}/credentials"


def rotations_path(credential_id: str, integration: str = INTEGRATION) -> str:
    return f"{credentials_path(integration=integration)}/{credential_id}/rotations"


def command_path(command_id: str, integration: str = INTEGRATION) -> str:
    return f"{base(integration=integration)}/provisioning-commands/{command_id}"


def audit_path(integration: str = INTEGRATION) -> str:
    return f"{base(integration=integration)}/audit-events"


def lifecycle_path(device: str = DEVICE, integration: str = INTEGRATION) -> str:
    return f"/v2/tenants/{TENANT}/devices/{device}/integrations/{integration}/status"


class FakeMembershipService:
    def __init__(self, role: TenantRole) -> None:
        self.role = role

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        if cognito_sub != SUB or tenant_id != TENANT:
            return None
        return Membership(
            tenant_id=tenant_id,
            cognito_sub=cognito_sub,
            role=self.role,
            created_at=CREATED,
            updated_at=CREATED,
            version=1,
        )


class RecordingPublisher:
    def __init__(self) -> None:
        self.bodies: list[str] = []
        self.failures = 0

    async def publish(self, record: ProvisioningCommandRecord) -> None:
        if self.failures:
            self.failures -= 1
            raise ProvisioningQueueUnavailable("provisioning queue unavailable")
        self.bodies.append(record.command_json)


async def _unavailable(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "service unavailable"})


def _account(**overrides: Any) -> IntegrationAccount:
    values: dict[str, Any] = {
        "tenant_id": TENANT,
        "integration_account_id": ACCOUNT,
        "provider_key": "mqtt_direct",
        "display_name": "Direct MQTT",
        "status": IntegrationAccountStatus.ACTIVE,
        "created_at": CREATED,
        "updated_at": CREATED,
        "version": 1,
    }
    values.update(overrides)
    return IntegrationAccount(**values)


def _device(**overrides: Any) -> DeviceV2:
    values: dict[str, Any] = {
        "tenant_id": TENANT,
        "device_id": DEVICE,
        "name": "Probe hub",
        "created_at": CREATED,
        "updated_at": CREATED,
        "version": 1,
    }
    values.update(overrides)
    return DeviceV2(**values)


def _integration(**overrides: Any) -> DeviceIntegration:
    values: dict[str, Any] = {
        "tenant_id": TENANT,
        "device_integration_id": INTEGRATION,
        "device_id": DEVICE,
        "integration_account_id": ACCOUNT,
        "provider_key": "mqtt_direct",
        "status": DeviceIntegrationStatus.PROVISIONING,
        "created_at": CREATED,
        "updated_at": CREATED,
        "version": 1,
    }
    values.update(overrides)
    if "external_identity_hash" not in values:
        values["external_identity_hash"] = provider_identity_hash(
            NAMING, values["device_integration_id"]
        )
    return DeviceIntegration(**values)


class World:
    def __init__(self) -> None:
        self.store = IngestionDynamoClient()
        self.client = FaultingClient(self.store)
        self.integrations = DynamoIntegrationRepository(
            DOMAIN_TABLE, self.client, audit_table_name=AUDIT_TABLE
        )
        self.devices = DynamoDeviceComponentRepository(DOMAIN_TABLE, self.client)
        self.provisioning = DynamoDeviceProvisioningRepository(
            DOMAIN_TABLE, self.client, audit_table_name=AUDIT_TABLE
        )
        self.worker = DeviceProvisioningService(self.provisioning)
        self.publisher = RecordingPublisher()
        self.put(integration_account_to_item(_account(), self.integrations.keys))
        self.put(
            integration_account_to_item(
                _account(integration_account_id=HTTPS_ACCOUNT, provider_key="https_direct"),
                self.integrations.keys,
            )
        )
        self.put(
            integration_account_to_item(
                _account(tenant_id=OTHER_TENANT, integration_account_id=OTHER_ACCOUNT),
                self.integrations.keys,
            )
        )
        self.put(device_v2_to_item(_device()))
        self.put(device_v2_to_item(_device(device_id=OTHER_DEVICE)))
        self.put(device_v2_to_item(_device(tenant_id=OTHER_TENANT)))
        self.seed(_integration())
        self.seed(_integration(device_integration_id=SECOND_INTEGRATION, device_id=OTHER_DEVICE))
        self.seed(
            _integration(
                device_integration_id=HTTPS_INTEGRATION,
                integration_account_id=HTTPS_ACCOUNT,
                provider_key="https_direct",
                external_identity_hash="b" * 64,
            )
        )
        self.seed(
            _integration(
                tenant_id=OTHER_TENANT,
                device_integration_id=FOREIGN_INTEGRATION,
                integration_account_id=OTHER_ACCOUNT,
            )
        )

    def put(self, item: dict[str, Any]) -> None:
        self.store.put_item(TableName=DOMAIN_TABLE, Item=self.integrations.serialize_item(item))

    def seed(self, integration: DeviceIntegration) -> None:
        self.put(device_integration_to_item(integration, self.integrations.keys))
        self.put(external_identity_lookup_to_item(integration, self.integrations.keys))

    def writes(self) -> list[Any]:
        return [call for call in self.client.calls if call.operation in WRITE_OPERATIONS]

    async def integration(self, integration: str = INTEGRATION) -> DeviceIntegration:
        stored = await self.provisioning.get_device_integration(TENANT, integration)
        assert stored is not None
        return stored

    async def command(
        self, command_id: str, integration: str = INTEGRATION
    ) -> ProvisioningCommandRecord:
        stored = await self.provisioning.get_provisioning_command(integration, command_id)
        assert stored is not None
        return stored

    async def issue(self, credential_id: str, index: int) -> str:
        await self.worker.record_issued(
            INTEGRATION,
            credential_id,
            IssuedCertificate(
                certificate_fingerprint=fingerprint(index), certificate_pem=certificate(index)
            ),
            actor=WORKER,
        )
        return fingerprint(index)

    async def connect(self, certificate_fingerprint: str) -> None:
        event = ConnectionEvent.model_validate(
            {
                "schema": "connection-event@1",
                "client_id": NAMING.identity_name(INTEGRATION),
                "principal_id": certificate_fingerprint,
                "event_type": "connected",
                "occurred_at_ms": int(datetime.now(UTC).timestamp() * 1000),
                "session_id": "session-1",
            }
        )
        await self.worker.activate_on_connection(event, NAMING, actor=WORKER)


def app_for(
    world: World,
    role: str = "owner",
    *,
    publisher: object | None = None,
    published: bool = True,
    naming: object | None = NAMING,
) -> TestClient:
    app = FastAPI()
    app.include_router(build_v2_router(), prefix="/v2")
    app.add_exception_handler(BotoCoreError, _unavailable)
    app.add_exception_handler(ClientError, _unavailable)
    app.state.auth_provider = DevAuthProvider()
    app.state.membership_service = FakeMembershipService(TenantRole(role))
    app.state.integration_repository = world.integrations
    app.state.integration_lifecycle_repository = world.integrations
    app.state.device_component_repository = world.devices
    app.state.device_provisioning_repository = world.provisioning
    if naming is not None:
        app.state.provider_identity_naming = naming
    if published:
        app.state.provisioning_command_publisher = (
            world.publisher if publisher is None else publisher
        )
    return TestClient(app, headers={"X-Dev-User-Sub": SUB})


def enroll(
    client: TestClient, csr: str, *, key: str = "enroll-key-0001", integration: str = INTEGRATION
) -> Any:
    return client.post(
        credentials_path(integration=integration),
        json={"csr_pem": csr},
        headers={"Idempotency-Key": key},
    )


def rotate(client: TestClient, credential_id: str, csr: str, *, key: str) -> Any:
    return client.post(
        rotations_path(credential_id), json={"csr_pem": csr}, headers={"Idempotency-Key": key}
    )


async def enabled_credential(world: World, client: TestClient) -> str:
    response = enroll(client, request_pem(0))
    assert response.status_code == 202
    credential_id = response.json()["credential_id"]
    await world.connect(await world.issue(credential_id, 0))
    assert (await world.integration()).status is DeviceIntegrationStatus.ACTIVE
    return str(credential_id)


def test_the_router_has_exactly_the_five_credential_routes_and_no_provider_name() -> None:
    routes = {
        (route.path, method)
        for route in device_credentials.router.routes
        for method in getattr(route, "methods", ())
    }

    assert routes == {
        ("/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials", "POST"),
        ("/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials", "GET"),
        (
            "/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials"
            "/{credential_id}/rotations",
            "POST",
        ),
        (
            "/tenants/{tenant_id}/device-integrations/{device_integration_id}"
            "/provisioning-commands/{command_id}",
            "GET",
        ),
        ("/tenants/{tenant_id}/device-integrations/{device_integration_id}/audit-events", "GET"),
    }
    assert not any("iot" in path.lower() for path, _ in routes)


@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["owner", "admin"])
async def test_a_writer_enrolls_a_csr_and_gets_the_accepted_command(role: str) -> None:
    world = World()
    client = app_for(world, role)

    response = enroll(client, request_pem(0))

    assert response.status_code == 202
    body = response.json()
    assert COMMAND_ID.fullmatch(body["command_id"])
    assert CREDENTIAL_ID.fullmatch(body["credential_id"])
    assert body["command_id"] == idempotent_command_id(TENANT, INTEGRATION, "enroll-key-0001")
    assert {
        key: body[key]
        for key in ("tenant_id", "device_integration_id", "kind", "status", "schema_version")
    } == {
        "tenant_id": TENANT,
        "device_integration_id": INTEGRATION,
        "kind": "enroll",
        "status": "accepted",
        "schema_version": 2,
    }
    assert body["replaces_credential_id"] is None
    assert response.headers["location"] == command_path(body["command_id"])
    record = await world.command(body["command_id"])
    assert world.publisher.bodies == [record.command_json]
    sent = parse_provisioning_command(world.publisher.bodies[0])
    assert isinstance(sent, EnrollCommand)
    assert sent == record.command()
    assert sent.requested_by.model_dump(mode="json") == USER
    stored = await world.provisioning.get_device_credential(INTEGRATION, body["credential_id"])
    assert stored is not None
    assert stored.status is CredentialStatus.REQUESTED
    assert stored.public_key_sha256 == public_key(0)


@pytest.mark.parametrize("role", ["member", "viewer"])
def test_readers_cannot_enroll_or_rotate(role: str) -> None:
    world = World()
    client = app_for(world, role)

    responses = [
        enroll(client, request_pem(0)),
        rotate(client, "cred_" + "1" * 32, request_pem(1), key="rotate-key-0001"),
    ]

    assert [response.status_code for response in responses] == [403, 403]
    assert world.writes() == []
    assert world.publisher.bodies == []


@pytest.mark.parametrize("role", ["member", "viewer"])
def test_readers_list_credentials_and_read_commands_but_not_the_audit(role: str) -> None:
    world = World()
    client = app_for(world, role)

    assert client.get(credentials_path()).status_code == 200
    assert client.get(command_path("cmd_" + "0" * 32)).status_code == 404
    assert client.get(audit_path()).status_code == 403


def test_a_non_member_tenant_is_forbidden() -> None:
    world = World()
    client = app_for(world)

    response = client.get(credentials_path(tenant=OTHER_TENANT, integration=FOREIGN_INTEGRATION))

    assert response.status_code == 403


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("post", credentials_path(integration=FOREIGN_INTEGRATION), {"csr_pem": request_pem(0)}),
        ("get", credentials_path(integration=FOREIGN_INTEGRATION), None),
        (
            "post",
            rotations_path("cred_" + "1" * 32, integration=FOREIGN_INTEGRATION),
            {"csr_pem": request_pem(0)},
        ),
        ("get", command_path("cmd_" + "1" * 32, integration=FOREIGN_INTEGRATION), None),
        ("get", audit_path(integration=FOREIGN_INTEGRATION), None),
    ],
)
def test_a_device_integration_of_another_tenant_is_not_found(
    method: str, path: str, body: dict[str, str] | None
) -> None:
    world = World()
    client = app_for(world)

    response = client.request(
        method.upper(), path, json=body, headers={"Idempotency-Key": "cross-tenant-0001"}
    )

    assert response.status_code == 404
    assert response.json() == {"detail": "not found"}
    assert world.writes() == []
    assert world.publisher.bodies == []


def _two_requests() -> str:
    return request_pem(0) + request_pem(1)


@pytest.mark.parametrize(
    ("csr", "reason"),
    [
        (private_key_pem(ed25519_key()), "private_key"),
        (with_tampered_signature(request_pem(0)), "signature_invalid"),
        (csr_pem(ed25519_key()), "key_not_allowed"),
        (_two_requests(), "not_a_single_request"),
        ("-----BEGIN CERTIFICATE REQUEST-----\n" + "A" * 5000 + "\n", "too_large"),
        ("not a pem", "not_a_single_request"),
    ],
)
def test_an_invalid_csr_is_rejected_without_echo(csr: str, reason: str) -> None:
    world = World()
    client = app_for(world)

    response = enroll(client, csr)

    assert response.status_code == 422
    assert reason in response.text
    assert "BEGIN" not in response.text
    assert "PRIVATE" not in response.text
    assert world.writes() == []
    assert world.publisher.bodies == []


def test_a_private_key_is_refused_in_any_field() -> None:
    world = World()
    client = app_for(world)
    secret = private_key_pem(ed25519_key())

    responses = [
        client.post(
            credentials_path(),
            json={"csr_pem": request_pem(0), "private_key_pem": secret},
            headers={"Idempotency-Key": "enroll-key-0001"},
        ),
        enroll(client, secret),
        rotate(client, "cred_" + "1" * 32, secret, key="rotate-key-0001"),
    ]

    assert [response.status_code for response in responses] == [422, 422, 422]
    assert all("PRIVATE KEY" not in response.text for response in responses)
    assert all(secret.splitlines()[1] not in response.text for response in responses)
    assert world.writes() == []
    assert world.publisher.bodies == []


def test_an_enrollment_needs_an_idempotency_key() -> None:
    world = World()
    client = app_for(world)

    response = client.post(credentials_path(), json={"csr_pem": request_pem(0)})

    assert response.status_code == 422
    assert world.writes() == []


@pytest.mark.asyncio
async def test_a_replayed_enrollment_returns_the_same_command_and_republishes_it() -> None:
    world = World()
    client = app_for(world)

    first = enroll(client, request_pem(0))
    second = enroll(client, request_pem(0))

    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    record = await world.command(first.json()["command_id"])
    assert world.publisher.bodies == [record.command_json, record.command_json]
    credentials = await world.provisioning.list_device_credentials(INTEGRATION)
    assert [item.credential_id for item in credentials] == [first.json()["credential_id"]]


def test_a_reused_key_with_another_body_is_a_conflict() -> None:
    world = World()
    client = app_for(world)
    first = enroll(client, request_pem(0))

    reused = enroll(client, request_pem(1))

    assert first.status_code == 202
    assert reused.status_code == 409
    assert reused.json() == {"detail": "command_reused"}
    assert len(world.publisher.bodies) == 1


@pytest.mark.asyncio
async def test_a_failed_send_is_503_and_a_retry_with_the_same_key_resumes() -> None:
    world = World()
    client = app_for(world)
    world.publisher.failures = 1

    failed = enroll(client, request_pem(0))

    assert failed.status_code == 503
    assert failed.json() == {"detail": "service unavailable"}
    command_id = idempotent_command_id(TENANT, INTEGRATION, "enroll-key-0001")
    record = await world.command(command_id)
    assert record.status is ProvisioningCommandStatus.ACCEPTED
    assert record.credential_id is not None
    stored = await world.provisioning.get_device_credential(INTEGRATION, record.credential_id)
    assert stored is not None and stored.status is CredentialStatus.REQUESTED
    assert world.publisher.bodies == []

    resumed = enroll(client, request_pem(0))

    assert resumed.status_code == 202
    assert resumed.json()["command_id"] == command_id
    assert resumed.json()["credential_id"] == record.credential_id
    assert world.publisher.bodies == [record.command_json]
    assert parse_provisioning_command(world.publisher.bodies[0]) == record.command()


def test_a_new_key_while_the_first_enrollment_is_in_flight_is_a_conflict() -> None:
    world = World()
    client = app_for(world)
    world.publisher.failures = 1
    assert enroll(client, request_pem(0)).status_code == 503

    response = enroll(client, request_pem(0), key="enroll-key-0002")

    assert response.status_code == 409
    assert response.json() == {"detail": "rotation_in_flight"}


@pytest.mark.asyncio
async def test_a_failed_credential_burns_its_public_key() -> None:
    world = World()
    client = app_for(world)
    first = enroll(client, request_pem(0))
    await world.worker.fail_credential(INTEGRATION, first.json()["credential_id"], actor=WORKER)

    reused = enroll(client, request_pem(0), key="enroll-key-0002")
    fresh = enroll(client, request_pem(1), key="enroll-key-0003")

    assert reused.status_code == 409
    assert reused.json() == {"detail": "public_key_reused"}
    assert fresh.status_code == 202


def test_a_public_key_of_another_device_integration_is_a_conflict() -> None:
    world = World()
    client = app_for(world)
    assert enroll(client, request_pem(0)).status_code == 202

    response = enroll(client, request_pem(0), integration=SECOND_INTEGRATION)

    assert response.status_code == 409
    assert response.json() == {"detail": "public_key_reused"}
    assert len(world.publisher.bodies) == 1


def test_an_enrollment_over_the_live_credential_cap_is_a_conflict() -> None:
    world = World()
    world.put(
        {
            **world.provisioning.keys.provisioning_state(INTEGRATION),
            "entity_type": "provisioning_state",
            "tenant_id": TENANT,
            "device_integration_id": INTEGRATION,
            "live_credential_count": 1,
            "version": 1,
        }
    )
    client = app_for(world)

    response = enroll(client, request_pem(0))

    assert response.status_code == 409
    assert response.json() == {"detail": "live_credential_cap"}
    assert world.publisher.bodies == []


def test_a_device_integration_without_provisioning_refuses_credentials() -> None:
    world = World()
    client = app_for(world)

    response = enroll(client, request_pem(0), integration=HTTPS_INTEGRATION)

    assert response.status_code == 409
    assert response.json() == {"detail": "integration_provider"}
    assert world.writes() == []
    assert world.publisher.bodies == []


def test_without_a_provisioning_queue_nothing_is_recorded() -> None:
    world = World()
    client = app_for(world, published=False)

    responses = [
        enroll(client, request_pem(0)),
        rotate(client, "cred_" + "1" * 32, request_pem(1), key="rotate-key-0001"),
    ]

    assert [response.status_code for response in responses] == [503, 503]
    assert world.writes() == []


@pytest.mark.asyncio
async def test_a_writer_rotates_an_enabled_credential() -> None:
    world = World()
    client = app_for(world)
    enabled = await enabled_credential(world, client)

    response = rotate(client, enabled, request_pem(1), key="rotate-key-0001")

    assert response.status_code == 202
    body = response.json()
    assert body["kind"] == "rotate"
    assert body["replaces_credential_id"] == enabled
    assert body["credential_id"] != enabled
    record = await world.command(body["command_id"])
    sent = parse_provisioning_command(world.publisher.bodies[-1])
    assert isinstance(sent, RotateCommand)
    assert sent == record.command()
    assert sent.credential_id == body["credential_id"]


@pytest.mark.asyncio
async def test_a_second_rotation_while_one_is_in_flight_is_a_conflict() -> None:
    world = World()
    client = app_for(world)
    enabled = await enabled_credential(world, client)
    assert rotate(client, enabled, request_pem(1), key="rotate-key-0001").status_code == 202

    response = rotate(client, enabled, request_pem(2), key="rotate-key-0002")

    assert response.status_code == 409
    assert response.json() == {"detail": "rotation_in_flight"}


@pytest.mark.asyncio
async def test_a_rotation_needs_a_known_enabled_credential() -> None:
    world = World()
    client = app_for(world)
    await enabled_credential(world, client)

    unknown = rotate(client, "cred_" + "e" * 32, request_pem(1), key="rotate-key-0001")
    malformed = rotate(client, "not-a-credential", request_pem(1), key="rotate-key-0002")

    assert unknown.status_code == 404
    assert malformed.status_code == 422


def test_a_rotation_on_a_device_integration_that_is_not_active_is_a_conflict() -> None:
    world = World()
    client = app_for(world)
    requested = enroll(client, request_pem(0)).json()["credential_id"]

    response = rotate(client, requested, request_pem(1), key="rotate-key-0001")

    assert response.status_code == 409
    assert response.json() == {"detail": "integration_status"}


@pytest.mark.asyncio
async def test_listing_credentials_returns_status_fingerprint_and_public_certificate() -> None:
    world = World()
    client = app_for(world, "viewer")
    writer = app_for(world)
    credential_id = enroll(writer, request_pem(0)).json()["credential_id"]
    issued_fingerprint = await world.issue(credential_id, 0)

    response = client.get(credentials_path())

    assert response.status_code == 200
    (item,) = response.json()["items"]
    assert item["credential_id"] == credential_id
    assert item["status"] == "issued"
    assert item["certificate_fingerprint"] == issued_fingerprint
    assert item["certificate_pem"] == certificate(0)
    assert item["public_key_sha256"] == public_key(0)
    assert "provider_details" not in item
    assert "csr_pem" not in item


@pytest.mark.asyncio
async def test_reading_a_command_returns_its_status() -> None:
    world = World()
    client = app_for(world)
    accepted = enroll(client, request_pem(0)).json()
    await world.worker.settle_command(
        INTEGRATION, accepted["command_id"], ProvisioningCommandStatus.SUCCEEDED
    )

    response = client.get(command_path(accepted["command_id"]))
    elsewhere = client.get(command_path(accepted["command_id"], integration=SECOND_INTEGRATION))

    assert response.status_code == 200
    assert response.json()["status"] == "succeeded"
    assert response.json()["credential_id"] == accepted["credential_id"]
    assert "csr_pem" not in response.text
    assert "request_sha256" not in response.json()
    assert elsewhere.status_code == 404


def test_a_malformed_command_id_is_rejected() -> None:
    world = World()
    client = app_for(world)

    assert client.get(command_path("COMMAND#x")).status_code == 422


@pytest.mark.asyncio
async def test_audit_events_page_by_the_audit_sort_key() -> None:
    world = World()
    client = app_for(world)
    await enabled_credential(world, client)

    first = client.get(audit_path(), params={"limit": 2})
    second = client.get(audit_path(), params={"limit": 2, "after": first.json()["next_after"]})

    assert first.status_code == second.status_code == 200
    items = first.json()["items"] + second.json()["items"]
    assert len(first.json()["items"]) == 2
    assert second.json()["next_after"] is None
    assert {item["action"] for item in items} == {
        "credential_linked",
        "credential_activated",
        "device_provisioned",
    }
    keys = [f"{item['occurred_at']}#{item['event_id']}" for item in items]
    assert keys == sorted(keys)
    assert first.json()["next_after"] == keys[1]
    assert all(item["actor"] == {"kind": "worker", "id": "provisioning-worker"} for item in items)
    assert all(item["device_integration_id"] == INTEGRATION for item in items)
    linked = next(item for item in items if item["action"] == "credential_linked")
    assert linked["evidence"]["certificate_fingerprint"] == fingerprint(0)


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 101},
        {"after": "2026-12-08T12:00:00.000000Z"},
        {"after": "AUDIT#DEVICE_INTEGRATION#x"},
        {"after": "2026-12-08T12:00:00.000000Z#audit_" + "g" * 32},
    ],
)
def test_a_malformed_audit_page_request_is_rejected(params: dict[str, object]) -> None:
    world = World()
    client = app_for(world)

    assert client.get(audit_path(), params=params).status_code == 422


@pytest.mark.asyncio
async def test_decommissioning_a_provisioned_integration_enqueues_a_decommission_command() -> None:
    world = World()
    client = app_for(world)
    assert enroll(client, request_pem(0)).status_code == 202

    response = client.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
    )

    assert response.status_code == 200
    assert response.json()["status"] == "decommissioned"
    assert response.json()["version"] == 2
    command_id = decommission_command_id(TENANT, INTEGRATION)
    record = await world.command(command_id)
    sent = parse_provisioning_command(world.publisher.bodies[-1])
    assert isinstance(sent, DecommissionCommand)
    assert sent == record.command()
    assert sent.requested_by.model_dump(mode="json") == USER
    state = await world.provisioning.get_provisioning_state(INTEGRATION)
    assert state is not None and state.fenced_at is not None
    audit = client.get(audit_path()).json()["items"]
    assert [item["action"] for item in audit] == ["device_decommissioned"]
    assert audit[0]["actor"] == USER
    assert audit[0]["evidence"] == {"command_id": command_id}


@pytest.mark.asyncio
async def test_a_failed_decommission_send_is_503_and_both_retries_resume() -> None:
    world = World()
    client = app_for(world)
    world.publisher.failures = 1

    failed = client.post(lifecycle_path(), json={"status": "decommissioned", "expected_version": 1})

    assert failed.status_code == 503
    assert (await world.integration()).status is DeviceIntegrationStatus.DECOMMISSIONED
    record = await world.command(decommission_command_id(TENANT, INTEGRATION))
    assert world.publisher.bodies == []

    same_version = client.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
    )
    current_version = client.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 2}
    )

    assert same_version.status_code == current_version.status_code == 200
    assert same_version.json() == current_version.json()
    assert world.publisher.bodies == [record.command_json, record.command_json]


@pytest.mark.asyncio
async def test_a_settled_decommission_is_not_republished() -> None:
    world = World()
    client = app_for(world)
    assert (
        client.post(
            lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
        ).status_code
        == 200
    )
    await world.worker.settle_command(
        INTEGRATION,
        decommission_command_id(TENANT, INTEGRATION),
        ProvisioningCommandStatus.SUCCEEDED,
    )

    replay = client.post(lifecycle_path(), json={"status": "decommissioned", "expected_version": 2})

    assert replay.status_code == 200
    assert len(world.publisher.bodies) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["active", "error", "provisioning"])
async def test_a_provisioned_integration_refuses_every_other_manual_status(target: str) -> None:
    world = World()
    client = app_for(world)

    response = client.post(lifecycle_path(), json={"status": target, "expected_version": 1})

    assert response.status_code == 409
    assert (await world.integration()).status is DeviceIntegrationStatus.PROVISIONING
    assert world.writes() == []
    assert world.publisher.bodies == []


@pytest.mark.asyncio
async def test_decommissioning_without_a_provisioning_queue_fences_and_stores_the_command() -> None:
    world = World()
    client = app_for(world, published=False)

    response = client.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
    )

    assert response.status_code == 200
    assert response.json()["status"] == "decommissioned"
    assert response.json()["version"] == 2
    assert (await world.integration()).status is DeviceIntegrationStatus.DECOMMISSIONED
    command_id = decommission_command_id(TENANT, INTEGRATION)
    record = await world.command(command_id)
    assert record.status is ProvisioningCommandStatus.ACCEPTED
    assert isinstance(record.command(), DecommissionCommand)
    assert record.command().requested_by.model_dump(mode="json") == USER
    state = await world.provisioning.get_provisioning_state(INTEGRATION)
    assert state is not None and state.fenced_at is not None
    audit = client.get(audit_path()).json()["items"]
    assert [item["action"] for item in audit] == ["device_decommissioned"]
    assert audit[0]["evidence"] == {"command_id": command_id}
    assert world.publisher.bodies == []


@pytest.mark.asyncio
async def test_a_decommission_replayed_without_a_queue_stays_stored_and_unpublished() -> None:
    world = World()
    client = app_for(world, published=False)
    first = client.post(lifecycle_path(), json={"status": "decommissioned", "expected_version": 1})
    record = await world.command(decommission_command_id(TENANT, INTEGRATION))

    replays = [
        client.post(lifecycle_path(), json={"status": "decommissioned", "expected_version": seen})
        for seen in (1, 2)
    ]

    assert [response.status_code for response in replays] == [200, 200]
    assert all(response.json() == first.json() for response in replays)
    assert await world.command(record.command_id) == record
    assert world.publisher.bodies == []


@pytest.mark.asyncio
async def test_a_stored_decommission_is_published_on_replay_once_a_queue_is_configured() -> None:
    world = World()
    unqueued = app_for(world, published=False)
    assert (
        unqueued.post(
            lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
        ).status_code
        == 200
    )
    record = await world.command(decommission_command_id(TENANT, INTEGRATION))
    queued = app_for(world)

    same_version = queued.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
    )
    current_version = queued.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 2}
    )

    assert same_version.status_code == current_version.status_code == 200
    assert world.publisher.bodies == [record.command_json, record.command_json]
    sent = parse_provisioning_command(world.publisher.bodies[-1])
    assert isinstance(sent, DecommissionCommand)
    assert sent == record.command()


def test_enrolling_or_rotating_after_a_queueless_decommission_is_still_refused() -> None:
    world = World()
    client = app_for(world, published=False)
    assert (
        client.post(
            lifecycle_path(), json={"status": "decommissioned", "expected_version": 1}
        ).status_code
        == 200
    )
    before = world.writes()

    responses = [
        enroll(client, request_pem(0)),
        rotate(client, "cred_" + "1" * 32, request_pem(1), key="rotate-key-0001"),
    ]

    assert [response.status_code for response in responses] == [503, 503]
    assert world.writes() == before


def test_a_provisioned_integration_of_another_device_is_not_found() -> None:
    world = World()
    client = app_for(world)

    response = client.post(
        lifecycle_path(device=OTHER_DEVICE),
        json={"status": "decommissioned", "expected_version": 1},
    )

    assert response.status_code == 404
    assert world.writes() == []


@pytest.mark.asyncio
async def test_a_stale_decommission_is_a_conflict() -> None:
    world = World()
    client = app_for(world)

    response = client.post(
        lifecycle_path(), json={"status": "decommissioned", "expected_version": 7}
    )

    assert response.status_code == 409
    assert (await world.integration()).status is DeviceIntegrationStatus.PROVISIONING
    assert world.publisher.bodies == []


@pytest.mark.asyncio
async def test_a_direct_integration_keeps_the_plain_lifecycle() -> None:
    world = World()
    client = app_for(world, published=False)
    path = lifecycle_path(integration=HTTPS_INTEGRATION)

    response = client.post(path, json={"status": "decommissioned", "expected_version": 1})

    assert response.status_code == 200
    assert response.json()["status"] == "decommissioned"
    assert (
        await world.provisioning.get_provisioning_command(
            HTTPS_INTEGRATION, decommission_command_id(TENANT, HTTPS_INTEGRATION)
        )
        is None
    )


def _create_integration(client: TestClient, body: dict[str, str], key: str) -> Any:
    return client.post(
        f"/v2/tenants/{TENANT}/devices/{DEVICE}/integrations",
        json=body,
        headers={"Idempotency-Key": key},
    )


@pytest.mark.asyncio
async def test_a_provisioned_integration_derives_its_identity_from_the_generated_id() -> None:
    world = World()
    client = app_for(world)

    response = _create_integration(client, {"integration_account_id": ACCOUNT}, "create-0001")

    assert response.status_code == 201
    body = response.json()
    assert re.fullmatch(r"di_[0-9a-f]{32}", body["device_integration_id"])
    expected = provider_identity_hash(NAMING, body["device_integration_id"])
    assert body["external_identity_hash"] == expected
    resolved = await world.integrations.resolve_external_identity("mqtt_direct", expected)
    assert resolved is not None
    assert resolved.device_integration_id == body["device_integration_id"]


def test_a_provisioned_integration_refuses_a_client_identity() -> None:
    world = World()
    client = app_for(world)

    response = _create_integration(
        client,
        {"integration_account_id": ACCOUNT, "external_identity": "lp-cloud-chosen"},
        "create-0002",
    )

    assert response.status_code == 422
    assert "lp-cloud-chosen" not in response.text
    assert world.writes() == []


def test_a_direct_integration_still_needs_its_identity() -> None:
    world = World()
    client = app_for(world)

    response = _create_integration(client, {"integration_account_id": HTTPS_ACCOUNT}, "create-0003")

    assert response.status_code == 422
    assert world.writes() == []


def test_a_provisioned_integration_needs_the_identity_naming() -> None:
    world = World()
    client = app_for(world, naming=None)

    response = _create_integration(client, {"integration_account_id": ACCOUNT}, "create-0004")

    assert response.status_code == 503
    assert world.writes() == []


def _stubbed_publisher() -> tuple[SqsProvisioningCommandPublisher, Stubber]:
    sqs = boto3.client(
        "sqs",
        region_name="us-east-2",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    return SqsProvisioningCommandPublisher(client=sqs, queue_url=QUEUE_URL), Stubber(sqs)


def _schema_attribute() -> dict[str, dict[str, str]]:
    return {"schema": {"DataType": "String", "StringValue": PROVISIONING_COMMAND_SCHEMA}}


@pytest.mark.asyncio
async def test_the_sqs_publisher_sends_the_stored_command_unchanged() -> None:
    world = World()
    client = app_for(world)
    record = await world.command(enroll(client, request_pem(0)).json()["command_id"])
    publisher, stubber = _stubbed_publisher()
    stubber.add_response(
        "send_message",
        {"MessageId": "message-1"},
        {
            "QueueUrl": QUEUE_URL,
            "MessageBody": record.command_json,
            "MessageAttributes": _schema_attribute(),
        },
    )

    with stubber:
        await publisher.publish(record)

    stubber.assert_no_pending_responses()


@pytest.mark.asyncio
async def test_the_sqs_publisher_reports_an_unavailable_queue_without_the_body() -> None:
    world = World()
    client = app_for(world)
    record = await world.command(enroll(client, request_pem(0)).json()["command_id"])
    publisher, stubber = _stubbed_publisher()
    stubber.add_client_error(
        "send_message", service_error_code="AccessDenied", http_status_code=403
    )

    with stubber, pytest.raises(ProvisioningQueueUnavailable) as raised:
        await publisher.publish(record)

    assert "BEGIN" not in str(raised.value)
    assert "AccessDenied" in str(raised.value)


def test_a_route_over_the_sqs_publisher_returns_503_then_resumes() -> None:
    world = World()
    publisher, stubber = _stubbed_publisher()
    client = app_for(world, publisher=publisher)
    stubber.add_client_error(
        "send_message", service_error_code="InternalError", http_status_code=500
    )
    stubber.add_response(
        "send_message",
        {"MessageId": "message-1"},
        {"QueueUrl": QUEUE_URL, "MessageBody": ANY, "MessageAttributes": _schema_attribute()},
    )

    with stubber:
        failed = enroll(client, request_pem(0))
        resumed = enroll(client, request_pem(0))

    assert failed.status_code == 503
    assert resumed.status_code == 202
    stubber.assert_no_pending_responses()


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {"_env_file": None, "app_env": "test", "auth_mode": "dev"}
    values.update(overrides)
    return Settings(**values)


def test_the_api_settings_name_the_environment_and_the_provisioning_queue() -> None:
    settings = _settings()

    assert settings.environment_name == "local"
    assert settings.provisioning_commands_queue_url == ""
    assert settings.sqs_endpoint_url is None


@pytest.mark.parametrize("name", ["cloud-eu", "Cloud", "", "a" * 17, "1cloud"])
def test_the_api_settings_refuse_a_malformed_environment_name(name: str) -> None:
    with pytest.raises(ValidationError):
        _settings(environment_name=name)


def test_the_api_settings_require_an_environment_name_in_prod() -> None:
    prod: dict[str, Any] = {
        "app_env": "prod",
        "auth_mode": "cognito",
        "telegram_webhook_enabled": False,
    }

    with pytest.raises(ValidationError) as raised:
        _settings(**prod)

    assert "ENVIRONMENT_NAME" in str(raised.value)
    assert _settings(**prod, environment_name="cloud").environment_name == "cloud"


class _FakeRedis:
    async def aclose(self) -> None:
        return None


class _FakeInflux:
    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs

    def query_api(self) -> object:
        return object()

    def write_api(self, **kwargs: object) -> object:
        return object()

    def close(self) -> None:
        return None


def _lifespan_app(monkeypatch: pytest.MonkeyPatch, **overrides: Any) -> tuple[FastAPI, list[Any]]:
    created: list[Any] = []

    def fake_client(service_name: str, **kwargs: object) -> object:
        created.append((service_name, kwargs))
        return object()

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fake_client)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: _FakeRedis())
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", _FakeInflux)
    return create_app(_settings(**overrides)), created


def test_the_lifespan_wires_the_provisioning_queue_producer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, created = _lifespan_app(
        monkeypatch,
        environment_name="cloud",
        provisioning_commands_queue_url=QUEUE_URL,
        sqs_endpoint_url="http://localhost:9324",
    )

    with TestClient(app):
        publisher = app.state.provisioning_command_publisher
        assert isinstance(publisher, SqsProvisioningCommandPublisher)
        assert publisher.queue_url == QUEUE_URL
        assert isinstance(
            app.state.device_provisioning_repository, DynamoDeviceProvisioningRepository
        )
        assert app.state.provider_identity_naming.identity_name(INTEGRATION) == (
            f"lp-cloud-{INTEGRATION}"
        )
        services = [service for service, _ in created]
        assert services == ["dynamodb", "sqs"]
        sqs_kwargs = created[1][1]
        assert sqs_kwargs["endpoint_url"] == "http://localhost:9324"
        assert sqs_kwargs["region_name"] == "us-east-1"


def test_the_lifespan_leaves_the_producer_unwired_without_a_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, created = _lifespan_app(monkeypatch)

    with TestClient(app):
        assert not hasattr(app.state, "provisioning_command_publisher")
        assert [service for service, _ in created] == ["dynamodb"]
        assert app.state.provider_identity_naming.identity_name(INTEGRATION) == (
            f"lp-local-{INTEGRATION}"
        )


def test_production_compose_requires_the_environment_name_for_the_api() -> None:
    compose = yaml.safe_load((ROOT / "compose.production.yaml").read_text(encoding="utf-8"))

    environment = compose["services"]["api"]["environment"]

    assert re.fullmatch(r"\$\{ENVIRONMENT_NAME:\?[^}]*\}", environment["ENVIRONMENT_NAME"])


def test_the_env_examples_name_the_provisioning_queue_for_the_api() -> None:
    local = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    production = (ROOT / ".env.production.example").read_text(encoding="utf-8").splitlines()

    assert "PROVISIONING_COMMANDS_QUEUE_URL=" in local
    assert "ENVIRONMENT_NAME=local" in local
    assert "PROVISIONING_COMMANDS_QUEUE_URL=" in production
    assert "ENVIRONMENT_NAME=cloud" in production
