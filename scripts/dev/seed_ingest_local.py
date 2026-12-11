import asyncio
import hashlib
import json
import sys

import boto3

from limnopulse_api.api.v2.schemas.integrations import (
    DeviceIntegrationCreate,
    IntegrationAccountCreate,
)
from limnopulse_api.core.config import Settings, dynamodb_client_kwargs
from limnopulse_api.services.integrations import IntegrationService
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_device_provisioning import certificate_binding_to_item
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.devices_v2 import DeviceStatus
from limnopulse_core.domain.ingestion import MQTT_DIRECT_PROVIDER_KEY
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccount,
    IntegrationAccountStatus,
)
from limnopulse_core.repositories.device_credentials import CertificateBinding

TENANT_ID = "tnt_local_001"
DEVICE_ID = "local-device-001"
ACCOUNT_NAME = "Local AWS IoT device"
ACCOUNT_KEY = "seed-ingest-local-iot-account-001"
INTEGRATION_KEY = "seed-ingest-local-iot-integration-001"
SIMULATOR_PRINCIPAL_PREFIX = "limnopulse-sensor-sim:"
AUDIT = AuditContext(actor_id="seed_ingest_local")
_REUSABLE_ACCOUNT_STATUSES = {IntegrationAccountStatus.PENDING, IntegrationAccountStatus.ACTIVE}


def _status(message: str) -> None:
    print(message, file=sys.stderr)


def simulator_fingerprint(device_integration_id: str) -> str:
    seed = f"{SIMULATOR_PRINCIPAL_PREFIX}{device_integration_id}".encode()
    return hashlib.sha256(seed).hexdigest()


def simulator_credential_id(device_integration_id: str) -> str:
    return "cred_" + simulator_fingerprint(device_integration_id)[:32]


async def _account(
    integrations: DynamoIntegrationRepository, service: IntegrationService
) -> IntegrationAccount:
    accounts = [
        account
        for account in await integrations.list_integration_accounts(TENANT_ID)
        if account.provider_key == MQTT_DIRECT_PROVIDER_KEY
        and account.display_name == ACCOUNT_NAME
        and account.status in _REUSABLE_ACCOUNT_STATUSES
    ]
    if accounts:
        account = accounts[0]
    else:
        created = await service.create_integration_account(
            TENANT_ID,
            IntegrationAccountCreate(
                provider_key=MQTT_DIRECT_PROVIDER_KEY, display_name=ACCOUNT_NAME
            ),
            ACCOUNT_KEY,
        )
        found = await integrations.get_integration_account(
            TENANT_ID, json.loads(created.snapshot_json)["integration_account_id"]
        )
        if found is None:
            raise SystemExit("the created integration account could not be read back")
        account = found
    if account.status is not IntegrationAccountStatus.ACTIVE:
        account = await integrations.transition_integration_account(
            TENANT_ID,
            account.integration_account_id,
            IntegrationAccountStatus.ACTIVE,
            expected_version=account.version,
            updated_at=utc_now(),
            audit=AUDIT,
        )
    return account


async def _integration(
    integrations: DynamoIntegrationRepository,
    service: IntegrationService,
    account: IntegrationAccount,
) -> DeviceIntegration:
    def owned(items: list[DeviceIntegration]) -> DeviceIntegration | None:
        return next(
            (
                item
                for item in items
                if item.integration_account_id == account.integration_account_id
                and item.status is not DeviceIntegrationStatus.DECOMMISSIONED
            ),
            None,
        )

    integration = owned(await integrations.list_device_integrations(TENANT_ID, DEVICE_ID))
    if integration is None:
        await service.create_device_integration(
            TENANT_ID,
            DEVICE_ID,
            DeviceIntegrationCreate(integration_account_id=account.integration_account_id),
            f"{INTEGRATION_KEY}-{account.integration_account_id}",
        )
        integration = owned(await integrations.list_device_integrations(TENANT_ID, DEVICE_ID))
        if integration is None:
            raise SystemExit("the created device integration could not be read back")
    if integration.status is not DeviceIntegrationStatus.ACTIVE:
        integration = await integrations.transition_device_integration(
            TENANT_ID,
            integration.device_integration_id,
            DeviceIntegrationStatus.ACTIVE,
            expected_version=integration.version,
            updated_at=utc_now(),
            audit=AUDIT,
        )
    return integration


async def seed(settings: Settings) -> str:
    client = boto3.client("dynamodb", **dynamodb_client_kwargs(settings))
    table = settings.dynamodb_domain_table
    integrations = DynamoIntegrationRepository(
        table, client, audit_table_name=settings.dynamodb_audit_table
    )
    devices = DynamoDeviceComponentRepository(table, client)
    service = IntegrationService(
        integrations, devices, identity_naming=AwsIotThingNaming(settings.environment_name)
    )
    device = await devices.get_device(TENANT_ID, DEVICE_ID, consistent=True)
    if device is None or device.status is not DeviceStatus.ACTIVE:
        raise SystemExit(
            "the local device has no active v2 Device; run seed_local.py and the M1 backfill first"
        )
    account = await _account(integrations, service)
    _status(f"integration account {account.integration_account_id} is active")
    integration = await _integration(integrations, service, account)
    device_integration_id = integration.device_integration_id
    binding = CertificateBinding(
        provider_key=MQTT_DIRECT_PROVIDER_KEY,
        certificate_fingerprint=simulator_fingerprint(device_integration_id),
        tenant_id=TENANT_ID,
        device_integration_id=device_integration_id,
        credential_id=simulator_credential_id(device_integration_id),
        status=CredentialStatus.ENABLED,
    )
    await integrations.put_item(
        integrations.put_request(certificate_binding_to_item(binding, integrations.keys))
    )
    _status(
        f"device integration {device_integration_id} is active and bound to the simulator's "
        "certificate fingerprint"
    )
    return device_integration_id


def main() -> int:
    settings = Settings()
    if settings.app_env not in {"local", "test"} or not settings.dynamodb_endpoint_url:
        _status("seed_ingest_local.py runs only against DynamoDB Local (APP_ENV=local/test)")
        return 1
    print(asyncio.run(seed(settings)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
