from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from limnopulse_api.api.v2.schemas.integrations import (
    DeviceIntegrationCreate,
    DeviceIntegrationResponse,
    IntegrationAccountCreate,
    IntegrationAccountResponse,
)
from limnopulse_core.adapters.dynamodb_v2 import (
    account_scoped_identity_hash,
    canonical_request_hash,
    external_identity_hash,
    idempotency_key_hash,
    utc_now,
)
from limnopulse_core.core.errors import ConflictError, LimnopulseError, NotFoundError
from limnopulse_core.domain.devices_v2 import DeviceStatus, DeviceV2
from limnopulse_core.domain.ids import new_device_integration_id, new_integration_account_id
from limnopulse_core.domain.ingestion import TRANSPORT_PROVIDER_KEYS
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccount,
    IntegrationAccountStatus,
)
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.domain.v2_common import new_idempotency_receipt
from limnopulse_core.repositories.v2_contracts import DeviceReader, IntegrationRepository
from limnopulse_core.services.provider_identity_naming import ProviderIdentityNaming
from limnopulse_core.services.trusted_mapping import provider_identity_hash

INTEGRATION_ACCOUNT_CREATE_SCOPE = "integration-account-create"
DEVICE_INTEGRATION_CREATE_SCOPE = "device-integration-create"

PROVISIONABLE_ACCOUNT_STATUSES = frozenset(
    {IntegrationAccountStatus.PENDING, IntegrationAccountStatus.ACTIVE}
)


class IntegrationInputError(LimnopulseError):
    pass


class ProviderIdentityNamingUnavailable(LimnopulseError):
    pass


def _key_hash(idempotency_key: str) -> str:
    try:
        return idempotency_key_hash(idempotency_key)
    except ValueError as exc:
        raise IntegrationInputError("invalid Idempotency-Key") from exc


def _identity_hash(
    account: IntegrationAccount,
    external_identity: str | None,
    device_integration_id: str,
    naming: ProviderIdentityNaming | None,
) -> str:
    if account.provider_key in TRANSPORT_PROVIDER_KEYS[SourceType.MQTT]:
        if external_identity is not None:
            raise IntegrationInputError("external identity is derived for this provider")
        if naming is None or naming.provider_key != account.provider_key:
            raise ProviderIdentityNamingUnavailable("provider identity naming is not configured")
        return provider_identity_hash(naming, device_integration_id)
    if external_identity is None:
        raise IntegrationInputError("external identity is required")
    try:
        if account.provider_key in TRANSPORT_PROVIDER_KEYS[SourceType.HTTPS]:
            return account_scoped_identity_hash(
                account.provider_key, account.integration_account_id, external_identity
            )
        return external_identity_hash(account.provider_key, external_identity)
    except ValueError as exc:
        raise IntegrationInputError("invalid external identity") from exc


@dataclass(frozen=True)
class IdempotentCreateResult:
    snapshot_json: str
    replayed: bool


class IntegrationService:
    def __init__(
        self,
        repository: IntegrationRepository,
        device_reader: DeviceReader | None = None,
        *,
        clock: Callable[[], datetime] = utc_now,
        integration_account_id_factory: Callable[[], str] = new_integration_account_id,
        device_integration_id_factory: Callable[[], str] = new_device_integration_id,
        identity_naming: ProviderIdentityNaming | None = None,
    ) -> None:
        self.repository = repository
        self.device_reader = device_reader
        self.identity_naming = identity_naming
        self.clock = clock
        self.integration_account_id_factory = integration_account_id_factory
        self.device_integration_id_factory = device_integration_id_factory

    async def list_integration_accounts(self, tenant_id: str) -> list[IntegrationAccount]:
        return await self.repository.list_integration_accounts(tenant_id)

    async def create_integration_account(
        self, tenant_id: str, payload: IntegrationAccountCreate, idempotency_key: str
    ) -> IdempotentCreateResult:
        scope = INTEGRATION_ACCOUNT_CREATE_SCOPE
        key_hash = _key_hash(idempotency_key)
        request_hash = canonical_request_hash(
            {
                "scope": scope,
                "path": {"tenant_id": tenant_id},
                "body": payload.model_dump(mode="json"),
            }
        )
        replay = await self.repository.get_idempotency_replay(
            tenant_id, scope, key_hash, request_hash
        )
        if replay is not None:
            return IdempotentCreateResult(replay, replayed=True)

        now = self.clock()
        account = IntegrationAccount(
            tenant_id=tenant_id,
            integration_account_id=self.integration_account_id_factory(),
            provider_key=payload.provider_key,
            display_name=payload.display_name,
            credential_reference=payload.credential_reference,
            public_identifier=payload.public_identifier,
            status=IntegrationAccountStatus.PENDING,
            created_at=now,
            updated_at=now,
            version=1,
        )
        snapshot = IntegrationAccountResponse.from_domain(account).model_dump_json()
        receipt = new_idempotency_receipt(
            tenant_id=tenant_id,
            scope=scope,
            key_hash=key_hash,
            request_hash=request_hash,
            response_snapshot_json=snapshot,
            created_at=now,
        )
        return await self._create_once(
            lambda: self.repository.create_integration_account(account, receipt),
            tenant_id,
            scope,
            key_hash,
            request_hash,
            snapshot,
        )

    async def list_device_integrations(
        self, tenant_id: str, device_id: str
    ) -> list[DeviceIntegration]:
        await self._require_tenant_device(tenant_id, device_id)
        return await self.repository.list_device_integrations(tenant_id, device_id)

    async def create_device_integration(
        self,
        tenant_id: str,
        device_id: str,
        payload: DeviceIntegrationCreate,
        idempotency_key: str,
    ) -> IdempotentCreateResult:
        scope = DEVICE_INTEGRATION_CREATE_SCOPE
        key_hash = _key_hash(idempotency_key)
        request_hash = canonical_request_hash(
            {
                "scope": scope,
                "path": {"tenant_id": tenant_id, "device_id": device_id},
                "body": payload.model_dump(mode="json"),
            }
        )
        replay = await self.repository.get_idempotency_replay(
            tenant_id, scope, key_hash, request_hash
        )
        if replay is not None:
            return IdempotentCreateResult(replay, replayed=True)

        device = await self._require_tenant_device(tenant_id, device_id)
        if device.status is DeviceStatus.DECOMMISSIONED:
            raise ConflictError("device is decommissioned")
        account = await self.repository.get_integration_account(
            tenant_id, payload.integration_account_id
        )
        if account is None or account.tenant_id != tenant_id:
            raise NotFoundError("integration account not found")
        if account.status not in PROVISIONABLE_ACCOUNT_STATUSES:
            raise ConflictError(f"integration account is {account.status.value}")

        device_integration_id = self.device_integration_id_factory()
        identity_hash = _identity_hash(
            account, payload.external_identity, device_integration_id, self.identity_naming
        )
        now = self.clock()
        integration = DeviceIntegration(
            tenant_id=tenant_id,
            device_integration_id=device_integration_id,
            device_id=device_id,
            integration_account_id=account.integration_account_id,
            provider_key=account.provider_key,
            external_identity_hash=identity_hash,
            status=DeviceIntegrationStatus.PROVISIONING,
            created_at=now,
            updated_at=now,
            version=1,
        )
        snapshot = DeviceIntegrationResponse.from_domain(integration).model_dump_json()
        receipt = new_idempotency_receipt(
            tenant_id=tenant_id,
            scope=scope,
            key_hash=key_hash,
            request_hash=request_hash,
            response_snapshot_json=snapshot,
            created_at=now,
        )
        return await self._create_once(
            lambda: self.repository.create_device_integration(integration, receipt),
            tenant_id,
            scope,
            key_hash,
            request_hash,
            snapshot,
        )

    async def _require_tenant_device(self, tenant_id: str, device_id: str) -> DeviceV2:
        if self.device_reader is None:
            raise RuntimeError("device reader is required for device integrations")
        device = await self.device_reader.get_device(tenant_id, device_id)
        if device is None or device.tenant_id != tenant_id:
            raise NotFoundError("device not found")
        return device

    async def _create_once(
        self,
        create: Callable[[], Any],
        tenant_id: str,
        scope: str,
        key_hash: str,
        request_hash: str,
        snapshot: str,
    ) -> IdempotentCreateResult:
        try:
            await create()
        except ConflictError:
            replay = await self.repository.get_idempotency_replay(
                tenant_id, scope, key_hash, request_hash
            )
            if replay is None:
                raise
            return IdempotentCreateResult(replay, replayed=True)
        return IdempotentCreateResult(snapshot, replayed=False)
