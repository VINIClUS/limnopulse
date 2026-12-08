from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Protocol, runtime_checkable
from uuid import NAMESPACE_URL, uuid5

from pydantic import ValidationError

from limnopulse_core.adapters.dynamodb_v2 import idempotency_key_hash, utc_now
from limnopulse_core.core.errors import ConflictError, LimnopulseError, NotFoundError
from limnopulse_core.domain.device_credentials import DeviceCredential, new_credential_id
from limnopulse_core.domain.ingestion import provider_keys_for
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditActor, ProviderAuditActorKind
from limnopulse_core.domain.provisioning import (
    COMMAND_ID_PREFIX,
    DecommissionCommand,
    EnrollCommand,
    ProvisioningCommandBase,
    RotateCommand,
)
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.repositories.provider_audit import ProviderAuditPage
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from limnopulse_core.services.device_provisioning import DeviceProvisioningService

PROVISIONING_COMMAND_NAMESPACE = uuid5(NAMESPACE_URL, "limnopulse:provisioning-command@1")
COMMAND_PROVISIONED_PROVIDER_KEYS = provider_keys_for(SourceType.MQTT)


@runtime_checkable
class ProvisioningCommandPublisher(Protocol):
    async def publish(self, record: ProvisioningCommandRecord) -> None: ...


class ProvisioningQueueUnavailable(LimnopulseError):
    pass


class CredentialRequestRejected(LimnopulseError):
    pass


class ProviderNotProvisionedByCommand(ConflictError):
    pass


def provisioned_by_command(integration: DeviceIntegration) -> bool:
    return integration.provider_key in COMMAND_PROVISIONED_PROVIDER_KEYS


def _command_id(name: str) -> str:
    return f"{COMMAND_ID_PREFIX}_{uuid5(PROVISIONING_COMMAND_NAMESPACE, name).hex}"


def idempotent_command_id(tenant_id: str, device_integration_id: str, idempotency_key: str) -> str:
    try:
        key_hash = idempotency_key_hash(idempotency_key)
    except ValueError as exc:
        raise CredentialRequestRejected("invalid Idempotency-Key") from exc
    return _command_id(f"{tenant_id}:{device_integration_id}:{key_hash}")


def decommission_command_id(tenant_id: str, device_integration_id: str) -> str:
    return _command_id(f"{tenant_id}:{device_integration_id}:decommission")


def user_actor(subject: str) -> ProviderAuditActor:
    return ProviderAuditActor(kind=ProviderAuditActorKind.USER, id=subject)


def _validated[CommandT: ProvisioningCommandBase](
    model: type[CommandT], payload: Mapping[str, object]
) -> CommandT:
    try:
        return model.model_validate(payload)
    except ValidationError as exc:
        raise CredentialRequestRejected("invalid provisioning request") from exc


class DeviceCredentialService:
    def __init__(
        self,
        provisioning: DeviceProvisioningService,
        publisher: ProvisioningCommandPublisher | None,
        *,
        clock: Callable[[], datetime] = utc_now,
        credential_id_factory: Callable[[], str] = new_credential_id,
    ) -> None:
        self.provisioning = provisioning
        self.publisher = publisher
        self.clock = clock
        self.credential_id_factory = credential_id_factory

    async def device_integration(
        self, tenant_id: str, device_integration_id: str
    ) -> DeviceIntegration:
        integration = await self.provisioning.store.get_device_integration(
            tenant_id, device_integration_id
        )
        if integration is None:
            raise NotFoundError("device integration not found")
        return integration

    async def enroll(
        self,
        tenant_id: str,
        device_integration_id: str,
        csr_pem: str,
        *,
        idempotency_key: str,
        actor: ProviderAuditActor,
    ) -> ProvisioningCommandRecord:
        publisher = self._publisher()
        command_id = idempotent_command_id(tenant_id, device_integration_id, idempotency_key)
        await self._provisioned(tenant_id, device_integration_id)
        command = _validated(
            EnrollCommand,
            {
                **self._envelope(command_id, tenant_id, device_integration_id, actor),
                "credential_id": self.credential_id_factory(),
                "csr_pem": csr_pem,
            },
        )
        record = await self.provisioning.record_enrollment(command)
        return await _dispatch(publisher, record)

    async def rotate(
        self,
        tenant_id: str,
        device_integration_id: str,
        replaces_credential_id: str,
        csr_pem: str,
        *,
        idempotency_key: str,
        actor: ProviderAuditActor,
    ) -> ProvisioningCommandRecord:
        publisher = self._publisher()
        command_id = idempotent_command_id(tenant_id, device_integration_id, idempotency_key)
        await self._provisioned(tenant_id, device_integration_id)
        command = _validated(
            RotateCommand,
            {
                **self._envelope(command_id, tenant_id, device_integration_id, actor),
                "credential_id": self.credential_id_factory(),
                "csr_pem": csr_pem,
            },
        )
        record = await self.provisioning.record_rotation(
            command, replaces_credential_id=replaces_credential_id
        )
        return await _dispatch(publisher, record)

    async def decommission(
        self,
        integration: DeviceIntegration,
        *,
        expected_version: int,
        actor: ProviderAuditActor,
    ) -> None:
        tenant_id = integration.tenant_id
        device_integration_id = integration.device_integration_id
        command_id = decommission_command_id(tenant_id, device_integration_id)
        if (
            integration.status is DeviceIntegrationStatus.DECOMMISSIONED
            and integration.version == expected_version
        ):
            stored = await self.provisioning.store.get_provisioning_command(
                device_integration_id, command_id
            )
            if stored is not None and stored.tenant_id == tenant_id:
                await self._dispatch_when_configured(stored)
            return
        command = _validated(
            DecommissionCommand,
            self._envelope(command_id, tenant_id, device_integration_id, actor),
        )
        record = await self.provisioning.commit_decommission(
            command, expected_version=expected_version
        )
        await self._dispatch_when_configured(record)

    async def list_credentials(
        self, tenant_id: str, device_integration_id: str
    ) -> list[DeviceCredential]:
        return await self.provisioning.list_credentials(tenant_id, device_integration_id)

    async def get_command(
        self, tenant_id: str, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord:
        return await self.provisioning.get_command(tenant_id, device_integration_id, command_id)

    async def list_audit_events(
        self,
        tenant_id: str,
        device_integration_id: str,
        *,
        after: str | None,
        limit: int,
    ) -> ProviderAuditPage:
        return await self.provisioning.list_audit_events(
            tenant_id, device_integration_id, after_sk=after, limit=limit
        )

    async def _dispatch_when_configured(self, record: ProvisioningCommandRecord) -> None:
        if self.publisher is not None:
            await _dispatch(self.publisher, record)

    def _publisher(self) -> ProvisioningCommandPublisher:
        if self.publisher is None:
            raise ProvisioningQueueUnavailable("the provisioning queue is not configured")
        return self.publisher

    async def _provisioned(self, tenant_id: str, device_integration_id: str) -> None:
        integration = await self.device_integration(tenant_id, device_integration_id)
        if not provisioned_by_command(integration):
            raise ProviderNotProvisionedByCommand("device integration is not provisioned")

    def _envelope(
        self,
        command_id: str,
        tenant_id: str,
        device_integration_id: str,
        actor: ProviderAuditActor,
    ) -> dict[str, object]:
        return {
            "command_id": command_id,
            "tenant_id": tenant_id,
            "device_integration_id": device_integration_id,
            "requested_by": actor,
            "requested_at": self.clock(),
        }


async def _dispatch(
    publisher: ProvisioningCommandPublisher, record: ProvisioningCommandRecord
) -> ProvisioningCommandRecord:
    if record.status is ProvisioningCommandStatus.ACCEPTED:
        await publisher.publish(record)
    return record
