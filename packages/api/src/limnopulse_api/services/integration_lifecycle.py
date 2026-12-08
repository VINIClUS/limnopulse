from collections.abc import Callable
from datetime import datetime

from limnopulse_api.services.device_credentials import (
    DeviceCredentialService,
    provisioned_by_command,
    user_actor,
)
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccount,
    IntegrationAccountStatus,
)
from limnopulse_core.repositories.ingestion import IntegrationLifecycleRepository


class ProviderManagedStatus(ConflictError):
    pass


class IntegrationLifecycleService:
    def __init__(
        self,
        repository: IntegrationLifecycleRepository,
        *,
        credentials: DeviceCredentialService | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.repository = repository
        self.credentials = credentials
        self.clock = clock

    async def transition_integration_account(
        self,
        tenant_id: str,
        integration_account_id: str,
        target: IntegrationAccountStatus,
        *,
        expected_version: int,
        audit: AuditContext,
    ) -> IntegrationAccount:
        return await self.repository.transition_integration_account(
            tenant_id,
            integration_account_id,
            target,
            expected_version=expected_version,
            updated_at=self.clock(),
            audit=audit,
        )

    async def transition_device_integration(
        self,
        tenant_id: str,
        device_id: str,
        device_integration_id: str,
        target: DeviceIntegrationStatus,
        *,
        expected_version: int,
        audit: AuditContext,
    ) -> DeviceIntegration:
        credentials = self._credentials()
        integration = await credentials.device_integration(tenant_id, device_integration_id)
        if integration.device_id != device_id:
            raise NotFoundError("device integration not found")
        if not provisioned_by_command(integration):
            return await self.repository.transition_device_integration(
                tenant_id,
                device_integration_id,
                target,
                expected_version=expected_version,
                updated_at=self.clock(),
                audit=audit,
                device_id=device_id,
            )
        if target is not DeviceIntegrationStatus.DECOMMISSIONED:
            raise ProviderManagedStatus("device integration status is managed by its provider")
        await credentials.decommission(
            integration, expected_version=expected_version, actor=user_actor(audit.actor_id)
        )
        return await credentials.device_integration(tenant_id, device_integration_id)

    def _credentials(self) -> DeviceCredentialService:
        if self.credentials is None:
            raise RuntimeError("device credentials are required for device integrations")
        return self.credentials
