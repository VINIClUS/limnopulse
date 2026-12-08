import logging
from bisect import bisect_right
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta

from botocore.exceptions import ClientError

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.device_credentials import (
    BACKING_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
    TERMINAL_CREDENTIAL_STATUSES,
    CredentialStatus,
    DeviceCredential,
)
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditActor, ProviderAuditActorKind
from limnopulse_core.domain.provisioning import (
    ConnectionEvent,
    DecommissionCommand,
    ProvisioningCommandKind,
)
from limnopulse_core.repositories.device_credentials import (
    IntegrationDetailsChange,
    ProvisioningConflict,
    ProvisioningConflictReason,
    ReconcileCursor,
    ReconcileCursorRepository,
)
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from limnopulse_core.services.device_identity import (
    DeviceIdentityDirectory,
    DeviceIdentityFailure,
)
from limnopulse_core.services.device_provisioning import (
    DeviceIdentityProvider,
    DeviceProvisioningService,
    IssuedCertificate,
    ProviderCertificateStatus,
    TransitionOutcome,
)
from limnopulse_core.services.provider_identity_naming import ProviderIdentityNaming

logger = logging.getLogger("limnopulse.provisioning")

PROVISIONING_WORKER_ACTOR = ProviderAuditActor(
    kind=ProviderAuditActorKind.WORKER, id="provisioning-worker"
)

Command = ProvisioningCommandStatus
Certificate = ProviderCertificateStatus
Credential = CredentialStatus
Step = Callable[[str, str], Awaitable[None]]

RETIRED_CERTIFICATE_STATUS = {
    Credential.DISABLED: Certificate.INACTIVE,
    Credential.REVOKED: Certificate.REVOKED,
    Credential.FAILED: Certificate.REVOKED,
}
UNWRITTEN_ERROR_CODES = frozenset({"TransactionCanceledException"})


def _definitely_unwritten(error: Exception) -> bool:
    if not isinstance(error, ClientError):
        return False
    return str(error.response.get("Error", {}).get("Code", "")) in UNWRITTEN_ERROR_CODES


@dataclass(frozen=True, slots=True)
class ReconcilePass:
    visited: int
    total: int
    failed: int


class ProvisioningFlows:
    def __init__(
        self,
        service: DeviceProvisioningService,
        provider: DeviceIdentityProvider,
        naming: ProviderIdentityNaming,
        *,
        cursors: ReconcileCursorRepository,
        in_flight_timeout: timedelta,
        actor: ProviderAuditActor = PROVISIONING_WORKER_ACTOR,
    ) -> None:
        self.service = service
        self.provider = provider
        self.naming = naming
        self.cursors = cursors
        self.in_flight_timeout = in_flight_timeout
        self.actor = actor

    async def run_command(self, record: ProvisioningCommandRecord) -> ProvisioningCommandStatus:
        current = await self.service.resolve_command(
            record.device_integration_id, record.command_id
        )
        if current.status is not Command.ACCEPTED:
            return current.status
        if current.kind is ProvisioningCommandKind.DECOMMISSION:
            return await self._decommission(current)
        return await self._issue(current)

    async def activate(self, event: ConnectionEvent, *, redelivered: bool) -> TransitionOutcome:
        result = await self.service.activate_on_connection(event, self.naming, actor=self.actor)
        converge = result.outcome is TransitionOutcome.APPLIED or (
            result.outcome is TransitionOutcome.UNCHANGED and redelivered
        )
        if converge and result.credential is not None:
            await self._retire_replaced(result.credential)
        return result.outcome

    async def reconcile(self, device_integration_id: str) -> None:
        store = self.service.store
        state = await store.get_provisioning_state(device_integration_id)
        if state is None:
            return
        integration = await store.get_device_integration(state.tenant_id, device_integration_id)
        if integration is None or integration.provider_key != self.provider.provider_key:
            return
        if integration.status is DeviceIntegrationStatus.DECOMMISSIONED:
            await self._sweep(integration)
            return
        if state.in_flight_credential_id is not None:
            await self._expire(device_integration_id, state.in_flight_credential_id)
        await self._converge(integration)

    async def reconcile_all(self, directory: DeviceIdentityDirectory) -> ReconcilePass:
        provider_key = self.provider.provider_key
        cursor = await self.cursors.get_reconcile_cursor(provider_key)
        identities = sorted(
            await directory.list_device_integration_ids() | await self._stranded(provider_key)
        )
        if cursor is not None:
            pivot = bisect_right(identities, cursor.device_integration_id)
            identities = identities[pivot:] + identities[:pivot]
        visited = failed = 0
        try:
            for device_integration_id in identities:
                try:
                    await self.reconcile(device_integration_id)
                except Exception as error:
                    failed += 1
                    logger.warning("provisioning reconcile failed (%s)", type(error).__name__)
                visited += 1
                cursor = await self._advance_cursor(provider_key, device_integration_id, cursor)
        finally:
            logger.info(
                "provisioning reconcile pass: visited=%d total=%d failed=%d",
                visited,
                len(identities),
                failed,
            )
        return ReconcilePass(visited=visited, total=len(identities), failed=failed)

    async def _stranded(self, provider_key: str) -> frozenset[str]:
        now = self.service.clock()
        return frozenset(
            pending.device_integration_id
            for pending in await self.cursors.list_pending_provisioning(provider_key)
            if now - pending.requested_at > self.in_flight_timeout
        )

    async def _advance_cursor(
        self, provider_key: str, device_integration_id: str, cursor: ReconcileCursor | None
    ) -> ReconcileCursor | None:
        moved = ReconcileCursor(
            provider_key=provider_key,
            device_integration_id=device_integration_id,
            version=1 if cursor is None else cursor.version + 1,
        )
        try:
            await self.cursors.advance_reconcile_cursor(moved)
        except ConflictError:
            logger.warning("provisioning reconcile cursor moved by another pass")
            return await self.cursors.get_reconcile_cursor(provider_key)
        return moved

    async def _issue(self, record: ProvisioningCommandRecord) -> ProvisioningCommandStatus:
        command = record.command()
        credential_id = record.credential_id
        if credential_id is None or isinstance(command, DecommissionCommand):
            return await self._settle(record, Command.FAILED)
        csr_pem = command.csr_pem
        owner = record.device_integration_id
        if not await self.service.may_call_provider(record):
            return await self._settle_blocked(record)
        try:
            details = await self.provider.create_identity(owner)
        except DeviceIdentityFailure as failure:
            if failure.retryable:
                raise
            return await self._fail(record)
        await self._record_details(record.tenant_id, owner, details)
        if not await self.service.may_call_provider(record):
            return await self._settle_blocked(record)
        fingerprint = (await self._credential(owner, credential_id)).certificate_fingerprint
        if fingerprint is None:
            try:
                issued = await self.provider.create_certificate(owner, csr_pem)
            except DeviceIdentityFailure as failure:
                if failure.retryable:
                    raise
                return await self._fail(record)
            fingerprint = await self._record_issued(record, credential_id, issued)
            if fingerprint is None:
                return await self._settle_blocked(record)
        steps: tuple[Step, ...] = (self.provider.attach_certificate, self._activate_certificate)
        for step in steps:
            if not await self.service.may_call_provider(record):
                return await self._settle_blocked(record)
            try:
                await step(owner, fingerprint)
            except DeviceIdentityFailure as failure:
                if failure.retryable:
                    raise
                status = await self._fail(record)
                await self._retire(owner, fingerprint, Certificate.REVOKED)
                return status
        return await self._settle(record, Command.SUCCEEDED)

    async def _activate_certificate(self, device_integration_id: str, fingerprint: str) -> None:
        await self.provider.set_certificate_status(fingerprint, Certificate.ACTIVE)

    async def _record_issued(
        self, record: ProvisioningCommandRecord, credential_id: str, issued: IssuedCertificate
    ) -> str | None:
        owner = record.device_integration_id
        fingerprint = issued.certificate_fingerprint
        try:
            result = await self.service.record_issued(
                owner, credential_id, issued, actor=self.actor
            )
        except ProvisioningConflict as conflict:
            await self._discard(fingerprint)
            if conflict.reason is not ProvisioningConflictReason.CERTIFICATE_CLAIMED:
                raise
            await self.service.fail_credential(owner, credential_id, actor=self.actor)
            return None
        except Exception as error:
            if not _definitely_unwritten(error) and await self._recorded(
                owner, credential_id, fingerprint
            ):
                return fingerprint
            await self._discard(fingerprint)
            raise
        if result.outcome in {TransitionOutcome.APPLIED, TransitionOutcome.UNCHANGED}:
            return issued.certificate_fingerprint
        await self._discard(issued.certificate_fingerprint)
        current = await self._credential(owner, credential_id)
        if current.status is Credential.ISSUED:
            return current.certificate_fingerprint
        return None

    async def _decommission(self, record: ProvisioningCommandRecord) -> ProvisioningCommandStatus:
        if not await self.service.may_call_provider(record):
            return await self._settle_blocked(record)
        await self.reconcile(record.device_integration_id)
        return await self._settle(record, Command.SUCCEEDED)

    async def _sweep(self, integration: DeviceIntegration) -> None:
        owner = integration.device_integration_id
        store = self.service.store
        for credential in await store.list_device_credentials(owner):
            if credential.status not in TERMINAL_CREDENTIAL_STATUSES:
                await self.service.revoke_credential(
                    owner, credential.credential_id, actor=self.actor
                )
        recorded: set[str] = set()
        for credential in sorted(
            await store.list_device_credentials(owner), key=lambda item: item.credential_id
        ):
            if credential.certificate_fingerprint is not None:
                recorded.add(credential.certificate_fingerprint)
                await self._retire(owner, credential.certificate_fingerprint, Certificate.REVOKED)
        for fingerprint in sorted(await self.provider.list_identity_certificates(owner)):
            if fingerprint not in recorded:
                await self._release_unmapped(owner, fingerprint)
        if not await self.provider.list_identity_certificates(owner):
            await self.provider.delete_identity(owner)

    async def _converge(self, integration: DeviceIntegration) -> None:
        owner = integration.device_integration_id
        attached = await self.provider.list_identity_certificates(owner)
        if not attached:
            return
        recorded = {
            credential.certificate_fingerprint: credential
            for credential in await self.service.store.list_device_credentials(owner)
            if credential.certificate_fingerprint is not None
        }
        for fingerprint in sorted(attached):
            credential = recorded.get(fingerprint)
            if credential is None:
                await self._release_unmapped(owner, fingerprint)
                continue
            target = RETIRED_CERTIFICATE_STATUS.get(credential.status)
            if target is not None:
                await self._retire(owner, fingerprint, target)

    async def _expire(self, device_integration_id: str, credential_id: str) -> None:
        credential = await self.service.store.get_device_credential(
            device_integration_id, credential_id
        )
        if credential is None or credential.status not in PENDING_CREDENTIAL_STATUSES:
            return
        if self.service.clock() - credential.updated_at <= self.in_flight_timeout:
            return
        await self.service.fail_credential(device_integration_id, credential_id, actor=self.actor)

    async def _release_unmapped(self, device_integration_id: str, fingerprint: str) -> None:
        binding = await self.service.store.get_certificate_binding(
            self.provider.provider_key, fingerprint
        )
        if binding is not None:
            await self.provider.detach_certificate(device_integration_id, fingerprint)
            return
        await self.provider.set_certificate_status(fingerprint, Certificate.INACTIVE)
        await self.provider.detach_certificate(device_integration_id, fingerprint)
        await self.provider.delete_certificate(fingerprint)

    async def _retire_replaced(self, credential: DeviceCredential) -> None:
        if credential.replaces_credential_id is None:
            return
        owner = credential.device_integration_id
        store = self.service.store
        integration = await store.get_device_integration(credential.tenant_id, owner)
        if integration is None or integration.status is DeviceIntegrationStatus.DECOMMISSIONED:
            return
        replaced = await store.get_device_credential(owner, credential.replaces_credential_id)
        if (
            replaced is None
            or replaced.status is not Credential.DISABLED
            or replaced.certificate_fingerprint is None
        ):
            return
        await self._retire(owner, replaced.certificate_fingerprint, Certificate.INACTIVE)

    async def _retire(
        self, device_integration_id: str, fingerprint: str, status: ProviderCertificateStatus
    ) -> None:
        await self.provider.set_certificate_status(fingerprint, status)
        await self.provider.detach_certificate(device_integration_id, fingerprint)

    async def _discard(self, fingerprint: str) -> None:
        try:
            await self.provider.delete_certificate(fingerprint)
        except DeviceIdentityFailure as failure:
            logger.warning(
                "provisioning discard failed: certificate=%s reason=%s",
                fingerprint,
                failure.reason.value,
            )

    async def _recorded(
        self, device_integration_id: str, credential_id: str, fingerprint: str
    ) -> bool:
        current = await self.service.store.get_device_credential(
            device_integration_id, credential_id
        )
        return current is not None and current.certificate_fingerprint == fingerprint

    async def _record_details(
        self, tenant_id: str, device_integration_id: str, details: Mapping[str, str]
    ) -> None:
        integration = await self.service.store.get_device_integration(
            tenant_id, device_integration_id
        )
        if integration is None:
            return
        merged = {**integration.provider_details, **details}
        if merged == dict(integration.provider_details):
            return
        updated = DeviceIntegration.model_validate(
            {
                **integration.model_dump(),
                "provider_details": merged,
                "updated_at": self.service.clock(),
                "version": integration.version + 1,
            }
        )
        await self.service.store.record_integration_details(
            IntegrationDetailsChange(current=integration, updated=updated)
        )

    async def _credential(self, device_integration_id: str, credential_id: str) -> DeviceCredential:
        credential = await self.service.store.get_device_credential(
            device_integration_id, credential_id
        )
        if credential is None:
            raise ConflictError("the command's credential is missing")
        return credential

    async def _fail(self, record: ProvisioningCommandRecord) -> ProvisioningCommandStatus:
        if record.credential_id is not None:
            await self.service.fail_credential(
                record.device_integration_id, record.credential_id, actor=self.actor
            )
        return await self._settle_blocked(record)

    async def _settle_blocked(self, record: ProvisioningCommandRecord) -> ProvisioningCommandStatus:
        current = await self.service.resolve_command(
            record.device_integration_id, record.command_id
        )
        if current.status is not Command.ACCEPTED:
            return current.status
        store = self.service.store
        integration = await store.get_device_integration(
            current.tenant_id, current.device_integration_id
        )
        if integration is None or integration.status is DeviceIntegrationStatus.DECOMMISSIONED:
            return await self._settle(current, Command.FENCED)
        if current.credential_id is None:
            return await self._settle(current, Command.FAILED)
        credential = await store.get_device_credential(
            current.device_integration_id, current.credential_id
        )
        if credential is not None and credential.status in BACKING_CREDENTIAL_STATUSES:
            return await self._settle(current, Command.SUCCEEDED)
        return await self._settle(current, Command.FAILED)

    async def _settle(
        self, record: ProvisioningCommandRecord, status: ProvisioningCommandStatus
    ) -> ProvisioningCommandStatus:
        try:
            settled = await self.service.settle_command(
                record.device_integration_id, record.command_id, status
            )
        except ConflictError:
            current = await self.service.resolve_command(
                record.device_integration_id, record.command_id
            )
            if current.status is Command.ACCEPTED:
                raise
            return current.status
        return settled.status
