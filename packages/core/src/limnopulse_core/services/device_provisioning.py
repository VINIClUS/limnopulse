import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import NotFoundError
from limnopulse_core.domain.certificate_requests import verify_certificate_request
from limnopulse_core.domain.device_credentials import (
    LIVE_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
    CredentialStatus,
    DeviceCredential,
    PublicCertificatePem,
    credential_transition_allowed,
)
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    ensure_device_integration_transition,
)
from limnopulse_core.domain.provider_audit import (
    ProviderAuditAction,
    ProviderAuditActor,
    ProviderAuditEvent,
    ProviderAuditOutcome,
    new_provider_audit_event_id,
)
from limnopulse_core.domain.provider_details import ProviderDetails
from limnopulse_core.domain.provider_ingress import normalize_principal
from limnopulse_core.domain.provisioning import (
    ConnectionEvent,
    ConnectionEventType,
    DecommissionCommand,
    EnrollCommand,
    ProvisioningCommandKind,
    RotateCommand,
)
from limnopulse_core.domain.v2_common import Sha256Hex
from limnopulse_core.repositories.device_credentials import (
    CredentialChange,
    CredentialIntent,
    CredentialTransition,
    DecommissionCommit,
    DeviceCredentialRepository,
    IntegrationChange,
    ProvisioningConflict,
    ProvisioningConflictReason,
)
from limnopulse_core.repositories.provider_audit import (
    DEFAULT_PROVIDER_AUDIT_PAGE,
    ProviderAuditPage,
    ProviderAuditReader,
)
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandRepository,
    ProvisioningCommandStatus,
)
from limnopulse_core.services.provider_identity_naming import ProviderIdentityNaming

Status = DeviceIntegrationStatus
Reason = ProvisioningConflictReason

ENROLLABLE_INTEGRATION_STATUSES = frozenset({Status.PROVISIONING, Status.ERROR})
ROTATABLE_INTEGRATION_STATUSES = frozenset({Status.ACTIVE})
ISSUABLE_INTEGRATION_STATUSES = frozenset({Status.PROVISIONING, Status.ACTIVE, Status.ERROR})
ACTIVATING_INTEGRATION_STATUSES = frozenset({Status.PROVISIONING, Status.ERROR})
FAILABLE_CREDENTIAL_STATUSES = PENDING_CREDENTIAL_STATUSES
FENCED_CREDENTIAL_STATUSES = LIVE_CREDENTIAL_STATUSES
LAST_ENABLED_REVOKE_STATUS = Status.ERROR


class TransitionOutcome(StrEnum):
    APPLIED = "applied"
    UNCHANGED = "unchanged"
    STALE = "stale"
    FENCED = "fenced"
    MISMATCH = "mismatch"


@dataclass(frozen=True, slots=True)
class CredentialTransitionResult:
    outcome: TransitionOutcome
    credential: DeviceCredential | None = None
    retired: DeviceCredential | None = None
    integration: DeviceIntegration | None = None


class IssuedCertificate(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    certificate_fingerprint: Sha256Hex
    certificate_pem: PublicCertificatePem
    provider_details: ProviderDetails = Field(default_factory=dict, validate_default=True)


class ProviderCertificateStatus(StrEnum):
    ACTIVE = "active"
    INACTIVE = "inactive"
    REVOKED = "revoked"


@runtime_checkable
class DeviceIdentityProvider(Protocol):
    @property
    def provider_key(self) -> str: ...

    async def create_identity(self, device_integration_id: str) -> Mapping[str, str]: ...

    async def create_certificate(
        self, device_integration_id: str, csr_pem: str
    ) -> IssuedCertificate: ...

    async def attach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None: ...

    async def set_certificate_status(
        self, certificate_fingerprint: str, status: ProviderCertificateStatus
    ) -> None: ...

    async def detach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None: ...

    async def delete_certificate(self, certificate_fingerprint: str) -> None: ...

    async def delete_identity(self, device_integration_id: str) -> None: ...

    async def list_identity_certificates(self, device_integration_id: str) -> frozenset[str]: ...

    async def list_certificate_identities(self, certificate_fingerprint: str) -> frozenset[str]: ...


@runtime_checkable
class ProvisioningStore(
    DeviceCredentialRepository, ProvisioningCommandRepository, ProviderAuditReader, Protocol
): ...


def provisioning_request_sha256(
    command: EnrollCommand | RotateCommand | DecommissionCommand,
    *,
    replaces_credential_id: str | None = None,
    expected_version: int | None = None,
) -> str:
    payload: dict[str, object] = {
        "kind": command.kind.value,
        "tenant_id": command.tenant_id,
        "device_integration_id": command.device_integration_id,
        "requested_by": command.requested_by.model_dump(mode="json"),
    }
    if not isinstance(command, DecommissionCommand):
        payload["csr_pem"] = command.csr_pem
    if replaces_credential_id is not None:
        payload["replaces_credential_id"] = replaces_credential_id
    if expected_version is not None:
        payload["expected_version"] = expected_version
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _moved(
    credential: DeviceCredential, status: CredentialStatus, at: datetime, **changes: object
) -> DeviceCredential:
    return DeviceCredential.model_validate(
        {
            **credential.model_dump(),
            "status": status,
            "updated_at": at,
            "version": credential.version + 1,
            **changes,
        }
    )


def _moved_integration(
    integration: DeviceIntegration, status: DeviceIntegrationStatus, at: datetime
) -> IntegrationChange:
    ensure_device_integration_transition(integration.status, status)
    updated = DeviceIntegration.model_validate(
        {
            **integration.model_dump(),
            "status": status,
            "updated_at": at,
            "version": integration.version + 1,
        }
    )
    return IntegrationChange(current=integration, updated=updated)


class DeviceProvisioningService:
    def __init__(
        self,
        store: ProvisioningStore,
        *,
        clock: Callable[[], datetime] = _utc_now,
        event_id_factory: Callable[[], str] = new_provider_audit_event_id,
    ) -> None:
        self.store = store
        self.clock = clock
        self.event_id_factory = event_id_factory

    async def record_enrollment(self, command: EnrollCommand) -> ProvisioningCommandRecord:
        request = provisioning_request_sha256(command)
        replay = await self._replay(command, request)
        if replay is not None:
            return replay
        integration = await self._integration(command.tenant_id, command.device_integration_id)
        self._require_status(integration, ENROLLABLE_INTEGRATION_STATUSES)
        now = self.clock()
        intent = CredentialIntent(
            integration=integration,
            allowed_integration_statuses=ENROLLABLE_INTEGRATION_STATUSES,
            credential=self._requested(command, None, now),
            command=self._record(command, request, None, now),
        )
        return await self._record_intent(command, request, intent)

    async def record_rotation(
        self, command: RotateCommand, *, replaces_credential_id: str
    ) -> ProvisioningCommandRecord:
        request = provisioning_request_sha256(
            command, replaces_credential_id=replaces_credential_id
        )
        replay = await self._replay(command, request)
        if replay is not None:
            return replay
        integration = await self._integration(command.tenant_id, command.device_integration_id)
        replaced = await self.store.get_device_credential(
            command.device_integration_id, replaces_credential_id
        )
        if replaced is None or replaced.tenant_id != command.tenant_id:
            raise NotFoundError("device credential not found")
        self._require_status(integration, ROTATABLE_INTEGRATION_STATUSES)
        if replaced.status is not CredentialStatus.ENABLED:
            raise ProvisioningConflict(Reason.CREDENTIAL_STATUS)
        now = self.clock()
        intent = CredentialIntent(
            integration=integration,
            allowed_integration_statuses=ROTATABLE_INTEGRATION_STATUSES,
            credential=self._requested(command, replaced.credential_id, now),
            command=self._record(command, request, replaced.credential_id, now),
            replaced=replaced,
        )
        return await self._record_intent(command, request, intent)

    async def commit_decommission(
        self, command: DecommissionCommand, *, expected_version: int
    ) -> ProvisioningCommandRecord:
        request = provisioning_request_sha256(command, expected_version=expected_version)
        replay = await self._replay(command, request)
        if replay is not None:
            return replay
        integration = await self._integration(command.tenant_id, command.device_integration_id)
        if integration.version != expected_version:
            raise ProvisioningConflict(Reason.INTEGRATION_VERSION)
        if integration.status is Status.DECOMMISSIONED:
            raise ProvisioningConflict(Reason.INTEGRATION_STATUS)
        now = self.clock()
        change = _moved_integration(integration, Status.DECOMMISSIONED, now)
        state = await self.store.get_provisioning_state(command.device_integration_id)
        credentials = await self.store.list_device_credentials(command.device_integration_id)
        record = self._record(command, request, None, now)
        commit = DecommissionCommit(
            integration_change=change,
            state=state,
            fenced=tuple(
                credential
                for credential in credentials
                if credential.status in FENCED_CREDENTIAL_STATUSES
            ),
            command=record,
            event=self._event(
                ProviderAuditAction.DEVICE_DECOMMISSIONED,
                command.requested_by,
                integration,
                now,
                {"command_id": command.command_id},
            ),
        )
        try:
            await self.store.commit_decommission(commit)
        except ProvisioningConflict as conflict:
            return await self._replay_after(conflict, command, request)
        return record

    async def list_credentials(
        self, tenant_id: str, device_integration_id: str
    ) -> list[DeviceCredential]:
        await self._integration(tenant_id, device_integration_id)
        return await self.store.list_device_credentials(device_integration_id)

    async def get_command(
        self, tenant_id: str, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord:
        await self._integration(tenant_id, device_integration_id)
        record = await self.store.get_provisioning_command(device_integration_id, command_id)
        if record is None or record.tenant_id != tenant_id:
            raise NotFoundError("provisioning command not found")
        return record

    async def list_audit_events(
        self,
        tenant_id: str,
        device_integration_id: str,
        *,
        after_sk: str | None = None,
        limit: int = DEFAULT_PROVIDER_AUDIT_PAGE,
    ) -> ProviderAuditPage:
        await self._integration(tenant_id, device_integration_id)
        return await self.store.list_provider_audit_events(
            device_integration_id, after_sk=after_sk, limit=limit
        )

    async def resolve_command(
        self, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord:
        record = await self.store.get_provisioning_command(device_integration_id, command_id)
        if record is None:
            raise NotFoundError("provisioning command not found")
        return record

    async def may_call_provider(self, record: ProvisioningCommandRecord) -> bool:
        current = await self.store.get_provisioning_command(
            record.device_integration_id, record.command_id
        )
        if current is None or current.status is not ProvisioningCommandStatus.ACCEPTED:
            return False
        integration = await self.store.get_device_integration(
            current.tenant_id, current.device_integration_id
        )
        if integration is None:
            return False
        if current.kind is ProvisioningCommandKind.DECOMMISSION:
            return integration.status is Status.DECOMMISSIONED
        if integration.status is Status.DECOMMISSIONED or current.credential_id is None:
            return False
        credential = await self.store.get_device_credential(
            current.device_integration_id, current.credential_id
        )
        return credential is not None and credential.status in PENDING_CREDENTIAL_STATUSES

    async def settle_command(
        self,
        device_integration_id: str,
        command_id: str,
        status: ProvisioningCommandStatus,
    ) -> ProvisioningCommandRecord:
        return await self.store.settle_provisioning_command(
            device_integration_id, command_id, status, at=self.clock()
        )

    async def record_issued(
        self,
        device_integration_id: str,
        credential_id: str,
        certificate: IssuedCertificate,
        *,
        actor: ProviderAuditActor,
    ) -> CredentialTransitionResult:
        credential, integration = await self._credential(device_integration_id, credential_id)
        if integration.status is Status.DECOMMISSIONED:
            return CredentialTransitionResult(TransitionOutcome.FENCED, credential)
        if credential.status is CredentialStatus.ISSUED:
            same = credential.certificate_fingerprint == certificate.certificate_fingerprint
            outcome = TransitionOutcome.UNCHANGED if same else TransitionOutcome.STALE
            return CredentialTransitionResult(outcome, credential)
        if credential.status is not CredentialStatus.REQUESTED:
            return CredentialTransitionResult(TransitionOutcome.STALE, credential)
        now = self.clock()
        issued = _moved(
            credential,
            CredentialStatus.ISSUED,
            now,
            certificate_fingerprint=certificate.certificate_fingerprint,
            certificate_pem=certificate.certificate_pem,
            provider_details={**credential.provider_details, **certificate.provider_details},
        )
        transition = CredentialTransition(
            integration=integration,
            changes=(CredentialChange(current=credential, updated=issued),),
            events=(
                self._event(
                    ProviderAuditAction.CREDENTIAL_LINKED,
                    actor,
                    integration,
                    now,
                    {
                        "credential_id": credential_id,
                        "certificate_fingerprint": certificate.certificate_fingerprint,
                    },
                ),
            ),
            integration_guard=ISSUABLE_INTEGRATION_STATUSES,
        )
        return await self._apply(
            transition, CredentialTransitionResult(TransitionOutcome.APPLIED, issued)
        )

    async def fail_credential(
        self, device_integration_id: str, credential_id: str, *, actor: ProviderAuditActor
    ) -> CredentialTransitionResult:
        credential, integration = await self._credential(device_integration_id, credential_id)
        if credential.status is CredentialStatus.FAILED:
            return CredentialTransitionResult(TransitionOutcome.UNCHANGED, credential)
        if credential.status not in FAILABLE_CREDENTIAL_STATUSES:
            return CredentialTransitionResult(TransitionOutcome.STALE, credential)
        state = await self.store.get_provisioning_state(device_integration_id)
        now = self.clock()
        failed = _moved(credential, CredentialStatus.FAILED, now)
        action = (
            ProviderAuditAction.CREDENTIAL_LINKED
            if credential.replaces_credential_id is None
            else ProviderAuditAction.CREDENTIAL_ROTATED
        )
        transition = CredentialTransition(
            integration=integration,
            changes=(CredentialChange(current=credential, updated=failed),),
            events=(
                self._event(
                    action,
                    actor,
                    integration,
                    now,
                    {"credential_id": credential_id},
                    ProviderAuditOutcome.FAILED,
                ),
            ),
            released_marker=credential_id
            if state is not None and state.in_flight_credential_id == credential_id
            else None,
        )
        return await self._apply(
            transition, CredentialTransitionResult(TransitionOutcome.APPLIED, failed)
        )

    async def revoke_credential(
        self, device_integration_id: str, credential_id: str, *, actor: ProviderAuditActor
    ) -> CredentialTransitionResult:
        credential, integration = await self._credential(device_integration_id, credential_id)
        if credential.status is CredentialStatus.REVOKED:
            return CredentialTransitionResult(TransitionOutcome.UNCHANGED, credential)
        if not credential_transition_allowed(credential.status, CredentialStatus.REVOKED):
            return CredentialTransitionResult(TransitionOutcome.STALE, credential)
        state = await self.store.get_provisioning_state(device_integration_id)
        now = self.clock()
        revoked = _moved(credential, CredentialStatus.REVOKED, now)
        change: IntegrationChange | None = None
        held: tuple[DeviceCredential, ...] = ()
        if credential.status is CredentialStatus.ENABLED and integration.status is Status.ACTIVE:
            held = tuple(
                other
                for other in await self.store.list_device_credentials(device_integration_id)
                if other.status is CredentialStatus.ENABLED and other.credential_id != credential_id
            )
            if not held:
                change = _moved_integration(integration, LAST_ENABLED_REVOKE_STATUS, now)
        transition = CredentialTransition(
            integration=integration,
            changes=(CredentialChange(current=credential, updated=revoked),),
            events=(
                self._event(
                    ProviderAuditAction.CREDENTIAL_REVOKED,
                    actor,
                    integration,
                    now,
                    {"credential_id": credential_id},
                ),
            ),
            integration_change=change,
            held=held,
            released_marker=credential_id
            if state is not None and state.in_flight_credential_id == credential_id
            else None,
        )
        return await self._apply(
            transition,
            CredentialTransitionResult(
                TransitionOutcome.APPLIED,
                revoked,
                integration=integration if change is None else change.updated,
            ),
        )

    async def activate_on_connection(
        self,
        event: ConnectionEvent,
        naming: ProviderIdentityNaming,
        *,
        actor: ProviderAuditActor,
    ) -> CredentialTransitionResult:
        if event.event_type is not ConnectionEventType.CONNECTED:
            return CredentialTransitionResult(TransitionOutcome.STALE)
        device_integration_id = naming.device_integration_id_of(event.client_id)
        principal = normalize_principal(event.principal_id)
        mismatch = CredentialTransitionResult(TransitionOutcome.MISMATCH)
        if device_integration_id is None or not isinstance(principal, str):
            return mismatch
        binding = await self.store.get_certificate_binding(naming.provider_key, principal)
        if binding is None or binding.device_integration_id != device_integration_id:
            return mismatch
        credential = await self.store.get_device_credential(
            device_integration_id, binding.credential_id
        )
        if (
            credential is None
            or credential.certificate_fingerprint != principal
            or credential.tenant_id != binding.tenant_id
        ):
            return mismatch
        integration = await self.store.get_device_integration(
            binding.tenant_id, device_integration_id
        )
        if integration is None or integration.provider_key != naming.provider_key:
            return mismatch
        if integration.status is Status.DECOMMISSIONED:
            return CredentialTransitionResult(TransitionOutcome.FENCED, credential)
        if credential.status is CredentialStatus.ENABLED:
            return CredentialTransitionResult(TransitionOutcome.UNCHANGED, credential)
        if credential.status is not CredentialStatus.ISSUED:
            return CredentialTransitionResult(TransitionOutcome.STALE, credential)
        state = await self.store.get_provisioning_state(device_integration_id)
        if state is not None and state.fenced_at is not None:
            return CredentialTransitionResult(TransitionOutcome.FENCED, credential)
        in_flight = state is not None and state.in_flight_credential_id == credential.credential_id
        return await self._activate(credential, integration, in_flight, actor)

    async def _activate(
        self,
        credential: DeviceCredential,
        integration: DeviceIntegration,
        in_flight: bool,
        actor: ProviderAuditActor,
    ) -> CredentialTransitionResult:
        now = self.clock()
        enabled = _moved(credential, CredentialStatus.ENABLED, now)
        changes = [CredentialChange(current=credential, updated=enabled)]
        evidence = {"credential_id": credential.credential_id}
        if enabled.certificate_fingerprint is not None:
            evidence["certificate_fingerprint"] = enabled.certificate_fingerprint
        events = [
            self._event(ProviderAuditAction.CREDENTIAL_ACTIVATED, actor, integration, now, evidence)
        ]
        change: IntegrationChange | None = None
        if integration.status in ACTIVATING_INTEGRATION_STATUSES:
            change = _moved_integration(integration, Status.ACTIVE, now)
            if integration.status is Status.PROVISIONING:
                events.append(
                    self._event(
                        ProviderAuditAction.DEVICE_PROVISIONED,
                        actor,
                        integration,
                        now,
                        {"credential_id": credential.credential_id},
                    )
                )
        retired = await self._retired(credential, now) if in_flight else None
        if retired is not None:
            changes.append(retired)
            events.append(
                self._event(
                    ProviderAuditAction.CREDENTIAL_ROTATED,
                    actor,
                    integration,
                    now,
                    {
                        "credential_id": credential.credential_id,
                        "replaced_credential_id": retired.current.credential_id,
                    },
                )
            )
        transition = CredentialTransition(
            integration=integration,
            changes=tuple(changes),
            events=tuple(events),
            integration_guard=frozenset() if change is not None else frozenset({Status.ACTIVE}),
            integration_change=change,
            released_marker=credential.credential_id if in_flight else None,
        )
        return await self._apply(
            transition,
            CredentialTransitionResult(
                TransitionOutcome.APPLIED,
                enabled,
                retired=None if retired is None else retired.updated,
                integration=integration if change is None else change.updated,
            ),
        )

    async def _retired(self, credential: DeviceCredential, at: datetime) -> CredentialChange | None:
        if credential.replaces_credential_id is None:
            return None
        replaced = await self.store.get_device_credential(
            credential.device_integration_id, credential.replaces_credential_id
        )
        if replaced is None or replaced.status is not CredentialStatus.ENABLED:
            return None
        return CredentialChange(
            current=replaced, updated=_moved(replaced, CredentialStatus.DISABLED, at)
        )

    async def _apply(
        self, transition: CredentialTransition, result: CredentialTransitionResult
    ) -> CredentialTransitionResult:
        try:
            await self.store.apply_credential_transition(transition)
        except ProvisioningConflict as conflict:
            if conflict.reason not in {Reason.FENCED, Reason.INTEGRATION_STATUS}:
                raise
            target = transition.integration
            current = await self.store.get_device_integration(
                target.tenant_id, target.device_integration_id
            )
            fenced = conflict.reason is Reason.FENCED or (
                current is None or current.status is Status.DECOMMISSIONED
            )
            if not fenced:
                raise
            return CredentialTransitionResult(
                TransitionOutcome.FENCED, transition.changes[0].current, integration=current
            )
        return result

    async def _record_intent(
        self,
        command: EnrollCommand | RotateCommand,
        request: str,
        intent: CredentialIntent,
    ) -> ProvisioningCommandRecord:
        try:
            await self.store.record_credential_intent(intent)
        except ProvisioningConflict as conflict:
            return await self._replay_after(conflict, command, request)
        return intent.command

    async def _replay_after(
        self,
        conflict: ProvisioningConflict,
        command: EnrollCommand | RotateCommand | DecommissionCommand,
        request: str,
    ) -> ProvisioningCommandRecord:
        if conflict.reason is Reason.COMMAND_REUSED:
            replay = await self._replay(command, request)
            if replay is not None:
                return replay
        raise conflict

    async def _replay(
        self,
        command: EnrollCommand | RotateCommand | DecommissionCommand,
        request: str,
    ) -> ProvisioningCommandRecord | None:
        stored = await self.store.get_provisioning_command(
            command.device_integration_id, command.command_id
        )
        if stored is None:
            return None
        if stored.tenant_id != command.tenant_id or stored.request_sha256 != request:
            raise ProvisioningConflict(Reason.COMMAND_REUSED)
        return stored

    async def _integration(self, tenant_id: str, device_integration_id: str) -> DeviceIntegration:
        integration = await self.store.get_device_integration(tenant_id, device_integration_id)
        if integration is None:
            raise NotFoundError("device integration not found")
        return integration

    async def _credential(
        self, device_integration_id: str, credential_id: str
    ) -> tuple[DeviceCredential, DeviceIntegration]:
        credential = await self.store.get_device_credential(device_integration_id, credential_id)
        if credential is None:
            raise NotFoundError("device credential not found")
        integration = await self._integration(credential.tenant_id, device_integration_id)
        return credential, integration

    @staticmethod
    def _require_status(
        integration: DeviceIntegration, allowed: frozenset[DeviceIntegrationStatus]
    ) -> None:
        if integration.status not in allowed:
            raise ProvisioningConflict(Reason.INTEGRATION_STATUS)

    def _requested(
        self,
        command: EnrollCommand | RotateCommand,
        replaces_credential_id: str | None,
        at: datetime,
    ) -> DeviceCredential:
        return DeviceCredential(
            credential_id=command.credential_id,
            tenant_id=command.tenant_id,
            device_integration_id=command.device_integration_id,
            status=CredentialStatus.REQUESTED,
            public_key_sha256=verify_certificate_request(command.csr_pem).public_key_sha256,
            replaces_credential_id=replaces_credential_id,
            created_at=at,
            updated_at=at,
            version=1,
        )

    def _record(
        self,
        command: EnrollCommand | RotateCommand | DecommissionCommand,
        request: str,
        replaces_credential_id: str | None,
        at: datetime,
    ) -> ProvisioningCommandRecord:
        return ProvisioningCommandRecord(
            command_id=command.command_id,
            tenant_id=command.tenant_id,
            device_integration_id=command.device_integration_id,
            kind=command.kind,
            credential_id=None
            if isinstance(command, DecommissionCommand)
            else command.credential_id,
            replaces_credential_id=replaces_credential_id,
            request_sha256=request,
            command_json=command.to_json(),
            created_at=at,
            updated_at=at,
            version=1,
        )

    def _event(
        self,
        action: ProviderAuditAction,
        actor: ProviderAuditActor,
        integration: DeviceIntegration,
        at: datetime,
        evidence: Mapping[str, str],
        outcome: ProviderAuditOutcome = ProviderAuditOutcome.SUCCEEDED,
    ) -> ProviderAuditEvent:
        return ProviderAuditEvent(
            event_id=self.event_id_factory(),
            action=action,
            actor=actor,
            tenant_id=integration.tenant_id,
            device_id=integration.device_id,
            device_integration_id=integration.device_integration_id,
            outcome=outcome,
            occurred_at=at,
            provider_evidence=evidence,
        )
