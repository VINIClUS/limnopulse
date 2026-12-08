from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.device_credentials import (
    LIVE_CREDENTIAL_STATUSES,
    CredentialId,
    CredentialStatus,
    DeviceCredential,
)
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import ProviderAuditEvent, UtcDatetime
from limnopulse_core.domain.provisioning import ProvisioningCommandKind
from limnopulse_core.domain.telemetry_v2 import IntegrationId
from limnopulse_core.domain.v2_common import ProviderKey, SafeId, Sha256Hex
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandRecord

MAX_LIVE_CREDENTIALS = 2


class ProvisioningConflictReason(StrEnum):
    COMMAND_REUSED = "command_reused"
    ROTATION_IN_FLIGHT = "rotation_in_flight"
    PUBLIC_KEY_REUSED = "public_key_reused"
    LIVE_CREDENTIAL_CAP = "live_credential_cap"
    INTEGRATION_STATUS = "integration_status"
    INTEGRATION_VERSION = "integration_version"
    CREDENTIAL_STATUS = "credential_status"
    CERTIFICATE_CLAIMED = "certificate_claimed"
    AUDIT_EVENT_REUSED = "audit_event_reused"
    FENCED = "fenced"


class ProvisioningConflict(ConflictError):
    def __init__(self, reason: ProvisioningConflictReason) -> None:
        super().__init__(f"provisioning conflict: {reason.value}")
        self.reason = reason


class CertificateBinding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_key: ProviderKey
    certificate_fingerprint: Sha256Hex
    tenant_id: SafeId
    device_integration_id: IntegrationId
    credential_id: CredentialId
    status: CredentialStatus


class ProvisioningState(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: SafeId
    device_integration_id: IntegrationId
    in_flight_credential_id: CredentialId | None = None
    live_credential_count: int = Field(ge=0, le=MAX_LIVE_CREDENTIALS)
    fenced_at: UtcDatetime | None = None
    fenced_credential_ids: tuple[CredentialId, ...] = ()
    version: int = Field(ge=1)


class ReconcileCursor(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_key: ProviderKey
    device_integration_id: IntegrationId
    version: int = Field(ge=1)


class PendingProvisioning(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_key: ProviderKey
    device_integration_id: IntegrationId
    credential_id: CredentialId
    requested_at: UtcDatetime


def _is_live(status: CredentialStatus) -> int:
    return 1 if status in LIVE_CREDENTIAL_STATUSES else 0


def _require_owned(credential: DeviceCredential, integration: DeviceIntegration, role: str) -> None:
    if (credential.tenant_id, credential.device_integration_id) != (
        integration.tenant_id,
        integration.device_integration_id,
    ):
        raise ValueError(f"the {role} credential must belong to the device integration")


def _require_event_owned(event: ProviderAuditEvent, integration: DeviceIntegration) -> None:
    if (event.tenant_id, event.device_integration_id, event.device_id) != (
        integration.tenant_id,
        integration.device_integration_id,
        integration.device_id,
    ):
        raise ValueError("an audit event must describe the device integration")


@dataclass(frozen=True, slots=True)
class CredentialChange:
    current: DeviceCredential
    updated: DeviceCredential

    def __post_init__(self) -> None:
        fixed = (
            "credential_id",
            "tenant_id",
            "device_integration_id",
            "public_key_sha256",
            "replaces_credential_id",
            "created_at",
        )
        if any(getattr(self.current, name) != getattr(self.updated, name) for name in fixed):
            raise ValueError("a credential change keeps the credential identity")
        if self.updated.version != self.current.version + 1:
            raise ValueError("a credential change bumps the version by one")
        fingerprint = self.current.certificate_fingerprint
        if fingerprint is not None and self.updated.certificate_fingerprint != fingerprint:
            raise ValueError("a recorded certificate never changes")


@dataclass(frozen=True, slots=True)
class IntegrationChange:
    current: DeviceIntegration
    updated: DeviceIntegration

    def __post_init__(self) -> None:
        fixed = (
            "tenant_id",
            "device_integration_id",
            "device_id",
            "integration_account_id",
            "provider_key",
            "external_identity_hash",
            "created_at",
        )
        if any(getattr(self.current, name) != getattr(self.updated, name) for name in fixed):
            raise ValueError("an integration change keeps the integration identity")
        if self.updated.version != self.current.version + 1:
            raise ValueError("an integration change bumps the version by one")


@dataclass(frozen=True, slots=True)
class CredentialIntent:
    integration: DeviceIntegration
    allowed_integration_statuses: frozenset[DeviceIntegrationStatus]
    credential: DeviceCredential
    command: ProvisioningCommandRecord
    replaced: DeviceCredential | None = None

    def __post_init__(self) -> None:
        credential = self.credential
        _require_owned(credential, self.integration, "new")
        if credential.status is not CredentialStatus.REQUESTED or credential.version != 1:
            raise ValueError("an intent creates a requested credential at version 1")
        expected_kind = (
            ProvisioningCommandKind.ENROLL
            if self.replaced is None
            else ProvisioningCommandKind.ROTATE
        )
        replaced_id = None if self.replaced is None else self.replaced.credential_id
        command = self.command
        if (
            command.tenant_id,
            command.device_integration_id,
            command.credential_id,
            command.kind,
            command.replaces_credential_id,
        ) != (
            credential.tenant_id,
            credential.device_integration_id,
            credential.credential_id,
            expected_kind,
            replaced_id,
        ):
            raise ValueError("the command must describe the intent")
        if credential.replaces_credential_id != replaced_id:
            raise ValueError("the credential must name the credential it replaces")
        if self.replaced is not None:
            _require_owned(self.replaced, self.integration, "replaced")


@dataclass(frozen=True, slots=True)
class CredentialTransition:
    integration: DeviceIntegration
    changes: tuple[CredentialChange, ...]
    events: tuple[ProviderAuditEvent, ...]
    integration_guard: frozenset[DeviceIntegrationStatus] = frozenset()
    integration_change: IntegrationChange | None = None
    held: tuple[DeviceCredential, ...] = ()
    released_marker: str | None = None

    def __post_init__(self) -> None:
        if not self.changes or not self.events:
            raise ValueError("a transition changes a credential and records its audit events")
        for change in self.changes:
            _require_owned(change.current, self.integration, "changed")
        for held in self.held:
            _require_owned(held, self.integration, "held")
        for event in self.events:
            _require_event_owned(event, self.integration)
        identifiers = [change.current.credential_id for change in self.changes]
        identifiers += [held.credential_id for held in self.held]
        if len(set(identifiers)) != len(identifiers):
            raise ValueError("a credential appears once per transition")
        if (
            self.released_marker is not None
            and self.released_marker not in identifiers[: len(self.changes)]
        ):
            raise ValueError("only a changed credential releases the in-flight marker")
        if self.integration_change is not None:
            if self.integration_change.current != self.integration:
                raise ValueError("the integration change starts from the integration read")
            if self.integration_guard:
                raise ValueError("an integration change already conditions the status")

    def live_delta(self) -> int:
        return sum(
            _is_live(change.updated.status) - _is_live(change.current.status)
            for change in self.changes
        )


@dataclass(frozen=True, slots=True)
class DecommissionCommit:
    integration_change: IntegrationChange
    state: ProvisioningState | None
    fenced: tuple[DeviceCredential, ...]
    command: ProvisioningCommandRecord
    event: ProviderAuditEvent

    def __post_init__(self) -> None:
        current = self.integration_change.current
        if self.integration_change.updated.status is not DeviceIntegrationStatus.DECOMMISSIONED:
            raise ValueError("a decommission commit decommissions the integration")
        if (
            self.command.kind is not ProvisioningCommandKind.DECOMMISSION
            or self.command.tenant_id != current.tenant_id
            or self.command.device_integration_id != current.device_integration_id
        ):
            raise ValueError("the command must be this integration's decommission")
        _require_event_owned(self.event, current)
        for fenced in self.fenced:
            _require_owned(fenced, current, "fenced")
            if fenced.status not in LIVE_CREDENTIAL_STATUSES:
                raise ValueError("only live credentials are fenced")
        if self.state is not None and (
            self.state.tenant_id,
            self.state.device_integration_id,
        ) != (current.tenant_id, current.device_integration_id):
            raise ValueError("the state must belong to the device integration")


@dataclass(frozen=True, slots=True)
class IntegrationDetailsChange:
    current: DeviceIntegration
    updated: DeviceIntegration

    def __post_init__(self) -> None:
        IntegrationChange(current=self.current, updated=self.updated)
        moving = {"provider_details", "updated_at", "version"}
        if self.current.model_dump(exclude=moving) != self.updated.model_dump(exclude=moving):
            raise ValueError("a details change moves only the provider details")


@runtime_checkable
class DeviceCredentialRepository(Protocol):
    async def get_device_integration(
        self, tenant_id: str, device_integration_id: str
    ) -> DeviceIntegration | None: ...

    async def get_device_credential(
        self, device_integration_id: str, credential_id: str
    ) -> DeviceCredential | None: ...

    async def list_device_credentials(
        self, device_integration_id: str
    ) -> list[DeviceCredential]: ...

    async def get_provisioning_state(
        self, device_integration_id: str
    ) -> ProvisioningState | None: ...

    async def get_certificate_binding(
        self, provider_key: str, certificate_fingerprint: str
    ) -> CertificateBinding | None: ...

    async def record_credential_intent(self, intent: CredentialIntent) -> None: ...

    async def apply_credential_transition(self, transition: CredentialTransition) -> None: ...

    async def commit_decommission(self, commit: DecommissionCommit) -> None: ...

    async def record_integration_details(self, change: IntegrationDetailsChange) -> None: ...


@runtime_checkable
class ReconcileCursorRepository(Protocol):
    async def get_reconcile_cursor(self, provider_key: str) -> ReconcileCursor | None: ...

    async def advance_reconcile_cursor(self, cursor: ReconcileCursor) -> None: ...

    async def list_pending_provisioning(
        self, provider_key: str
    ) -> tuple[PendingProvisioning, ...]: ...
