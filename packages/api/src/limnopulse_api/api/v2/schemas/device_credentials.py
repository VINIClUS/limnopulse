from pydantic import BaseModel, ConfigDict

from limnopulse_api.api.v2.schemas.common import UtcTimestamp, V2VersionedResponse
from limnopulse_core.domain.device_credentials import CredentialStatus, DeviceCredential
from limnopulse_core.domain.provider_audit import (
    ProviderAuditAction,
    ProviderAuditActorKind,
    ProviderAuditEvent,
    ProviderAuditOutcome,
)
from limnopulse_core.domain.provisioning import CertificateRequestPem, ProvisioningCommandKind
from limnopulse_core.repositories.provider_audit import ProviderAuditPage
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)

AUDIT_CURSOR_PATTERN = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z#audit_[0-9a-f]{32}$"
)


class DeviceCredentialRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    csr_pem: CertificateRequestPem


class DeviceCredentialResponse(V2VersionedResponse):
    credential_id: str
    device_integration_id: str
    status: CredentialStatus
    public_key_sha256: str
    certificate_fingerprint: str | None = None
    certificate_pem: str | None = None
    replaces_credential_id: str | None = None

    @classmethod
    def from_domain(cls, credential: DeviceCredential) -> "DeviceCredentialResponse":
        return cls(
            tenant_id=credential.tenant_id,
            credential_id=credential.credential_id,
            device_integration_id=credential.device_integration_id,
            status=credential.status,
            public_key_sha256=credential.public_key_sha256,
            certificate_fingerprint=credential.certificate_fingerprint,
            certificate_pem=credential.certificate_pem,
            replaces_credential_id=credential.replaces_credential_id,
            created_at=credential.created_at,
            updated_at=credential.updated_at,
            version=credential.version,
        )


class DeviceCredentialListResponse(BaseModel):
    items: list[DeviceCredentialResponse]


class ProvisioningCommandResponse(V2VersionedResponse):
    command_id: str
    device_integration_id: str
    kind: ProvisioningCommandKind
    status: ProvisioningCommandStatus
    credential_id: str | None = None
    replaces_credential_id: str | None = None

    @classmethod
    def from_record(cls, record: ProvisioningCommandRecord) -> "ProvisioningCommandResponse":
        return cls(
            tenant_id=record.tenant_id,
            command_id=record.command_id,
            device_integration_id=record.device_integration_id,
            kind=record.kind,
            status=record.status,
            credential_id=record.credential_id,
            replaces_credential_id=record.replaces_credential_id,
            created_at=record.created_at,
            updated_at=record.updated_at,
            version=record.version,
        )


class ProviderAuditActorResponse(BaseModel):
    kind: ProviderAuditActorKind
    id: str


class ProviderAuditEventResponse(BaseModel):
    event_id: str
    action: ProviderAuditAction
    actor: ProviderAuditActorResponse
    tenant_id: str
    device_id: str
    device_integration_id: str
    outcome: ProviderAuditOutcome
    occurred_at: UtcTimestamp
    evidence: dict[str, str]

    @classmethod
    def from_domain(cls, event: ProviderAuditEvent) -> "ProviderAuditEventResponse":
        return cls(
            event_id=event.event_id,
            action=event.action,
            actor=ProviderAuditActorResponse(kind=event.actor.kind, id=event.actor.id),
            tenant_id=event.tenant_id,
            device_id=event.device_id,
            device_integration_id=event.device_integration_id,
            outcome=event.outcome,
            occurred_at=event.occurred_at,
            evidence=dict(event.provider_evidence),
        )


class ProviderAuditEventPageResponse(BaseModel):
    items: list[ProviderAuditEventResponse]
    next_after: str | None = None

    @classmethod
    def from_page(cls, page: ProviderAuditPage) -> "ProviderAuditEventPageResponse":
        return cls(
            items=[ProviderAuditEventResponse.from_domain(event) for event in page.events],
            next_after=page.next_after_sk,
        )
