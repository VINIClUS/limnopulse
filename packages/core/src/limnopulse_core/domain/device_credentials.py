from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated
from uuid import uuid4

from pydantic import AfterValidator, Field, model_validator

from limnopulse_core.domain.certificate_requests import require_public_certificate
from limnopulse_core.domain.provider_details import ProviderDetails
from limnopulse_core.domain.telemetry_v2 import IntegrationId, canonical_id_validator
from limnopulse_core.domain.v2_common import (
    SafeId,
    Sha256Hex,
    V2VersionedEntity,
    ensure_status_transition,
)

CREDENTIAL_ID_PREFIX = "cred"

CredentialId = Annotated[str, canonical_id_validator(CREDENTIAL_ID_PREFIX)]
PublicCertificatePem = Annotated[str, AfterValidator(require_public_certificate)]


class CredentialStatus(StrEnum):
    REQUESTED = "requested"
    ISSUED = "issued"
    ENABLED = "enabled"
    DISABLED = "disabled"
    REVOKED = "revoked"
    FAILED = "failed"


CREDENTIAL_TRANSITIONS: Mapping[CredentialStatus, frozenset[CredentialStatus]] = MappingProxyType(
    {
        CredentialStatus.REQUESTED: frozenset(
            {CredentialStatus.ISSUED, CredentialStatus.FAILED, CredentialStatus.REVOKED}
        ),
        CredentialStatus.ISSUED: frozenset(
            {CredentialStatus.ENABLED, CredentialStatus.FAILED, CredentialStatus.REVOKED}
        ),
        CredentialStatus.ENABLED: frozenset({CredentialStatus.DISABLED, CredentialStatus.REVOKED}),
        CredentialStatus.DISABLED: frozenset({CredentialStatus.REVOKED}),
    }
)
LIVE_CREDENTIAL_STATUSES = frozenset(
    {CredentialStatus.REQUESTED, CredentialStatus.ISSUED, CredentialStatus.ENABLED}
)
PENDING_CREDENTIAL_STATUSES = frozenset({CredentialStatus.REQUESTED, CredentialStatus.ISSUED})
BACKING_CREDENTIAL_STATUSES = frozenset({CredentialStatus.ISSUED, CredentialStatus.ENABLED})
TERMINAL_CREDENTIAL_STATUSES = frozenset({CredentialStatus.REVOKED, CredentialStatus.FAILED})
CERTIFIED_CREDENTIAL_STATUSES = frozenset(
    {CredentialStatus.ISSUED, CredentialStatus.ENABLED, CredentialStatus.DISABLED}
)


def new_credential_id() -> str:
    return f"{CREDENTIAL_ID_PREFIX}_{uuid4().hex}"


def credential_transition_allowed(current: CredentialStatus, target: CredentialStatus) -> bool:
    return target in CREDENTIAL_TRANSITIONS.get(current, frozenset())


def ensure_credential_transition(current: CredentialStatus, target: CredentialStatus) -> None:
    ensure_status_transition(current, target, CREDENTIAL_TRANSITIONS, entity="device credential")


class DeviceCredential(V2VersionedEntity):
    credential_id: CredentialId
    tenant_id: SafeId
    device_integration_id: IntegrationId
    status: CredentialStatus
    public_key_sha256: Sha256Hex
    certificate_fingerprint: Sha256Hex | None = None
    certificate_pem: PublicCertificatePem | None = None
    provider_details: ProviderDetails = Field(default_factory=dict, validate_default=True)
    replaces_credential_id: CredentialId | None = None

    @model_validator(mode="after")
    def validate_credential(self) -> "DeviceCredential":
        if (self.certificate_fingerprint is None) != (self.certificate_pem is None):
            raise ValueError("certificate_fingerprint and certificate_pem are set together")
        if self.status in CERTIFIED_CREDENTIAL_STATUSES and self.certificate_pem is None:
            raise ValueError(f"a {self.status.value} credential carries its public certificate")
        if self.replaces_credential_id == self.credential_id:
            raise ValueError("a credential cannot replace itself")
        return self
