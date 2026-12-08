from datetime import datetime
from enum import StrEnum
from typing import Annotated
from uuid import uuid4

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from limnopulse_core.domain.provider_details import ProviderDetails
from limnopulse_core.domain.telemetry_v2 import IntegrationId, canonical_id_validator
from limnopulse_core.domain.v2_common import DeviceId, SafeId, require_utc

PROVIDER_AUDIT_EVENT_ID_PREFIX = "audit"

ProviderAuditEventId = Annotated[str, canonical_id_validator(PROVIDER_AUDIT_EVENT_ID_PREFIX)]


def _utc(value: datetime) -> datetime:
    return require_utc(value, "timestamp")


UtcDatetime = Annotated[datetime, AfterValidator(_utc)]


class ProviderAuditAction(StrEnum):
    CREDENTIAL_LINKED = "credential_linked"
    CREDENTIAL_ACTIVATED = "credential_activated"
    CREDENTIAL_ROTATED = "credential_rotated"
    CREDENTIAL_REVOKED = "credential_revoked"
    DEVICE_PROVISIONED = "device_provisioned"
    DEVICE_DECOMMISSIONED = "device_decommissioned"


class ProviderAuditActorKind(StrEnum):
    USER = "user"
    WORKER = "worker"


class ProviderAuditOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class ProviderAuditActor(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: ProviderAuditActorKind
    id: SafeId


class ProviderAuditEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: ProviderAuditEventId
    action: ProviderAuditAction
    actor: ProviderAuditActor
    tenant_id: SafeId
    device_id: DeviceId
    device_integration_id: IntegrationId
    outcome: ProviderAuditOutcome
    occurred_at: UtcDatetime
    provider_evidence: ProviderDetails = Field(default_factory=dict, validate_default=True)


def new_provider_audit_event_id() -> str:
    return f"{PROVIDER_AUDIT_EVENT_ID_PREFIX}_{uuid4().hex}"
