from datetime import timedelta
from enum import StrEnum
from typing import Annotated
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.domain.billing import Instant, ProviderObjectId
from limnopulse_core.domain.v2_common import SafeId

BILLING_AUDIT_RETENTION = timedelta(days=90)
AUDIT_NAME_PATTERN = r"^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*$"
AUDIT_STATE_PATTERN = r"^[a-z0-9_@.-]{1,64}$"

AuditName = Annotated[str, Field(pattern=AUDIT_NAME_PATTERN, max_length=64)]
AuditState = Annotated[str, Field(pattern=AUDIT_STATE_PATTERN)]


class BillingAuditActor(StrEnum):
    USER = "user"
    WORKER = "worker"
    OPERATOR = "operator"


class BillingAuditResource(StrEnum):
    ACCOUNT = "billing_account"
    USAGE_COUNTER = "usage_counter"


class BillingAuditEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: SafeId
    tenant_id: SafeId
    actor_type: BillingAuditActor
    actor_id: SafeId
    action: AuditName
    source: AuditName
    resource_type: BillingAuditResource
    resource_id: SafeId
    before_status: AuditState | None = None
    after_status: AuditState | None = None
    provider_evidence: tuple[ProviderObjectId, ...] = Field(default=(), max_length=20)
    occurred_at: Instant


def new_billing_audit_event_id() -> str:
    return f"audit_{uuid4().hex}"
