from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict

from limnopulse_core.domain.provider_audit import ProviderAuditEvent
from limnopulse_core.domain.v2_common import format_utc_timestamp

MAX_PROVIDER_AUDIT_PAGE = 100
DEFAULT_PROVIDER_AUDIT_PAGE = 50


def provider_audit_sort_key(event: ProviderAuditEvent) -> str:
    return f"{format_utc_timestamp(event.occurred_at)}#{event.event_id}"


def require_provider_audit_limit(limit: int) -> int:
    if not 1 <= limit <= MAX_PROVIDER_AUDIT_PAGE:
        raise ValueError(f"limit must be between 1 and {MAX_PROVIDER_AUDIT_PAGE}")
    return limit


class ProviderAuditPage(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    events: tuple[ProviderAuditEvent, ...]
    next_after_sk: str | None


@runtime_checkable
class ProviderAuditReader(Protocol):
    async def list_provider_audit_events(
        self, device_integration_id: str, *, after_sk: str | None, limit: int
    ) -> ProviderAuditPage: ...
