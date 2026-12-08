from typing import Protocol

from limnopulse_api.domain.notification_preferences import (
    EmailDeliverabilityRecord,
    NotificationPreference,
)
from limnopulse_api.domain.telegram import TelegramEligibilityFence
from limnopulse_core.domain.audit import AuditContext


class NotificationPreferenceRepository(Protocol):
    async def get(
        self,
        tenant_id: str,
        cognito_sub: str,
    ) -> NotificationPreference | None:
        raise NotImplementedError

    async def get_email_deliverability(
        self,
        address: str,
    ) -> EmailDeliverabilityRecord | None:
        raise NotImplementedError

    async def save(
        self,
        preference: NotificationPreference,
        expected_version: int | None,
        audit: AuditContext,
        *,
        previous: NotificationPreference | None,
        telegram_fence: TelegramEligibilityFence | None = None,
    ) -> NotificationPreference:
        raise NotImplementedError
