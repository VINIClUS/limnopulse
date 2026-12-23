from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from limnopulse_api.services.cognito_identity import VerifiedEmailReader
from limnopulse_api.services.memberships import MembershipService
from limnopulse_core.auth.models import Principal
from limnopulse_core.core.errors import (
    AuthError,
    IdentityEmailError,
    IdentityServiceUnavailableError,
    NotificationInboxUnavailableError,
)
from limnopulse_core.domain.notification_handoff import notification_subscriber_id

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class NotificationInboxSession:
    application_identifier: str
    token: str = field(repr=False)
    expires_at: datetime


class SubscriberDirectory(Protocol):
    async def open_session(self, subscriber_id: str, email: str | None) -> NotificationInboxSession:
        raise NotImplementedError


class NotificationInboxService:
    def __init__(
        self,
        memberships: MembershipService,
        emails: VerifiedEmailReader,
        directory: SubscriberDirectory,
    ) -> None:
        self.memberships = memberships
        self.emails = emails
        self.directory = directory

    async def open(self, tenant_id: str, principal: Principal) -> NotificationInboxSession | None:
        membership = await self.memberships.read_active_membership(principal.cognito_sub, tenant_id)
        if membership is None:
            return None
        email: str | None
        try:
            email = await self.emails.verify(principal)
        except IdentityEmailError:
            email = None
        except (AuthError, IdentityServiceUnavailableError) as exc:
            _LOGGER.warning(
                "notification session identity check failed: %s (cause: %s)",
                type(exc).__name__,
                type(exc.__cause__).__name__,
            )
            raise NotificationInboxUnavailableError("notification inbox unavailable") from None
        return await self.directory.open_session(
            notification_subscriber_id(tenant_id, principal.cognito_sub), email
        )
