import asyncio
import logging
from urllib.parse import quote

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, field_validator

from limnopulse_api.services.notification_inbox import NotificationInboxSession
from limnopulse_core.core.errors import NotificationInboxUnavailableError

SUBSCRIBERS_URL = "https://api.novu.co/v2/subscribers"
REQUEST_TIMEOUT_SECONDS = 5.0
TOKEN_TTL_SECONDS = 900
SUBSCRIBER_LOCALE = "pt-BR"
_LOGGER = logging.getLogger(__name__)


class _SubscriberToken(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True)

    token: str = Field(min_length=1, repr=False)
    expires_at: AwareDatetime = Field(alias="expiresAt", strict=False)

    @field_validator("expires_at", mode="before")
    @classmethod
    def require_iso_8601(cls, value: object) -> object:
        if isinstance(value, str) and "T" in value:
            return value
        raise ValueError("expiresAt must be an ISO-8601 timestamp")


class _SubscriberTokenEnvelope(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True)

    data: _SubscriberToken


def _parse_token(content: bytes) -> _SubscriberToken | None:
    try:
        return _SubscriberTokenEnvelope.model_validate_json(content).data
    except ValidationError:
        return None


def novu_http_client(transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return httpx.AsyncClient(
        transport=transport, timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=False
    )


class NovuSubscriberDirectory:
    def __init__(
        self, client: httpx.AsyncClient, *, secret_key: str, application_identifier: str
    ) -> None:
        self._client = client
        self._secret_key = secret_key
        self._application_identifier = application_identifier

    async def open_session(self, subscriber_id: str, email: str | None) -> NotificationInboxSession:
        subscriber: dict[str, str] = {"locale": SUBSCRIBER_LOCALE}
        if email is not None:
            subscriber["email"] = email
        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                response = await self._client.post(
                    f"{SUBSCRIBERS_URL}/{quote(subscriber_id, safe='')}/tokens",
                    headers={"Authorization": f"ApiKey {self._secret_key}"},
                    json={"expiresIn": TOKEN_TTL_SECONDS, "subscriber": subscriber},
                    follow_redirects=False,
                )
        except (httpx.HTTPError, httpx.InvalidURL, TimeoutError) as exc:
            _LOGGER.warning("subscriber token request failed: %s", type(exc).__name__)
            raise NotificationInboxUnavailableError("notification inbox unavailable") from None
        issued = _parse_token(response.content) if response.is_success else None
        if issued is None:
            _LOGGER.warning("subscriber token response unusable: HTTP %d", response.status_code)
            raise NotificationInboxUnavailableError("notification inbox unavailable")
        return NotificationInboxSession(
            application_identifier=self._application_identifier,
            token=issued.token,
            expires_at=issued.expires_at,
        )
