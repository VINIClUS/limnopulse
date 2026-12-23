import hmac
from hashlib import sha256

import httpx

from limnopulse_api.services.notification_inbox import NotificationInboxSession
from limnopulse_core.core.errors import NotificationInboxUnavailableError

SUBSCRIBERS_URL = "https://api.novu.co/v2/subscribers"
REQUEST_TIMEOUT_SECONDS = 5.0


def novu_http_client(transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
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
        try:
            response = await self._client.post(
                SUBSCRIBERS_URL,
                headers={"Authorization": f"ApiKey {self._secret_key}"},
                json={"subscriberId": subscriber_id, "email": email},
                follow_redirects=False,
            )
        except (httpx.HTTPError, httpx.InvalidURL):
            raise NotificationInboxUnavailableError("notification inbox unavailable") from None
        if not response.is_success:
            raise NotificationInboxUnavailableError("notification inbox unavailable")
        return NotificationInboxSession(
            application_identifier=self._application_identifier,
            subscriber_id=subscriber_id,
            subscriber_hash=hmac.new(
                self._secret_key.encode(), subscriber_id.encode(), sha256
            ).hexdigest(),
        )
