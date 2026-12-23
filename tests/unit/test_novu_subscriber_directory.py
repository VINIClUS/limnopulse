import asyncio
import hashlib
import hmac
import json
import logging
import re
from collections.abc import Callable

import httpx
import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_api.adapters.novu import NovuSubscriberDirectory, novu_http_client
from limnopulse_api.services.notification_inbox import NotificationInboxSession
from limnopulse_core.core.errors import NotificationInboxUnavailableError

SECRET = "sk_test_very_secret"
APPLICATION = "app_123"
SUBSCRIBER = "sub_" + "a" * 64
EMAIL = "owner@example.com"
DIGEST = hmac.new(SECRET.encode(), SUBSCRIBER.encode(), hashlib.sha256).hexdigest()
SENSITIVE = (EMAIL, SECRET, DIGEST)
Handler = Callable[[httpx.Request], httpx.Response]


async def open_session(
    handler: Handler,
    *,
    subscriber_id: str = SUBSCRIBER,
    email: str | None = EMAIL,
    secret_key: str = SECRET,
) -> NotificationInboxSession:
    async with novu_http_client(httpx.MockTransport(handler)) as client:
        directory = NovuSubscriberDirectory(
            client, secret_key=secret_key, application_identifier=APPLICATION
        )
        return await directory.open_session(subscriber_id, email)


def created(_: httpx.Request) -> httpx.Response:
    return httpx.Response(201, json={})


@pytest.mark.asyncio
@pytest.mark.parametrize("email", [EMAIL, None])
async def test_upserts_the_subscriber_and_signs_its_id(email: str | None) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(201, json={})

    session = await open_session(handler, email=email)

    assert session == NotificationInboxSession(APPLICATION, SUBSCRIBER, DIGEST)
    [request] = requests
    assert request.method == "POST"
    assert str(request.url) == "https://api.novu.co/v2/subscribers"
    assert request.headers["Authorization"] == f"ApiKey {SECRET}"
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.content) == {"subscriberId": SUBSCRIBER, "email": email}
    assert DIGEST not in repr(session)


@pytest.mark.asyncio
async def test_client_has_a_timeout_and_never_redirects() -> None:
    async with novu_http_client() as client:
        assert client.timeout == httpx.Timeout(5.0)
        assert client.follow_redirects is False


def status(code: int) -> Handler:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            code,
            headers={"Location": "https://elsewhere.invalid/"},
            text=f"{EMAIL} {SECRET} {DIGEST}",
        )

    return handler


def failure(error: Exception) -> Handler:
    def handler(_: httpx.Request) -> httpx.Response:
        raise error

    return handler


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "handler",
    [
        *(status(code) for code in (302, 400, 401, 422, 429, 500)),
        failure(httpx.ConnectTimeout(f"timed out {EMAIL} {SECRET}")),
        failure(httpx.ConnectError(f"refused {EMAIL} {SECRET}")),
        failure(httpx.InvalidURL(f"invalid {EMAIL} {SECRET}")),
    ],
    ids=["302", "400", "401", "422", "429", "500", "timeout", "connect", "invalid-url"],
)
async def test_provider_failures_are_neutral(
    handler: Handler, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    with pytest.raises(NotificationInboxUnavailableError) as raised:
        await open_session(handler)

    assert str(raised.value) == "notification inbox unavailable"
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ or raised.value.__context__ is None
    for value in SENSITIVE:
        assert value not in repr(raised.value)
        assert value not in caplog.text


@given(
    secret_key=st.text(st.characters(min_codepoint=33, max_codepoint=126), min_size=1),
    subscriber_id=st.text(st.characters(codec="utf-8"), min_size=1),
)
def test_hash_is_the_deterministic_hex_hmac_of_the_subscriber_id(
    secret_key: str, subscriber_id: str
) -> None:
    async def digest() -> str:
        session = await open_session(created, subscriber_id=subscriber_id, secret_key=secret_key)
        return session.subscriber_hash

    first = asyncio.run(digest())

    assert re.fullmatch(r"[0-9a-f]{64}", first)
    assert first == asyncio.run(digest())
    assert first == hmac.digest(secret_key.encode(), subscriber_id.encode(), "sha256").hex()
