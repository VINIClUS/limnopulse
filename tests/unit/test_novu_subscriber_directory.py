import asyncio
import json
import logging
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from limnopulse_api.adapters.novu import NovuSubscriberDirectory, novu_http_client
from limnopulse_api.services.notification_inbox import NotificationInboxSession
from limnopulse_core.core.errors import NotificationInboxUnavailableError

SECRET = "sk_test_very_secret"
APPLICATION = "app_123"
SUBSCRIBER = "sub_" + "a" * 64
EMAIL = "owner@example.com"
TOKEN = "header.payload.signature"
EXPIRES_AT = "2026-12-23T12:15:00.000Z"
ISSUED = {"data": {"token": TOKEN, "expiresAt": EXPIRES_AT}}
SENSITIVE = (EMAIL, SECRET, TOKEN)
Handler = Callable[[httpx.Request], httpx.Response]


async def open_session(
    handler: Handler, *, subscriber_id: str = SUBSCRIBER, email: str | None = EMAIL
) -> NotificationInboxSession:
    async with novu_http_client(httpx.MockTransport(handler)) as client:
        directory = NovuSubscriberDirectory(
            client, secret_key=SECRET, application_identifier=APPLICATION
        )
        return await directory.open_session(subscriber_id, email)


def answer(status_code: int, content: str) -> Handler:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code, headers={"Location": "https://elsewhere.invalid/"}, text=content
        )

    return handler


def failure(error: Exception) -> Handler:
    def handler(_: httpx.Request) -> httpx.Response:
        raise error

    return handler


def assert_neutral(error: NotificationInboxUnavailableError) -> None:
    assert str(error) == "notification inbox unavailable"
    assert error.__cause__ is None
    rendered = repr(error) + "".join(traceback.format_exception(error))
    for value in SENSITIVE:
        assert value not in rendered


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("email", "subscriber"),
    [(EMAIL, {"locale": "pt-BR", "email": EMAIL}), (None, {"locale": "pt-BR"})],
    ids=["with-email", "without-email"],
)
async def test_requests_one_short_lived_subscriber_token(
    email: str | None, subscriber: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(201, json=ISSUED)

    session = await open_session(handler, email=email)

    assert session == NotificationInboxSession(
        APPLICATION, TOKEN, datetime(2026, 12, 23, 12, 15, tzinfo=UTC)
    )
    [request] = requests
    assert request.method == "POST"
    assert str(request.url) == f"https://api.novu.co/v2/subscribers/{SUBSCRIBER}/tokens"
    assert request.headers["Authorization"] == f"ApiKey {SECRET}"
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.content) == {"expiresIn": 900, "subscriber": subscriber}
    for value in SENSITIVE:
        assert value not in repr(session)
        assert value not in caplog.text


@pytest.mark.asyncio
async def test_the_subscriber_id_cannot_change_the_request_path() -> None:
    paths: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.raw_path)
        return httpx.Response(201, json=ISSUED)

    await open_session(handler, subscriber_id="a/b?c#d")

    assert paths == [b"/v2/subscribers/a%2Fb%3Fc%23d/tokens"]


@pytest.mark.asyncio
async def test_client_has_a_timeout_and_never_redirects() -> None:
    async with novu_http_client() as client:
        assert client.timeout == httpx.Timeout(5.0)
        assert client.follow_redirects is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "handler",
    [
        *(
            answer(code, json.dumps(ISSUED) + f" {EMAIL} {SECRET}")
            for code in (302, 400, 401, 422, 429, 500)
        ),
        answer(302, json.dumps(ISSUED)),
        failure(httpx.ConnectTimeout(f"timed out {EMAIL} {SECRET}")),
        failure(httpx.ConnectError(f"refused {EMAIL} {SECRET}")),
        failure(httpx.InvalidURL(f"invalid {EMAIL} {SECRET}")),
    ],
    ids=[
        "302",
        "400",
        "401",
        "422",
        "429",
        "500",
        "302-with-token",
        "timeout",
        "connect",
        "invalid-url",
    ],
)
async def test_provider_failures_are_neutral(
    handler: Handler, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    with pytest.raises(NotificationInboxUnavailableError) as raised:
        await open_session(handler)

    assert_neutral(raised.value)
    for value in SENSITIVE:
        assert value not in caplog.text


def issued(**data: Any) -> str:
    return json.dumps({"data": data})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content",
    [
        "",
        f"{TOKEN} not json",
        json.dumps(ISSUED)[:-1],
        "[" * 100_000,
        json.dumps({"token": TOKEN, "expiresAt": EXPIRES_AT}),
        issued(token=TOKEN),
        issued(expiresAt=EXPIRES_AT),
        issued(token="", expiresAt=EXPIRES_AT),
        issued(token=[TOKEN], expiresAt=EXPIRES_AT),
        issued(token=TOKEN, expiresAt=None),
        issued(token=TOKEN, expiresAt=1798028100),
        issued(token=TOKEN, expiresAt="1798028100"),
        issued(token=TOKEN, expiresAt="2026-12-23T12:15:00"),
        issued(token=TOKEN, expiresAt="2026-13-23T12:15:00Z"),
        issued(token=TOKEN, expiresAt=TOKEN),
        issued(token=TOKEN, expires_at=EXPIRES_AT),
    ],
)
async def test_an_unusable_success_body_is_neutral_and_carries_no_context(
    content: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    with pytest.raises(NotificationInboxUnavailableError) as raised:
        await open_session(answer(201, content))

    assert_neutral(raised.value)
    assert raised.value.__context__ is None
    for value in SENSITIVE:
        assert value not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("expires_at", ["2026-12-23T12:15:00+00:00", "2026-12-23T14:15:00+02:00"])
async def test_an_expiry_with_any_offset_is_the_same_instant(expires_at: str) -> None:
    session = await open_session(answer(201, issued(token=TOKEN, expiresAt=expires_at)))

    assert session.expires_at == datetime(2026, 12, 23, 12, 15, tzinfo=UTC)


JSON_VALUES = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(),
    lambda children: st.lists(children) | st.dictionaries(st.text(), children),
    max_leaves=10,
)
TOKEN_FIELDS = st.fixed_dictionaries(
    {},
    optional={
        "token": JSON_VALUES,
        "expiresAt": JSON_VALUES | st.datetimes().map(lambda moment: f"{moment.isoformat()}Z"),
    },
)


@example(ISSUED)
@given(JSON_VALUES | st.fixed_dictionaries({"data": JSON_VALUES | TOKEN_FIELDS}))
def test_any_json_body_yields_a_session_or_the_neutral_error(body: object) -> None:
    try:
        session = asyncio.run(open_session(answer(201, json.dumps(body))))
    except NotificationInboxUnavailableError as error:
        assert_neutral(error)
        assert error.__context__ is None
    else:
        assert session.token
        assert session.expires_at.utcoffset() is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("handler", "diagnostic"),
    [
        (answer(422, f"{EMAIL} {SECRET} {TOKEN}"), "422"),
        (answer(201, f"{EMAIL} {SECRET} {TOKEN}"), "201"),
        (failure(httpx.ConnectTimeout(f"{EMAIL} {SECRET}")), "ConnectTimeout"),
    ],
    ids=["status", "unusable-body", "transport"],
)
async def test_a_failure_logs_only_its_status_or_class(
    handler: Handler, diagnostic: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    with pytest.raises(NotificationInboxUnavailableError):
        await open_session(handler)

    [record] = [entry for entry in caplog.records if entry.name == "limnopulse_api.adapters.novu"]
    assert record.levelno == logging.WARNING
    assert record.exc_info is None
    assert diagnostic in record.getMessage()
    for value in (*SENSITIVE, SUBSCRIBER, APPLICATION):
        assert value not in caplog.text


@pytest.mark.asyncio
async def test_a_slow_provider_is_cut_at_the_total_deadline(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("limnopulse_api.adapters.novu.REQUEST_TIMEOUT_SECONDS", 0.05)

    async def handler(_: httpx.Request) -> httpx.Response:
        await asyncio.sleep(30)
        return httpx.Response(201, json=ISSUED)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        directory = NovuSubscriberDirectory(
            client, secret_key=SECRET, application_identifier=APPLICATION
        )
        with pytest.raises(NotificationInboxUnavailableError) as raised:
            await asyncio.wait_for(directory.open_session(SUBSCRIBER, EMAIL), 5)

    assert_neutral(raised.value)
    assert "TimeoutError" in caplog.text
