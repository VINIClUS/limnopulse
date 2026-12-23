import logging
from datetime import UTC, datetime

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from limnopulse_api.adapters.novu import NovuSubscriberDirectory, novu_http_client
from limnopulse_api.api.v2.router import build_v2_router
from limnopulse_api.auth.dev import DevAuthProvider
from limnopulse_api.services.memberships import MembershipService
from limnopulse_api.services.notification_inbox import NotificationInboxSession
from limnopulse_core.auth.models import Principal
from limnopulse_core.core.errors import AuthError, NotificationInboxUnavailableError
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from limnopulse_core.domain.roles import TenantRole

NOW = datetime(2026, 12, 23, tzinfo=UTC)
HEADERS = {"X-Dev-User-Sub": "user_1"}


def path(tenant_id: str) -> str:
    return f"/tenants/{tenant_id}/me/notification-session"


class ActiveCache:
    async def get_json(self, key: str) -> object:
        return [membership("tnt_a", "user_1").model_dump(mode="json")]

    async def set_json(self, key: str, value: object, ttl_seconds: int) -> None:
        raise AssertionError("a cache hit is not rewritten")

    async def delete(self, key: str) -> None:
        raise AssertionError("the cache is not invalidated")


def membership(tenant_id: str, cognito_sub: str) -> Membership:
    return Membership(
        tenant_id=tenant_id,
        cognito_sub=cognito_sub,
        role=TenantRole.VIEWER,
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


class FakeRepository:
    def __init__(self, tenants: frozenset[str] = frozenset({"tnt_a", "tnt_b"})) -> None:
        self.tenants = tenants
        self.reads: list[bool] = []

    async def get_membership(
        self, cognito_sub: str, tenant_id: str, *, consistent: bool = False
    ) -> Membership | None:
        self.reads.append(consistent)
        if tenant_id not in self.tenants:
            return None
        return membership(tenant_id, cognito_sub)


class FakeEmails:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = 0

    async def verify(self, principal: Principal) -> str:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return "owner@example.com"


class FakeDirectory:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = 0

    async def open_session(self, subscriber_id: str, email: str | None) -> NotificationInboxSession:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return NotificationInboxSession("app_123", "header.payload.signature", NOW)


def build_app(emails: FakeEmails, directory: FakeDirectory | None) -> FastAPI:
    app = FastAPI()
    app.include_router(build_v2_router())
    app.state.auth_provider = DevAuthProvider()
    app.state.membership_service = MembershipService(FakeRepository(), None, 120)
    app.state.cognito_identity_verifier = emails
    if directory is not None:
        app.state.subscriber_directory = directory
    return app


def client_for(
    emails: FakeEmails | None = None, directory: FakeDirectory | None = None
) -> TestClient:
    return TestClient(build_app(emails or FakeEmails(), directory or FakeDirectory()))


def test_returns_only_the_token_session_uncacheable() -> None:
    response = client_for().post(path("tnt_a"), headers=HEADERS)

    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json() == {
        "application_identifier": "app_123",
        "token": "header.payload.signature",
        "expires_at": "2026-12-23T00:00:00.000000Z",
    }


def test_the_provider_is_asked_for_the_subscriber_of_each_tenant() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(
            201, json={"data": {"token": "jwt", "expiresAt": "2026-12-23T00:15:00.000Z"}}
        )

    app = build_app(FakeEmails(), None)
    app.state.subscriber_directory = NovuSubscriberDirectory(
        novu_http_client(httpx.MockTransport(handler)),
        secret_key="sk_test_very_secret",
        application_identifier="app_123",
    )
    client = TestClient(app)

    for tenant_id in ("tnt_a", "tnt_b"):
        assert client.post(path(tenant_id), headers=HEADERS).status_code == 200

    expected = [
        f"/v2/subscribers/{notification_subscriber_id(tenant_id, 'user_1')}/tokens"
        for tenant_id in ("tnt_a", "tnt_b")
    ]
    assert paths == expected
    assert len(set(paths)) == 2


@pytest.mark.parametrize("status_code", [200, 500])
def test_an_unusable_provider_answer_never_leaks_its_token(
    status_code: int, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json={"data": {"token": "leaked.jwt.value"}})

    directory = NovuSubscriberDirectory(
        novu_http_client(httpx.MockTransport(handler)),
        secret_key="sk_test_very_secret",
        application_identifier="app_123",
    )
    app = build_app(FakeEmails(), None)
    app.state.subscriber_directory = directory

    response = TestClient(app).post(path("tnt_a"), headers=HEADERS)

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}
    for value in ("leaked.jwt.value", "sk_test_very_secret", "owner@example.com"):
        assert value not in caplog.text


def test_unauthenticated_is_401_even_when_the_inbox_is_not_configured() -> None:
    client = TestClient(build_app(FakeEmails(), None))

    assert client.post(path("tnt_a")).status_code == 401


def test_non_member_is_403() -> None:
    response = client_for().post(path("tnt_other"), headers=HEADERS)

    assert response.status_code == 403
    assert response.json() == {"detail": "tenant access denied"}


def test_a_revoked_member_still_cached_as_active_is_403_without_side_effects() -> None:
    emails, directory = FakeEmails(), FakeDirectory()
    app = build_app(emails, directory)
    repository = FakeRepository(frozenset())
    app.state.membership_service = MembershipService(repository, ActiveCache(), 120)

    response = TestClient(app).post(path("tnt_a"), headers=HEADERS)

    assert response.status_code == 403
    assert response.json() == {"detail": "tenant access denied"}
    assert repository.reads == [True]
    assert (emails.calls, directory.calls) == (0, 0)


@pytest.mark.parametrize(
    "client",
    [
        client_for(directory=FakeDirectory(NotificationInboxUnavailableError("down"))),
        client_for(emails=FakeEmails(AuthError("token rejected"))),
        TestClient(build_app(FakeEmails(), None)),
    ],
    ids=["provider-failure", "identity-auth-error", "not-configured"],
)
def test_dependency_failures_are_503_and_never_401(client: TestClient) -> None:
    response = client.post(path("tnt_a"), headers=HEADERS)

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}
