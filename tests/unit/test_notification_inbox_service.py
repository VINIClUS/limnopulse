import logging
from datetime import UTC, datetime
from typing import Any

import pytest

from limnopulse_api.adapters.dynamodb import DynamoDomainRepository
from limnopulse_api.services.memberships import MembershipService
from limnopulse_api.services.notification_inbox import (
    NotificationInboxService,
    NotificationInboxSession,
)
from limnopulse_core.auth.models import Principal
from limnopulse_core.core.errors import (
    AuthError,
    IdentityEmailError,
    IdentityServiceUnavailableError,
    NotificationInboxUnavailableError,
)
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from limnopulse_core.domain.roles import TenantRole

NOW = datetime(2026, 12, 23, tzinfo=UTC)
SESSION = NotificationInboxSession("app", "jwt", NOW)
PRINCIPAL = Principal(cognito_sub="user_1")


def membership(status: str = "active") -> Membership:
    return Membership(
        tenant_id="tnt_1",
        cognito_sub="user_1",
        role=TenantRole.OWNER,
        status=status,
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


class FakeRepository:
    def __init__(self, stored: Membership | None) -> None:
        self.stored = stored
        self.reads: list[tuple[str, str, bool]] = []

    async def get_membership(
        self, cognito_sub: str, tenant_id: str, *, consistent: bool = False
    ) -> Membership | None:
        self.reads.append((cognito_sub, tenant_id, consistent))
        return self.stored


class ActiveCache:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get_json(self, key: str) -> object:
        self.calls.append("get")
        return [membership().model_dump(mode="json")]

    async def set_json(self, key: str, value: object, ttl_seconds: int) -> None:
        self.calls.append("set")

    async def delete(self, key: str) -> None:
        self.calls.append("delete")


class FakeEmails:
    def __init__(self, outcome: str | Exception = "owner@example.com") -> None:
        self.outcome = outcome
        self.calls = 0

    async def verify(self, principal: Principal) -> str:
        self.calls += 1
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


class FakeDirectory:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None]] = []

    async def open_session(self, subscriber_id: str, email: str | None) -> NotificationInboxSession:
        self.calls.append((subscriber_id, email))
        return SESSION


def inbox(
    repository: FakeRepository,
    emails: FakeEmails,
    directory: FakeDirectory,
    cache: ActiveCache | None = None,
) -> NotificationInboxService:
    return NotificationInboxService(MembershipService(repository, cache, 120), emails, directory)


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [None, membership("revoked")], ids=["missing", "revoked"])
async def test_a_cached_membership_never_opens_the_inbox(stored: Membership | None) -> None:
    repository, cache = FakeRepository(stored), ActiveCache()
    emails, directory = FakeEmails(), FakeDirectory()

    session = await inbox(repository, emails, directory, cache).open("tnt_1", PRINCIPAL)

    assert session is None
    assert repository.reads == [("user_1", "tnt_1", True)]
    assert (cache.calls, emails.calls, directory.calls) == ([], 0, [])


@pytest.mark.asyncio
async def test_opens_the_tenant_scoped_subscriber_with_the_verified_email() -> None:
    repository, directory = FakeRepository(membership()), FakeDirectory()

    session = await inbox(repository, FakeEmails(), directory).open("tnt_1", PRINCIPAL)

    subscriber_id = notification_subscriber_id("tnt_1", "user_1")
    assert session == SESSION
    assert directory.calls == [(subscriber_id, "owner@example.com")]
    assert repository.reads == [("user_1", "tnt_1", True)]


@pytest.mark.asyncio
async def test_each_tenant_opens_its_own_subscriber() -> None:
    directory = FakeDirectory()
    service = inbox(FakeRepository(membership()), FakeEmails(), directory)

    await service.open("tnt_1", PRINCIPAL)
    await service.open("tnt_2", PRINCIPAL)

    assert [subscriber_id for subscriber_id, _ in directory.calls] == [
        notification_subscriber_id("tnt_1", "user_1"),
        notification_subscriber_id("tnt_2", "user_1"),
    ]
    assert len({subscriber_id for subscriber_id, _ in directory.calls}) == 2


@pytest.mark.asyncio
async def test_opens_without_an_address_when_there_is_no_verified_email() -> None:
    directory = FakeDirectory()
    emails = FakeEmails(IdentityEmailError("a verified email address is required"))

    session = await inbox(FakeRepository(membership()), emails, directory).open("tnt_1", PRINCIPAL)

    assert session is not None
    assert directory.calls == [(notification_subscriber_id("tnt_1", "user_1"), None)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [AuthError("token"), IdentityServiceUnavailableError("down")], ids=["auth", "outage"]
)
async def test_identity_failures_make_the_inbox_unavailable(error: Exception) -> None:
    directory = FakeDirectory()

    with pytest.raises(NotificationInboxUnavailableError) as raised:
        await inbox(FakeRepository(membership()), FakeEmails(error), directory).open(
            "tnt_1", PRINCIPAL
        )

    assert raised.value.__cause__ is None
    assert directory.calls == []


class RecordingClient:
    def __init__(self) -> None:
        self.reads: list[dict[str, Any]] = []

    def get_item(self, **kwargs: Any) -> dict[str, Any]:
        self.reads.append(kwargs)
        return {}


@pytest.mark.asyncio
async def test_only_the_uncached_read_asks_dynamodb_for_consistency() -> None:
    client = RecordingClient()
    service = MembershipService(DynamoDomainRepository("Domain", client), None, 120)

    await service.read_active_membership("user_1", "tnt_1")
    await service.get_active_membership("user_1", "tnt_1")

    assert [read["ConsistentRead"] for read in client.reads] == [True, False]


@pytest.mark.asyncio
async def test_an_identity_failure_logs_only_the_error_classes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = IdentityServiceUnavailableError("owner@example.com secret-token")
    error.__cause__ = TimeoutError("owner@example.com secret-token")

    with pytest.raises(NotificationInboxUnavailableError):
        await inbox(FakeRepository(membership()), FakeEmails(error), FakeDirectory()).open(
            "tnt_1", PRINCIPAL
        )

    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.exc_info is None
    assert "IdentityServiceUnavailableError" in record.getMessage()
    assert "TimeoutError" in record.getMessage()
    for value in ("owner@example.com", "secret-token", "user_1", "tnt_1"):
        assert value not in caplog.text
