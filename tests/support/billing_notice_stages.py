from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Protocol

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import BillingAccount
from limnopulse_core.domain.billing_notices import (
    BillingNoticeIntent,
    DueNotice,
    NoticeStep,
    due_notice,
)
from limnopulse_core.domain.notification_handoff import fixed_instant
from limnopulse_workers.billing_notice_outbox import (
    REACHED_STATES,
    SETTLED_STATES,
    DynamoBillingNoticeOutbox,
)
from limnopulse_workers.services.billing_notices import (
    NoticeHandoff,
    NoticeOutbox,
    StoredIntent,
)
from tests.support.billing_dynamo_subject import DynamoBillingStore

GIVE_UP_AFTER = timedelta(hours=2)


class NoticeStage(Protocol):
    @property
    def outbox(self) -> NoticeOutbox: ...

    def set_account_version(self, tenant_id: str, version: int) -> None: ...

    def set_member(self, tenant_id: str, recipient: str, status: str) -> None: ...

    def expand(
        self, intent: BillingNoticeIntent, recipients: tuple[str, ...], *, done: bool = True
    ) -> None: ...

    def set_delivery(
        self,
        intent: BillingNoticeIntent,
        recipient: str,
        state: str,
        accepted_at: datetime | None = None,
    ) -> None: ...


@dataclass
class InMemoryNoticeOutbox:
    versions: dict[str, int] = field(default_factory=dict)
    members: dict[tuple[str, str], str] = field(default_factory=dict)
    intents: dict[str, StoredIntent] = field(default_factory=dict)
    deliveries: dict[str, dict[str, tuple[str, datetime | None]]] = field(default_factory=dict)
    writes: int = 0

    @property
    def outbox(self) -> NoticeOutbox:
        return self

    def set_account_version(self, tenant_id: str, version: int) -> None:
        self.versions[tenant_id] = version

    def set_member(self, tenant_id: str, recipient: str, status: str) -> None:
        self.members[tenant_id, recipient] = status

    def expand(
        self, intent: BillingNoticeIntent, recipients: tuple[str, ...], *, done: bool = True
    ) -> None:
        rows = self.deliveries.setdefault(intent.outbox_id, {})
        rows.update({recipient: ("pending", None) for recipient in recipients})
        stored = self.intents[intent.outbox_id]
        self.intents[intent.outbox_id] = replace(stored, expanded=done)

    def set_delivery(
        self,
        intent: BillingNoticeIntent,
        recipient: str,
        state: str,
        accepted_at: datetime | None = None,
    ) -> None:
        self.deliveries[intent.outbox_id][recipient] = (state, accepted_at)

    async def list_intents(self, tenant_id: str) -> tuple[StoredIntent, ...]:
        return tuple(
            found for found in self.intents.values() if found.intent.tenant_id == tenant_id
        )

    async def read_handoff(self, stored: StoredIntent) -> NoticeHandoff:
        rows = self.deliveries.get(stored.intent.outbox_id, {}).values()
        accepted = [at for state, at in rows if state in REACHED_STATES and at is not None]
        return NoticeHandoff(
            accepted_at=max(accepted, default=None),
            settled=stored.expanded and all(state in SETTLED_STATES for state, _ in rows),
        )

    async def has_active_member(self, tenant_id: str) -> bool:
        return any(
            owner == tenant_id and status == "active"
            for (owner, _), status in self.members.items()
        )

    async def write_intent(self, intent: BillingNoticeIntent, *, account_version: int) -> bool:
        if self.versions.get(intent.tenant_id) != account_version:
            raise ConflictError("the billing account changed before its notice")
        if intent.outbox_id in self.intents:
            return False
        self.writes += 1
        self.intents[intent.outbox_id] = StoredIntent(intent, expanded=False)
        return True

    async def cancel_intent(
        self, intent: BillingNoticeIntent, at: datetime, *, account_version: int
    ) -> None:
        if self.versions.get(intent.tenant_id) != account_version:
            raise ConflictError("the billing account changed before the withdrawal")
        self.writes += 1
        stored = self.intents[intent.outbox_id]
        cancelled = stored.intent.model_copy(update={"cancelled_at": at})
        self.intents[intent.outbox_id] = replace(stored, intent=cancelled)


class DynamoNoticeStage:
    def __init__(self, store: DynamoBillingStore) -> None:
        self._store = store
        self.outbox = DynamoBillingNoticeOutbox(store.table_name, store.client)

    def _put(self, row: dict[str, Any]) -> None:
        self._store.transact_write_sync([{"Put": self._store.put_request(row)}])

    def set_account_version(self, tenant_id: str, version: int) -> None:
        self._put({**BillingKeyBuilder().account(tenant_id), "version": version})

    def set_member(self, tenant_id: str, recipient: str, status: str) -> None:
        self._put(
            {
                "PK": f"TENANT#{tenant_id}",
                "SK": f"MEMBER#{recipient}",
                "entity_type": "tenant_member",
                "status": status,
            }
        )

    def expand(
        self, intent: BillingNoticeIntent, recipients: tuple[str, ...], *, done: bool = True
    ) -> None:
        for recipient in recipients:
            self.set_delivery(intent, recipient, "pending")
        key = {
            "PK": f"TENANT#{intent.tenant_id}",
            "SK": f"NOTIFICATION_OUTBOX#{intent.outbox_id}",
        }
        row = self._store.get_item_sync(key, consistent=True)
        assert row is not None
        self._put({**row, "expansion_status": "expanded" if done else "pending"})

    def set_delivery(
        self,
        intent: BillingNoticeIntent,
        recipient: str,
        state: str,
        accepted_at: datetime | None = None,
    ) -> None:
        accepted = {} if accepted_at is None else {"accepted_at": fixed_instant(accepted_at)}
        self._put(
            {
                "PK": f"NOTIFICATION_OUTBOX#{intent.outbox_id}",
                "SK": f"DELIVERY#del_{recipient}",
                "entity_type": "notification_delivery",
                "state": state,
                **accepted,
            }
        )


@dataclass
class RelayModel:
    stage: InMemoryNoticeOutbox
    down_until: datetime | None = None
    sent: list[tuple[datetime, BillingNoticeIntent, str]] = field(default_factory=list)

    def run(self, at: datetime) -> None:
        for stored in list(self.stage.intents.values()):
            intent = stored.intent
            if not stored.expanded:
                active = tuple(
                    recipient
                    for (tenant, recipient), status in self.stage.members.items()
                    if tenant == intent.tenant_id and status == "active"
                )
                self.stage.expand(intent, active)
            for recipient, (state, _) in list(self.stage.deliveries[intent.outbox_id].items()):
                if state != "pending":
                    continue
                if not intent.may_be_sent(at):
                    self.stage.set_delivery(intent, recipient, "cancelled")
                elif self.down_until is None or at >= self.down_until:
                    self.sent.append((at, intent, recipient))
                    self.stage.set_delivery(intent, recipient, "accepted", at)
                elif at - intent.created_at >= GIVE_UP_AFTER:
                    self.stage.set_delivery(intent, recipient, "failed")


@dataclass
class IssuingNotices:
    issued: list[tuple[str, DueNotice]] = field(default_factory=list)
    accepts: bool = True
    clock: Callable[[], datetime] | None = None

    async def withdraw(self, account: BillingAccount, at: datetime) -> None:
        return None

    async def announce(
        self, account: BillingAccount, at: datetime, *, facts_are_current: bool
    ) -> datetime | None:
        notice = due_notice(account.facts, at) if facts_are_current else None
        if (
            notice is None
            or notice.step is not NoticeStep.STOP_DUE
            or account.facts.notice_at is not None
            or not self.accepts
        ):
            return None
        self.issued.append((account.tenant_id, notice))
        return at if self.clock is None else self.clock()
