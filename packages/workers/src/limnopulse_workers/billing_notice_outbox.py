from collections.abc import Mapping
from datetime import datetime
from typing import Any

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoConditionalConflict,
    DynamoV2RepositoryBase,
)
from limnopulse_core.adapters.transaction_retry import commit_transaction
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing_notices import (
    BILLING_NOTICE_KIND,
    BILLING_OUTBOX_PREFIX,
    BillingNoticeIntent,
    NoticeStep,
)
from limnopulse_core.domain.notification_handoff import (
    RELAY_INTENT,
    RELAY_SCHEMA_VERSION,
    fixed_instant,
    parse_fixed_instant,
    relay_index_key,
)
from limnopulse_workers.services.billing_notices import NoticeHandoff, StoredIntent

OUTBOX_PREFIX = "NOTIFICATION_OUTBOX#"
DELIVERY_PREFIX = "DELIVERY#"
MEMBER_PREFIX = "MEMBER#"
REACHED_STATES = frozenset({"accepted", "confirmed"})
SETTLED_STATES = frozenset({"confirmed", "failed", "cancelled", "unknown"})

_KEYS = BillingKeyBuilder()


def _intent_key(intent: BillingNoticeIntent) -> dict[str, str]:
    return {
        "PK": _KEYS.tenant_partition(intent.tenant_id),
        "SK": f"{OUTBOX_PREFIX}{intent.outbox_id}",
    }


def intent_to_item(intent: BillingNoticeIntent) -> dict[str, Any]:
    if intent.cancelled_at is not None:
        raise ValueError("a new notice is not cancelled")
    created_at = fixed_instant(intent.created_at)
    relay = relay_index_key(RELAY_INTENT, intent.tenant_id, intent.outbox_id, intent.created_at)
    return {
        **_intent_key(intent),
        "entity_type": "notification_outbox",
        "outbox_id": intent.outbox_id,
        "tenant_id": intent.tenant_id,
        "kind": BILLING_NOTICE_KIND,
        "status": "ready",
        "billing_step": intent.step.value,
        "billing_caused_at": fixed_instant(intent.caused_at),
        "billing_round": intent.round,
        "billing_effective_at": fixed_instant(intent.effective_at),
        "billing_send_until": fixed_instant(intent.send_until),
        "created_at": created_at,
        "relay_schema_version": RELAY_SCHEMA_VERSION,
        "expansion_status": "pending",
        "available_at": created_at,
        "relay_work_kind": RELAY_INTENT,
        "relay_gsi_pk": relay.partition_key,
        "relay_gsi_sk": relay.sort_key,
    }


def intent_from_item(item: Mapping[str, Any]) -> BillingNoticeIntent:
    cancelled_at = item.get("cancelled_at")
    intent = BillingNoticeIntent(
        tenant_id=item["tenant_id"],
        step=NoticeStep(item["billing_step"]),
        caused_at=parse_fixed_instant(item["billing_caused_at"]),
        round=item["billing_round"],
        effective_at=parse_fixed_instant(item["billing_effective_at"]),
        send_until=parse_fixed_instant(item["billing_send_until"]),
        created_at=parse_fixed_instant(item["created_at"]),
        cancelled_at=None if cancelled_at is None else parse_fixed_instant(cancelled_at),
    )
    if intent.outbox_id != item["outbox_id"]:
        raise ValueError("the stored notice does not match its identity")
    return intent


class DynamoBillingNoticeOutbox(DynamoV2RepositoryBase):
    async def list_intents(self, tenant_id: str) -> tuple[StoredIntent, ...]:
        rows = await self.query_prefix(
            _KEYS.tenant_partition(tenant_id),
            f"{OUTBOX_PREFIX}{BILLING_OUTBOX_PREFIX}",
            consistent=True,
        )
        return tuple(
            StoredIntent(intent_from_item(row), row["expansion_status"] == "expanded")
            for row in rows
        )

    async def read_handoff(self, stored: StoredIntent) -> NoticeHandoff:
        rows = await self.query_prefix(
            f"{OUTBOX_PREFIX}{stored.intent.outbox_id}", DELIVERY_PREFIX, consistent=True
        )
        accepted = [
            parse_fixed_instant(row["accepted_at"])
            for row in rows
            if row["state"] in REACHED_STATES
        ]
        return NoticeHandoff(
            accepted_at=max(accepted, default=None),
            settled=stored.expanded and all(row["state"] in SETTLED_STATES for row in rows),
        )

    async def has_active_member(self, tenant_id: str) -> bool:
        rows = await self.query_prefix(
            _KEYS.tenant_partition(tenant_id), MEMBER_PREFIX, consistent=True
        )
        return any(row.get("status") == "active" for row in rows)

    async def write_intent(self, intent: BillingNoticeIntent, *, account_version: int) -> bool:
        actions = [
            {
                "ConditionCheck": self.version_check_request(
                    _KEYS.account(intent.tenant_id), account_version
                )
            },
            {"Put": self.put_new_request(intent_to_item(intent))},
        ]
        try:
            await commit_transaction(lambda: self.transact_write(actions))
        except DynamoConditionalConflict as conflict:
            if 0 in conflict.failed_indexes:
                raise ConflictError("the billing account changed before its notice") from conflict
            return False
        return True

    async def cancel_intent(
        self, intent: BillingNoticeIntent, at: datetime, *, account_version: int
    ) -> None:
        actions = [
            {
                "ConditionCheck": self.version_check_request(
                    _KEYS.account(intent.tenant_id), account_version
                )
            },
            {
                "Update": self.update_request(
                    _intent_key(intent),
                    update_expression="SET #cancelled_at = :cancelled_at",
                    condition="attribute_exists(PK)",
                    names={"#cancelled_at": "cancelled_at"},
                    values={":cancelled_at": fixed_instant(at)},
                )
            },
        ]
        try:
            await commit_transaction(lambda: self.transact_write(actions))
        except DynamoConditionalConflict as conflict:
            raise ConflictError("the billing account changed before the withdrawal") from conflict
