import asyncio
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingStatus,
    EnforcementMode,
    effective_status,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.notification_handoff import parse_fixed_instant
from limnopulse_workers.services.billing_notices import AuditedNotices, RelayedNotices
from limnopulse_workers.services.billing_outcomes import PassResult
from scripts.dev.init_dynamodb import ensure_table
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.billing_notice_stages import DynamoNoticeStage
from tests.support.billing_strategies import TENANT
from tests.support.billing_worker_world import BillingWorkerWorld
from tests.support.notification_relay import WEB_URL, RelayWorld
from tests.support.novu_fake import NovuFake, Reply

RECIPIENT = "user_billing"

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_NOTIFICATION_INTEGRATION") != "1",
    reason="set RUN_NOTIFICATION_INTEGRATION=1 after starting DynamoDB Local",
)


class Billing:
    def __init__(self, relay: RelayWorld, client: Any, audit_table: str) -> None:
        self.relay = relay
        self.store = DynamoBillingStore(
            client, domain_table=relay.table.name, audit_table=audit_table
        )
        self.worker = BillingWorkerWorld(with_provider=False)
        self.worker.store = self.store  # type: ignore[assignment]
        self.use(audit=False)

    def use(self, *, audit: bool) -> None:
        outbox = DynamoNoticeStage(self.store).outbox
        kind = AuditedNotices if audit else RelayedNotices
        self.worker.notices = kind(outbox, self.worker.metrics)

    def open_trial(self, *, age: timedelta) -> None:
        at = datetime.now(UTC) - age
        account = open_account(TENANT, EnforcementMode.ENFORCE, at)
        asyncio.run(self.store.create_billing_account(account, project_snapshot(account, None, at)))

    def run_pass(self, *, later: timedelta = timedelta(0)) -> None:
        self.worker.provider.now = datetime.now(UTC) + later
        assert asyncio.run(self.worker.billing_pass().run()) is PassResult.COMPLETED

    @property
    def account(self) -> BillingAccount:
        found = asyncio.run(self.store.get_billing_account(TENANT))
        assert found is not None
        return found

    def intents(self) -> dict[int, dict[str, Any]]:
        rows = self.relay.items("notification_outbox")
        return {int(row["billing_round"]): row for row in rows}

    def deliveries(self) -> list[dict[str, Any]]:
        return self.relay.items("notification_delivery")


@pytest.fixture
def billing(relay_world: RelayWorld, dynamodb: Any) -> Iterator[Billing]:
    audit_table = f"{relay_world.table.name}-audit"
    ensure_table(dynamodb, audit_table)
    try:
        relay_world.add_member(TENANT, RECIPIENT)
        yield Billing(relay_world, dynamodb, audit_table)
    finally:
        dynamodb.delete_table(TableName=audit_table)


def test_a_stop_waits_for_a_notice_that_the_provider_accepted(
    billing: Billing, novu: NovuFake
) -> None:
    billing.relay.add_member(TENANT, "user_gone", status="removed")
    billing.open_trial(age=timedelta(days=26))

    billing.run_pass()
    billing.run_pass()
    assert billing.account.facts.notice_at is None
    assert set(billing.intents()) == {1}

    assert billing.relay.relay()["intents_processed"] == 1
    assert billing.relay.relay()["accepted"] == 1
    billing.run_pass(later=timedelta(minutes=1))

    (delivery,) = billing.deliveries()
    (trigger,) = novu.triggers
    assert billing.account.facts.notice_at == parse_fixed_instant(delivery["accepted_at"])
    assert trigger["name"] == "billing-notice"
    assert trigger["transactionId"] == delivery["delivery_id"]
    assert set(trigger["payload"]) == {"kind", "step", "date", "tenantId", "url"}
    assert trigger["payload"]["step"] == "stop_due"
    assert trigger["payload"]["url"] == f"{WEB_URL}/settings/billing"

    billing.run_pass(later=timedelta(days=2, hours=23))
    assert billing.account.facts.stopped_at is None
    billing.run_pass(later=timedelta(days=3, minutes=1))
    facts = billing.account.facts
    assert facts.stopped_at is not None
    assert effective_status(facts, billing.worker.now) is BillingStatus.SUSPENDED


def test_a_refused_notice_opens_a_new_round_with_a_new_transaction(
    billing: Billing, novu: NovuFake
) -> None:
    novu.replies = [Reply.INVALID_PAYLOAD]
    billing.open_trial(age=timedelta(days=26))
    billing.run_pass()
    billing.relay.relay()
    assert billing.relay.relay(exit_code=2)["failed"] == 1

    billing.run_pass(later=timedelta(minutes=1))
    assert billing.account.facts.notice_at is None
    assert set(billing.intents()) == {1, 2}
    billing.relay.pass_time(timedelta(minutes=2))
    billing.relay.relay()
    billing.relay.relay()
    billing.run_pass(later=timedelta(minutes=2))

    assert len({trigger["transactionId"] for trigger in novu.triggers}) == 2
    assert billing.account.facts.notice_at is not None


def test_an_outage_past_the_horizon_ends_the_round_and_the_next_one_arrives(
    billing: Billing, novu: NovuFake
) -> None:
    novu.replies = [Reply.SERVER_ERROR]
    billing.open_trial(age=timedelta(days=26))
    billing.run_pass()
    billing.relay.relay()
    billing.relay.relay(exit_code=2)
    billing.run_pass()
    assert set(billing.intents()) == {1}

    billing.relay.pass_time(timedelta(hours=7))
    billing.relay.relay()
    assert [row["state"] for row in billing.deliveries()] == ["unknown"]
    billing.run_pass()
    billing.relay.relay()
    billing.relay.relay()

    assert set(billing.intents()) == {1, 2}
    assert sorted(row["state"] for row in billing.deliveries()) == ["accepted", "unknown"]


def test_a_notice_withdrawn_between_two_attempts_is_not_sent_again(
    billing: Billing, novu: NovuFake
) -> None:
    novu.replies = [Reply.SERVER_ERROR]
    billing.open_trial(age=timedelta(days=26))
    billing.run_pass()
    billing.relay.relay()
    billing.relay.relay(exit_code=2)
    assert len(novu.triggers) == 1

    billing.use(audit=True)
    billing.run_pass()
    billing.relay.pass_time(timedelta(minutes=30))
    billing.relay.relay()

    (delivery,) = billing.deliveries()
    assert (delivery["state"], delivery["settlement_reason"]) == (
        "cancelled",
        "billing_notice_cancelled",
    )
    assert len(novu.triggers) == 1


def test_a_notice_withdrawn_before_the_fan_out_reaches_nobody(
    billing: Billing, novu: NovuFake
) -> None:
    billing.open_trial(age=timedelta(days=26))
    billing.run_pass()
    billing.use(audit=True)
    billing.run_pass()

    billing.relay.relay()
    billing.relay.relay()

    assert billing.intents()[1]["expansion_status"] == "expanded"
    assert billing.deliveries() == [] and novu.triggers == []


def test_a_member_who_left_is_not_notified_and_the_stop_waits(
    billing: Billing, novu: NovuFake
) -> None:
    billing.open_trial(age=timedelta(days=26))
    billing.run_pass()
    billing.relay.relay()
    billing.relay.add_member(TENANT, RECIPIENT, status="removed")
    assert billing.relay.relay()["deliveries_cancelled"] == 1

    billing.run_pass(later=timedelta(days=10))

    assert novu.triggers == []
    assert set(billing.intents()) == {1}
    assert billing.account.facts.notice_at is None
    assert billing.account.facts.stopped_at is None


def test_audit_mode_writes_nothing_and_sends_nothing(billing: Billing, novu: NovuFake) -> None:
    billing.use(audit=True)
    billing.open_trial(age=timedelta(days=26))

    billing.run_pass()
    summary = billing.relay.relay()

    assert summary["intents_processed"] == 0
    assert billing.intents() == {} and novu.triggers == []
    assert billing.account.facts.notice_at is None
