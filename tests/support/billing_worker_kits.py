import asyncio
import io
import json
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingStatus,
    EnforcementMode,
    InvoiceState,
    ProviderEventStatus,
    StopKind,
    effective_status,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.admin import billing
from limnopulse_workers.services.billing_messages import MessageAction
from limnopulse_workers.services.billing_notices import RelayedNotices
from limnopulse_workers.services.billing_outcomes import PassResult
from tests.support.billing_dynamo_kits import DynamoWorld
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.billing_notice_stages import DynamoNoticeStage, IssuingNotices
from tests.support.billing_strategies import CUSTOMER, TENANT, day, invoice, subscription
from tests.support.billing_worker_world import (
    BillingWorkerWorld,
    billing_event,
    queue_message,
)

OTHER = "tenant-2"
FIRST_PAID = invoice(0, InvoiceState.PAID, first=True, period_end=5, settled=0)
SECOND_OPEN = invoice(1, failed=True, period_end=35, due=5)


def _put(store: DynamoBillingStore, tenant_id: str, sort_key: str, **fields: Any) -> None:
    row = {"PK": f"TENANT#{tenant_id}", "SK": sort_key, "tenant_id": tenant_id, **fields}
    store.client.put_item(**store.put_new_request(row))


async def _linked_trial(store: DynamoBillingStore) -> None:
    account = open_account(TENANT, EnforcementMode.ENFORCE, day(0))
    await store.create_billing_account(account, project_snapshot(account, None, day(0)))
    await store.link_provider_customer(TENANT, BILLING_PROVIDER_KEY, CUSTOMER, expected_version=1)


def _worker(store: DynamoBillingStore) -> BillingWorkerWorld:
    worker = BillingWorkerWorld(subscription(FIRST_PAID), notices=IssuingNotices())
    worker.store = store
    return worker


async def _cli(
    store: DynamoBillingStore, worker: BillingWorkerWorld, *argv: str
) -> tuple[int, list[dict[str, Any]]]:
    out = io.StringIO()
    code = await billing.run(argv, store=store, out=out, clock=worker.clock)
    return code, [json.loads(line) for line in out.getvalue().splitlines()]


async def the_cli_and_the_pass_agree_on_the_stored_records(world: DynamoWorld) -> None:
    store = world.store()
    worker = _worker(store)
    worker.at_day(1)
    await _linked_trial(store)
    for tenant_id in (TENANT, OTHER):
        _put(store, tenant_id, "META", name="farm")
    for number in range(3):
        _put(store, OTHER, f"DEVICE#dev-{number}", status="active")

    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "tenants.txt"
        path.write_text(f"{TENANT}\n{OTHER}\n", encoding="utf-8")
        backfill = ("backfill", "--inventory", str(path), "--operator", "ana")
        assert (await _cli(store, worker, *backfill))[0] == billing.EXIT_OK
        assert await store.get_billing_account(OTHER) is None
        assert (await _cli(store, worker, *backfill, "--apply"))[0] == billing.EXIT_OK
        code, lines = await _cli(store, worker, *backfill, "--apply")
        assert code == billing.EXIT_OK
        assert {result for line in lines[:-1] for result in line["usage"].values()} == {"unchanged"}

        assert await worker.billing_pass().run() is PassResult.COMPLETED

        preflight = ("preflight", "--inventory", str(path))
        code, lines = await _cli(store, worker, *preflight)
        assert [line["failures"] for line in lines[:-1]] == [[], []]
        digest = lines[-1]["digest"]
        assert (await _cli(store, worker, *preflight, "--acknowledge", digest))[0] == 0

    counter = await store.get_usage_counter(OTHER, QuotaDimension.DEVICES)
    assert counter is not None
    assert (counter.used, counter.initialized) == (3, True)
    for dimension in COUNTED_DIMENSIONS:
        assert await store.get_usage_counter(TENANT, dimension) is not None
    account = await store.get_billing_account(TENANT)
    assert account is not None
    assert account.plan_version_id == "farm@1"


async def two_workers_on_one_event_apply_it_once(world: DynamoWorld) -> None:
    store = world.store()
    worker = _worker(store)
    worker.at_day(1)
    await _linked_trial(store)
    message = queue_message(billing_event().to_json())

    decisions = await asyncio.gather(*(worker.processor().process(message) for _ in range(2)))
    if any(decision.action is not MessageAction.DELETE for decision in decisions):
        decisions = [await worker.processor().process(message)]

    assert decisions[-1].action is MessageAction.DELETE
    receipt = await store.get_event_receipt(BILLING_PROVIDER_KEY, "evt_1")
    assert receipt is not None
    assert (receipt.status, receipt.tenant_id) == (ProviderEventStatus.PROCESSED, TENANT)
    changes = [event.action for event in await store.audit_events(TENANT)]
    assert changes.count("billing.status_changed") == 1


async def a_debt_ends_in_an_announced_stop(world: DynamoWorld) -> None:
    store = world.store()
    worker = _worker(store)
    await _linked_trial(store)
    stage = DynamoNoticeStage(store)
    stage.set_member(TENANT, "ana", "active")
    worker.notices = RelayedNotices(stage.outbox, worker.metrics)
    worker.show(subscription(FIRST_PAID, SECOND_OPEN))
    statuses = []
    for number in (5, 12, 23, 25, 26):
        worker.at_day(number)
        assert await worker.billing_pass().run() is PassResult.COMPLETED
        account = await store.get_billing_account(TENANT)
        assert account is not None
        statuses.append(effective_status(account.facts, worker.now))
        for stored in await stage.outbox.list_intents(TENANT):
            if not stored.expanded:
                stage.expand(stored.intent, ("ana",))
                stage.set_delivery(stored.intent, "ana", "accepted", worker.now)

    assert statuses == [
        BillingStatus.GRACE,
        BillingStatus.RESTRICTED,
        BillingStatus.RESTRICTED,
        BillingStatus.RESTRICTED,
        BillingStatus.SUSPENDED,
    ]
    snapshot = await store.get_entitlement_snapshot(TENANT, consistent=True)
    assert snapshot is not None
    assert (snapshot.facts.stop_kind, snapshot.facts.notice_at) == (StopKind.SUSPENDED, day(23))
    actions = {event.action for event in await store.audit_events(TENANT)}
    assert {"billing.notice_recorded", "billing.stop_recorded"} <= actions


BILLING_WORKER_SCENARIOS: tuple[Callable[[DynamoWorld], Awaitable[None]], ...] = (
    the_cli_and_the_pass_agree_on_the_stored_records,
    two_workers_on_one_event_apply_it_once,
    a_debt_ends_in_an_announced_stop,
)
