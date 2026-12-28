import asyncio
import logging
from collections.abc import Sequence
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.adapters import entitlement_lookup
from limnopulse_core.adapters.dynamodb_quota import (
    SNAPSHOT_ROUNDS,
    ConflictBudget,
    QuotaWriter,
    created_changes,
)
from limnopulse_core.adapters.dynamodb_usage import UsageChange
from limnopulse_core.adapters.dynamodb_v2 import DynamoConditionalConflict, DynamoV2KeyBuilder
from limnopulse_core.adapters.transaction_retry import CONFLICT_ATTEMPTS, CONFLICT_MAX_WAIT_SECONDS
from limnopulse_core.core.errors import EntitlementsUnavailableError, QuotaDeniedError
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.billing_dynamo_kits import (
    DynamoWorld,
    InterposedClient,
    _run,
    downgrade,
    subscribed,
    suspend,
)
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.billing_strategies import TENANT, day
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

TABLE = "LimnopulseDomain"
KEYS = DynamoV2KeyBuilder()
DEVICES = QuotaDimension.DEVICES
LOGGER = "limnopulse_core.adapters.entitlement_lookup"


def _world() -> DynamoWorld:
    return DynamoWorld(IngestionDynamoClient(), TABLE, "LimnopulseAudit")


async def _no_wait(seconds: float) -> None:
    return None


def _writer(store: DynamoBillingStore, mode: EnforcementMode) -> QuotaWriter:
    return QuotaWriter(TABLE, store=store, mode=mode, clock=lambda: day(2), sleep=_no_wait)


def _device(store: DynamoBillingStore, name: str, status: str = "active") -> dict[str, Any]:
    row = {**KEYS.device(TENANT, name), "tenant_id": TENANT, "status": status}
    return {"Put": store.put_new_request(row)}


async def _create(store: DynamoBillingStore, writer: QuotaWriter, name: str) -> None:
    await writer.commit(TENANT, [_device(store, name)], store.transact_write)


async def _used(store: DynamoBillingStore) -> tuple[int, int]:
    counter = await store.get_usage_counter(TENANT, DEVICES)
    measured = await store.measure_usage(TENANT, DEVICES)
    return (0 if counter is None else counter.used), measured.counted


def _cancelled(*codes: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": code} for code in codes],
        },
        "TransactWriteItems",
    )


@pytest.mark.asyncio
async def test_a_writer_without_a_store_counts_and_decides_nothing() -> None:
    store = _world().store()
    await _create(store, QuotaWriter(TABLE), "dev-1")

    assert store.client.reads == []
    assert await _used(store) == (1, 1)


def test_enforcement_needs_a_store() -> None:
    with pytest.raises(ValueError, match="needs a billing store"):
        QuotaWriter(TABLE, mode=EnforcementMode.ENFORCE)


def test_created_rows_change_their_dimension_once() -> None:
    store = _world().store()
    canonical = {**KEYS.component("cmp-1"), "status": "active"}
    mirror = {**KEYS.component_mirror(TENANT, "cmp-1"), "status": "active"}
    retired = {**KEYS.component_mirror(TENANT, "cmp-2"), "status": "decommissioned"}
    actions = [
        {"Put": store.put_new_request(row)} for row in (canonical, mirror, retired)
    ] + [_device(store, "dev-1"), _device(store, "dev-2")]

    assert created_changes(TABLE, actions) == [
        UsageChange(QuotaDimension.COMPONENTS, 1),
        UsageChange(DEVICES, 2),
    ]


def test_a_put_that_can_replace_a_counted_row_is_refused() -> None:
    store = _world().store()
    row = {**KEYS.device(TENANT, "dev-1"), "status": "active"}

    with pytest.raises(ValueError, match="creates it"):
        created_changes(TABLE, [{"Put": store.put_request(row)}])


@pytest.mark.asyncio
async def test_one_action_per_dimension_holds_the_net_change() -> None:
    client = InterposedClient(IngestionDynamoClient())
    store = DynamoWorld(client, TABLE, "LimnopulseAudit").store()
    writer = _writer(store, EnforcementMode.ENFORCE)

    await writer.commit(
        TENANT, [_device(store, "dev-1")], store.transact_write, changes=[UsageChange(DEVICES, -1)]
    )

    (host, counter) = client.transactions[0]
    assert "Put" in host
    assert counter["Update"]["ExpressionAttributeValues"][":net"] == {"N": "0"}
    assert "ConditionExpression" not in counter["Update"]


@pytest.mark.asyncio
async def test_a_full_quota_is_denied_before_anything_is_written() -> None:
    store = _world().store()
    await subscribed(store, "starter@1")
    store.seed_new_tenant(TENANT)
    writer = _writer(store, EnforcementMode.ENFORCE)
    for number in range(5):
        await _create(store, writer, f"dev-{number}")
    written = len(store.client.transactions)

    with pytest.raises(QuotaDeniedError) as denied:
        await _create(store, writer, "dev-9")

    assert (denied.value.code, denied.value.dimension) == ("quota_exceeded", DEVICES)
    assert len(store.client.transactions) == written
    assert await _used(store) == (5, 5)


@pytest.mark.asyncio
async def test_a_quota_that_fills_during_the_write_is_denied() -> None:
    world = _world()
    outside = world.store()
    await subscribed(outside, "starter@1")
    outside.seed_new_tenant(TENANT)
    counting = QuotaWriter(TABLE)
    for number in range(4):
        await _create(outside, counting, f"dev-{number}")
    client = InterposedClient(
        world.client, before_write=_run(lambda: _create(outside, counting, "dev-other"))
    )
    store = world.store(client)

    with pytest.raises(QuotaDeniedError) as denied:
        await _create(store, _writer(store, EnforcementMode.ENFORCE), "dev-late")

    assert denied.value.code == "quota_exceeded"
    assert len(client.transactions) == 1
    assert await _used(outside) == (5, 5)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("change", "code"), [(suspend, "billing_status_denies"), (downgrade, None)]
)
async def test_a_changed_snapshot_is_read_again(change: Any, code: str | None) -> None:
    world = _world()
    outside = world.store()
    await subscribed(outside)
    outside.seed_new_tenant(TENANT)
    client = InterposedClient(world.client, before_write=_run(lambda: change(outside)))
    store = world.store(client)
    writer = _writer(store, EnforcementMode.ENFORCE)

    if code is None:
        await _create(store, writer, "dev-1")
        assert len(client.transactions) == 2
        assert await _used(outside) == (1, 1)
        return
    with pytest.raises(QuotaDeniedError) as denied:
        await _create(store, writer, "dev-1")
    assert denied.value.code == code
    assert await _used(outside) == (0, 0)


@pytest.mark.asyncio
async def test_a_snapshot_that_keeps_changing_ends_as_unavailable() -> None:
    store = _world().store()
    await subscribed(store)
    sent = 0

    async def send(actions: Sequence[Any]) -> None:
        nonlocal sent
        sent += 1
        raise DynamoConditionalConflict((len(actions) - 1,))

    with pytest.raises(EntitlementsUnavailableError):
        await _writer(store, EnforcementMode.ENFORCE).commit(
            TENANT, [_device(store, "dev-1")], send
        )
    assert sent == SNAPSHOT_ROUNDS


@pytest.mark.asyncio
async def test_a_host_failure_wins_and_keeps_its_own_indexes() -> None:
    store = _world().store()
    await subscribed(store)

    async def send(actions: Sequence[Any]) -> None:
        raise DynamoConditionalConflict((0, 1, 2))

    with pytest.raises(DynamoConditionalConflict) as conflict:
        await _writer(store, EnforcementMode.ENFORCE).commit(
            TENANT, [_device(store, "dev-1")], send
        )
    assert conflict.value.failed_indexes == (0,)


@pytest.mark.asyncio
@pytest.mark.parametrize("counter", ["None", "ConditionalCheckFailed"])
async def test_a_host_failure_of_a_plain_client_keeps_its_error(counter: str) -> None:
    store = _world().store()
    error = _cancelled("ConditionalCheckFailed", counter)

    async def send(actions: Sequence[Any]) -> None:
        raise error

    with pytest.raises(ClientError) as raised:
        await QuotaWriter(TABLE).commit(TENANT, [_device(store, "dev-1")], send)
    assert raised.value is error


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", list(EnforcementMode))
async def test_a_release_reads_no_entitlement(mode: EnforcementMode) -> None:
    store = _world().store()
    await _create(store, QuotaWriter(TABLE), "dev-1")
    store.client.reads.clear()
    release = {
        "Update": store.update_request(
            KEYS.device(TENANT, "dev-1"),
            update_expression="SET #status = :decommissioned",
            condition="#status = :active",
            names={"#status": "status"},
            values={":decommissioned": "decommissioned", ":active": "active"},
        )
    }

    await _writer(store, mode).commit(
        TENANT, [release], store.transact_write, changes=[UsageChange(DEVICES, -1)]
    )

    assert store.client.reads == []
    assert await _used(store) == (0, 0)


@pytest.mark.asyncio
async def test_a_missing_snapshot_is_denied_and_a_failed_read_is_retried_later() -> None:
    store = _world().store()
    writer = _writer(store, EnforcementMode.ENFORCE)

    with pytest.raises(QuotaDeniedError) as denied:
        await _create(store, writer, "dev-1")
    assert denied.value.code == "entitlement_snapshot_missing"

    store.client.fail_next("get_item", _cancelled())
    with pytest.raises(EntitlementsUnavailableError):
        await _create(store, writer, "dev-1")
    assert await _used(store) == (0, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["full", "suspended", "missing", "unavailable", "malformed"])
async def test_audit_mode_logs_the_denial_and_creates(
    state: str, caplog: pytest.LogCaptureFixture
) -> None:
    store = _world().store()
    if state != "missing":
        await subscribed(store, "starter@1")
        store.seed_new_tenant(TENANT)
    if state == "full":
        for number in range(5):
            await _create(store, QuotaWriter(TABLE), f"dev-{number}")
    if state == "suspended":
        await suspend(store)
    if state == "unavailable":
        store.client.fail_next("get_item", _cancelled())
    if state == "malformed":
        store.client.items[(f"TENANT#{TENANT}", "BILLING#ENTITLEMENTS")].pop("facts")
    before = await _used(store) if state != "unavailable" else (0, 0)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await _create(store, _writer(store, EnforcementMode.AUDIT), "dev-9")

    assert await _used(store) == (before[0] + 1, before[1] + 1)
    *unreadable, record = caplog.records
    assert len(unreadable) == int(state in {"unavailable", "malformed"})
    assert record.levelno == logging.WARNING
    assert "applied=False" in record.getMessage()


@pytest.mark.asyncio
async def test_a_slow_entitlement_read_does_not_hold_an_audit_create(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _world().store()
    writer = _writer(store, EnforcementMode.AUDIT)

    async def never(*_: Any, **__: Any) -> None:
        await asyncio.Event().wait()

    assert 0 < entitlement_lookup.LOOKUP_SECONDS <= 2.0
    monkeypatch.setattr("limnopulse_core.adapters.entitlement_lookup.LOOKUP_SECONDS", 0.01)
    monkeypatch.setattr(store, "get_entitlement_snapshot", never)
    await _create(store, writer, "dev-1")

    assert await _used(store) == (1, 1)


@pytest.mark.asyncio
async def test_rounds_of_one_request_share_the_conflict_budget() -> None:
    store = _world().store()
    waits: list[float] = []
    sent = 0

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async def send(actions: Sequence[Any]) -> None:
        nonlocal sent
        sent += 1
        raise _cancelled("TransactionConflict", "None")

    writer = QuotaWriter(TABLE, sleep=sleep)
    budget = ConflictBudget(attempts=4)
    for _ in range(2):
        with pytest.raises(ClientError):
            await writer.commit(TENANT, [_device(store, "dev-1")], send, budget=budget)

    assert sent == 5
    assert len(waits) == 3


@pytest.mark.asyncio
async def test_a_write_waits_no_longer_than_the_published_bound() -> None:
    store = _world().store()
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async def send(actions: Sequence[Any]) -> None:
        raise _cancelled("None", "TransactionConflict")

    with pytest.raises(ClientError):
        await QuotaWriter(TABLE, sleep=sleep).commit(TENANT, [_device(store, "dev-1")], send)

    assert len(waits) == CONFLICT_ATTEMPTS - 1
    assert sum(waits) <= CONFLICT_MAX_WAIT_SECONDS


@pytest.mark.asyncio
async def test_no_send_starts_after_the_deadline() -> None:
    store = _world().store()
    now = 0.0
    sent = 0

    async def send(actions: Sequence[Any]) -> None:
        nonlocal now, sent
        sent += 1
        now += 6.0
        raise _cancelled("TransactionConflict")

    budget = ConflictBudget(monotonic=lambda: now)
    with pytest.raises(ClientError):
        await QuotaWriter(TABLE, sleep=_no_wait).commit(
            TENANT, [_device(store, "dev-1")], send, budget=budget
        )
    assert sent == 2


@pytest.mark.asyncio
async def test_no_round_starts_after_the_deadline() -> None:
    store = _world().store()
    await subscribed(store)
    now = 0.0
    sent = 0

    async def send(actions: Sequence[Any]) -> None:
        nonlocal now, sent
        sent += 1
        now += 11.0
        raise DynamoConditionalConflict((2,))

    with pytest.raises(EntitlementsUnavailableError):
        await _writer(store, EnforcementMode.ENFORCE).commit(
            TENANT, [_device(store, "dev-1")], send, budget=ConflictBudget(monotonic=lambda: now)
        )
    assert sent == 1


@pytest.mark.asyncio
async def test_a_transaction_above_the_limit_is_an_error() -> None:
    store = _world().store()
    actions = [_device(store, f"dev-{number}") for number in range(100)]

    with pytest.raises(ValueError, match="1 to 100 actions"):
        await QuotaWriter(TABLE).commit(TENANT, actions, store.transact_write)
    assert store.client.transactions == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code", ["TransactionInProgressException", "InternalServerError", "RequestTimeout"]
)
async def test_a_write_of_unknown_outcome_is_sent_once(code: str) -> None:
    store = _world().store()
    sent = 0

    async def send(actions: Sequence[Any]) -> None:
        nonlocal sent
        sent += 1
        raise ClientError({"Error": {"Code": code, "Message": "x"}}, "TransactWriteItems")

    with pytest.raises(ClientError):
        await QuotaWriter(TABLE).commit(TENANT, [_device(store, "dev-1")], send)
    assert sent == 1
