import asyncio
import json
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_billing import entitlement_snapshot_to_item
from limnopulse_core.adapters.dynamodb_usage import UsageChange
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder
from limnopulse_core.adapters.transaction_retry import commit_transaction
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingBasis,
    BillingFacts,
    EnforcementMode,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    StopKind,
    assign_plan,
    open_account,
    project_snapshot,
)
from limnopulse_core.domain.billing_audit import (
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.sms_budget import (
    SmsBudgetPeriod,
    SmsCountry,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    record_accepted,
    record_ambiguous,
    record_not_charged,
    release_before_call,
    settle_cost,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.billing_dynamo_subject import DynamoBillingStore
from tests.support.billing_strategies import TENANT, day

PERIOD = "2027-01"
AT = day(2)
SMS = SmsRequest("BR", frozenset(SmsCountry), 5)
SMS_VECTORS = json.loads(
    (Path(__file__).resolve().parents[2] / "testdata/sms_budget_vectors.json").read_text()
)
SMS_TOTALS = (
    "calls_reserved",
    "calls_started",
    "monetary_reserved_minor",
    "monetary_settled_minor",
    "monetary_released_minor",
)

SMS_LIMITS = (
    "plan_version_id",
    "snapshot_version",
    "message_limit",
    "monetary_limit_minor",
    "max_price_per_message_minor",
)


@dataclass
class InterposedClient:
    inner: Any
    page_size: int | None = None
    before_write: Callable[[], None] | None = None
    after_first_page: Callable[[], None] | None = None
    transactions: list[list[dict[str, Any]]] = field(default_factory=list)

    def get_item(self, **request: Any) -> Any:
        return self.inner.get_item(**request)

    def query(self, **request: Any) -> Any:
        if self.page_size is not None:
            request["Limit"] = min(self.page_size, request.get("Limit", self.page_size))
        response = self.inner.query(**request)
        hook, self.after_first_page = self.after_first_page, None
        if hook is not None:
            hook()
        return response

    def transact_write_items(self, **request: Any) -> Any:
        hook, self.before_write = self.before_write, None
        if hook is not None:
            hook()
        self.transactions.append(request["TransactItems"])
        return self.inner.transact_write_items(**request)


@dataclass
class ContendedClient:
    inner: Any
    hold_seconds: float = 0.02
    conflicts: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)
    held: set[str] = field(default_factory=set)

    def get_item(self, **request: Any) -> Any:
        return self.inner.get_item(**request)

    def query(self, **request: Any) -> Any:
        return self.inner.query(**request)

    def transact_write_items(self, **request: Any) -> Any:
        keys = [_item_key(action) for action in request["TransactItems"]]
        with self.lock:
            busy = [key in self.held for key in keys]
            if any(busy):
                self.conflicts += 1
                raise _transaction_conflict(busy)
            self.held.update(keys)
        try:
            time.sleep(self.hold_seconds)
            return self.inner.transact_write_items(**request)
        finally:
            with self.lock:
                self.held.difference_update(keys)


def _item_key(action: Mapping[str, Any]) -> str:
    ((_, body),) = action.items()
    key = body.get("Key") or body["Item"]
    return json.dumps([body["TableName"], key["PK"], key["SK"]])


def _transaction_conflict(busy: list[bool]) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [
                {"Code": "TransactionConflict" if held else "None"} for held in busy
            ],
        },
        "TransactWriteItems",
    )


@dataclass
class DynamoWorld:
    client: Any
    domain_table: str
    audit_table: str

    def store(self, client: Any | None = None) -> DynamoBillingStore:
        return DynamoBillingStore(
            client or self.client, domain_table=self.domain_table, audit_table=self.audit_table
        )

    def audit_rows(self, tenant_id: str = TENANT) -> list[dict[str, Any]]:
        reader = DynamoBillingStore(
            self.client, domain_table=self.audit_table, audit_table=self.audit_table
        )
        return reader.query_prefix_sync(
            f"TENANT#{tenant_id}#MONTH#2027-01", "2027", consistent=True
        )


def _run(write: Callable[[], Awaitable[object]]) -> Callable[[], None]:
    async def commit() -> None:
        await write()

    return lambda: asyncio.run(commit())


async def subscribed(store: DynamoBillingStore, plan: str = "farm@1") -> TenantEntitlements:
    account = assign_plan(open_account(TENANT, EnforcementMode.ENFORCE, day(0)), plan, day(0))
    await store.create_billing_account(account, project_snapshot(account, None, day(0)))
    return await entitlements(store)


async def entitlements(store: DynamoBillingStore) -> TenantEntitlements:
    snapshot = await store.get_entitlement_snapshot(TENANT, consistent=True)
    assert snapshot is not None
    plan = await store.get_plan_version(snapshot.plan_version_id)
    assert plan is not None
    return TenantEntitlements(snapshot, plan)


async def _save(store: DynamoBillingStore, moved: BillingAccount, version: int) -> None:
    before = await store.get_entitlement_snapshot(TENANT, consistent=True)
    await store.save_billing_account(
        moved, project_snapshot(moved, before, day(1)), expected_version=version
    )


async def suspend(store: DynamoBillingStore) -> None:
    account = await store.get_billing_account(TENANT)
    assert account is not None
    facts = BillingFacts(
        basis=BillingBasis.TRIAL,
        trial_started_at=day(0),
        stopped_at=day(1),
        stop_kind=StopKind.SUSPENDED,
    )
    await _save(store, account.model_copy(update={"facts": facts}), account.version)


async def downgrade(store: DynamoBillingStore) -> None:
    account = await store.get_billing_account(TENANT)
    assert account is not None
    await _save(store, assign_plan(account, "starter@1", day(1)), account.version)


def audit_event(**changes: object) -> BillingAuditEvent:
    values: dict[str, object] = {
        "event_id": new_billing_audit_event_id(),
        "tenant_id": TENANT,
        "actor_type": BillingAuditActor.WORKER,
        "actor_id": "billing-worker",
        "action": "billing.status_changed",
        "source": "reconciliation",
        "resource_type": BillingAuditResource.ACCOUNT,
        "resource_id": TENANT,
        "before_status": "restricted",
        "after_status": "suspended",
        "provider_evidence": ("sub_1", "in_1"),
        "occurred_at": day(1),
    }
    return BillingAuditEvent.model_validate({**values, **changes})


def _device_put(store: DynamoBillingStore, number: int) -> dict[str, Any]:
    row = {
        **DynamoV2KeyBuilder().device(TENANT, f"dev-{number:02d}"),
        "status": "active",
        "tenant_id": TENANT,
    }
    return {"Put": store.put_new_request(row)}


def _device_release(store: DynamoBillingStore, number: int) -> dict[str, Any]:
    return {
        "Update": store.update_request(
            DynamoV2KeyBuilder().device(TENANT, f"dev-{number:02d}"),
            update_expression="SET #status = :decommissioned",
            condition="#status = :active",
            names={"#status": "status"},
            values={":decommissioned": "decommissioned", ":active": "active"},
        )
    }


async def _write(store: DynamoBillingStore, *actions: dict[str, Any]) -> None:
    await commit_transaction(lambda: store.transact_write(actions))


async def _create_devices(store: DynamoBillingStore, count: int) -> None:
    for number in range(count):
        change = store.usage.change(TENANT, [UsageChange(QuotaDimension.DEVICES, 1)])
        await _write(store, _device_put(store, number), *change)


async def _device_usage(store: DynamoBillingStore) -> tuple[int, bool, int]:
    measured = await store.measure_usage(TENANT, QuotaDimension.DEVICES)
    assert measured.counter is not None
    return measured.counter.used, measured.counter.initialized, measured.counted


async def concurrent_creates_stop_at_the_limit(world: DynamoWorld) -> None:
    store = world.store()
    starter = await subscribed(store, "starter@1")
    store.seed_new_tenant(TENANT)
    increase = [UsageChange(QuotaDimension.DEVICES, 1)]
    actions = store.usage.change_within_limits(TENANT, increase, starter)

    writes = (_write(store, _device_put(store, number), *actions) for number in range(12))
    results = await asyncio.gather(*writes, return_exceptions=True)

    assert sum(result is None for result in results) == 5
    assert all(isinstance(result, ConflictError) for result in results if result is not None)
    assert await _device_usage(store) == (5, True, 5)


async def concurrent_releases_all_succeed(world: DynamoWorld) -> None:
    store = world.store()
    store.seed_new_tenant(TENANT)
    await _create_devices(store, 10)
    release = store.usage.change(TENANT, [UsageChange(QuotaDimension.DEVICES, -1)])

    await asyncio.gather(
        *(_write(store, _device_release(store, number), *release) for number in range(10))
    )

    assert await _device_usage(store) == (0, True, 0)


async def a_create_loses_against_an_entitlement_change(world: DynamoWorld) -> None:
    outside = world.store()
    farm = await subscribed(outside)
    outside.seed_new_tenant(TENANT)
    client = InterposedClient(world.client, before_write=_run(lambda: suspend(outside)))
    store = world.store(client)
    increase = [UsageChange(QuotaDimension.DEVICES, 1)]

    with pytest.raises(ConflictError):
        actions = store.usage.change_within_limits(TENANT, increase, farm)
        await _write(store, _device_put(store, 0), *actions)

    assert await _device_usage(outside) == (0, True, 0)


async def a_recount_refuses_a_replace_between_its_pages(world: DynamoWorld) -> None:
    outside = world.store()
    await _create_devices(outside, 5)
    replace = outside.usage.change(TENANT, [UsageChange(QuotaDimension.DEVICES, 0)])
    client = InterposedClient(
        world.client,
        page_size=2,
        after_first_page=_run(
            lambda: _write(outside, _device_release(outside, 0), _device_put(outside, 9), *replace)
        ),
    )
    store = world.store(client)

    torn = await store.measure_usage(TENANT, QuotaDimension.DEVICES)
    assert torn.counted == 6
    with pytest.raises(ConflictError):
        await store.save_recount(
            TENANT, QuotaDimension.DEVICES, read_version=torn.read_version, counted=torn.counted
        )
    exact = await store.measure_usage(TENANT, QuotaDimension.DEVICES)
    saved = await store.save_recount(
        TENANT, QuotaDimension.DEVICES, read_version=exact.read_version, counted=exact.counted
    )

    assert (saved.used, saved.initialized) == (5, True)
    assert await _device_usage(outside) == (5, True, 5)


async def a_stale_snapshot_version_is_not_reused(world: DynamoWorld) -> None:
    store = world.store()
    farm = await subscribed(store)
    await downgrade(store)
    account = await store.get_billing_account(TENANT)
    assert account is not None
    for plan, at in (("pro@1", day(2)), ("pro@1", day(1)), ("starter@1", day(2))):
        moved = assign_plan(account, plan, at)
        projected = project_snapshot(moved, farm.snapshot, day(2))
        assert projected.snapshot_version == 2
        with pytest.raises(ConflictError):
            await store.save_billing_account(moved, projected, expected_version=account.version)
    assert await store.get_billing_account(TENANT) == account
    stored = (await entitlements(store)).snapshot
    touched = account.model_copy(update={"updated_at": day(3)})
    await store.save_billing_account(touched, stored, expected_version=account.version)
    assert (await entitlements(store)).snapshot == stored


async def the_audit_event_is_written_with_the_change_or_not_at_all(world: DynamoWorld) -> None:
    store = world.store()
    account = assign_plan(open_account(TENANT, EnforcementMode.ENFORCE, day(0)), "farm@1", day(0))
    snapshot = project_snapshot(account, None, day(0))
    await store.create_billing_account(account, snapshot, audit=audit_event())
    with pytest.raises(ConflictError):
        await store.create_billing_account(account, snapshot, audit=audit_event())
    with pytest.raises(ConflictError):
        await store.save_billing_account(account, snapshot, expected_version=7, audit=audit_event())
    repair = audit_event(
        action="billing.usage_recounted",
        resource_type=BillingAuditResource.USAGE_COUNTER,
        resource_id="sites",
        before_status="-1",
        after_status="2",
    )
    await store.save_recount(
        TENANT, QuotaDimension.SITES, read_version=None, counted=2, audit=repair
    )
    await store.link_provider_customer(
        TENANT, "provider", "cus_1", expected_version=1, audit=audit_event()
    )

    rows = world.audit_rows()
    assert len(rows) == 3
    assert all(row["provider_evidence"] == ["sub_1", "in_1"] for row in rows)
    assert {row["resource_type"] for row in rows} == {"billing_account", "usage_counter"}


async def _reserved(store: DynamoBillingStore, held: TenantEntitlements, name: str) -> SmsLedger:
    ledger = await store.reserve_sms_budget(TENANT, PERIOD, name, held, SMS, at=AT)
    assert isinstance(ledger, SmsLedger)
    return ledger


def _snapshot_checks(world: DynamoWorld, client: InterposedClient) -> list[dict[str, Any]]:
    key = {"PK": {"S": f"TENANT#{TENANT}"}, "SK": {"S": "BILLING#ENTITLEMENTS"}}
    checks = [
        action["ConditionCheck"] for action in client.transactions[-1] if "ConditionCheck" in action
    ]
    assert all((check["Key"], check["TableName"]) == (key, world.domain_table) for check in checks)
    return checks


def _requires_version(check: Mapping[str, Any], version: int) -> bool:
    ((name, value),) = check["ExpressionAttributeValues"].items()
    ((alias, attribute),) = check["ExpressionAttributeNames"].items()
    return (
        check["ConditionExpression"] == f"{alias} = {name}"
        and attribute == "snapshot_version"
        and value == {"N": str(version)}
    )


async def sms_writes_check_the_snapshot_in_their_transaction(world: DynamoWorld) -> None:
    client = InterposedClient(world.client)
    store = world.store(client)
    farm = await subscribed(store)
    held = await _reserved(store, farm, "r1")
    (reserve_check,) = _snapshot_checks(world, client)
    await store.start_sms_call(held, farm, at=AT)
    (start_check,) = _snapshot_checks(world, client)
    await downgrade(store)
    starter = await entitlements(store)
    denied = await store.reserve_sms_budget(TENANT, PERIOD, "r2", starter, SMS, at=AT)
    (realign_check,) = _snapshot_checks(world, client)

    assert denied is SmsDenial.NOT_ENTITLED
    assert _requires_version(reserve_check, 1)
    assert _requires_version(start_check, 1)
    assert _requires_version(realign_check, 2)


type Change = Callable[[DynamoBillingStore], Awaitable[None]]


async def _lost_reservation(world: DynamoWorld, change: Change) -> None:
    outside = world.store()
    farm = await subscribed(outside)
    before = await _reserved(outside, farm, "r1")
    client = InterposedClient(world.client, before_write=_run(lambda: change(outside)))

    with pytest.raises(ConflictError):
        await _reserved(world.store(client), farm, "r2")

    assert len(client.transactions) == 1
    assert (await entitlements(outside)).snapshot.snapshot_version == 2
    assert await outside.get_sms_ledger(TENANT, PERIOD, "r2") is None
    assert await outside.get_sms_budget_period(TENANT, PERIOD) == before.period


async def _lost_start(world: DynamoWorld, change: Change) -> None:
    outside = world.store()
    farm = await subscribed(outside)
    held = await _reserved(outside, farm, "r1")
    client = InterposedClient(world.client, before_write=_run(lambda: change(outside)))

    with pytest.raises(ConflictError):
        await world.store(client).start_sms_call(held, farm, at=AT)

    assert len(client.transactions) == 1
    assert (await entitlements(outside)).snapshot.snapshot_version == 2
    assert await outside.get_sms_ledger(TENANT, PERIOD, "r1") == held


async def a_reservation_loses_against_a_suspension(world: DynamoWorld) -> None:
    await _lost_reservation(world, suspend)


async def a_reservation_loses_against_a_downgrade(world: DynamoWorld) -> None:
    await _lost_reservation(world, downgrade)


async def a_start_loses_against_a_suspension(world: DynamoWorld) -> None:
    await _lost_start(world, suspend)


async def a_start_loses_against_a_downgrade(world: DynamoWorld) -> None:
    await _lost_start(world, downgrade)


async def a_denial_that_realigns_loses_against_a_release(world: DynamoWorld) -> None:
    outside = world.store()
    held = await _reserved(outside, await subscribed(outside), "r1")
    await downgrade(outside)
    starter = await entitlements(outside)
    released = release_before_call(held)
    client = InterposedClient(
        world.client,
        before_write=_run(lambda: outside.save_sms_ledger(released, expected=held)),
    )

    with pytest.raises(ConflictError):
        await world.store(client).reserve_sms_budget(TENANT, PERIOD, "r2", starter, SMS, at=AT)
    assert await outside.get_sms_ledger(TENANT, PERIOD, "r1") == released


async def a_stale_denial_is_a_conflict(world: DynamoWorld) -> None:
    store = world.store()
    starter = await subscribed(store, "starter@1")
    await suspend(store)

    with pytest.raises(ConflictError):
        await store.reserve_sms_budget(TENANT, PERIOD, "r1", starter, SMS, at=AT)


async def _seed_snapshot(store: DynamoBillingStore, step: Mapping[str, Any]) -> None:
    stopped = {
        "trial_started_at": day(0),
        "stopped_at": day(1),
        "stop_kind": StopKind.SUSPENDED,
        "basis": BillingBasis.TRIAL,
    }
    active = {"basis": BillingBasis.INTERNAL, "plan_assigned_at": day(0)}
    facts = active if step["billing"] == "active" else stopped
    snapshot = EntitlementSnapshot(
        tenant_id=TENANT,
        snapshot_version=step["snapshot_version"],
        plan_version_id=f"{step['plan']}@1",
        facts=BillingFacts.model_validate(facts),
        updated_at=day(1),
    )
    await store.transact_write([{"Put": store.put_request(entitlement_snapshot_to_item(snapshot))}])


async def _vector_step(store: DynamoBillingStore, step: Mapping[str, Any]) -> str:
    held = await entitlements(store)
    name = step["reservation_id"]
    if step["operation"] == "reserve":
        request = SmsRequest(step["country"], frozenset(SmsCountry), step["price_minor"])
        result = await store.reserve_sms_budget(TENANT, PERIOD, name, held, request, at=AT)
        return "ok" if isinstance(result, SmsLedger) else result.value
    ledger = await store.get_sms_ledger(TENANT, PERIOD, name)
    assert ledger is not None
    try:
        if step["operation"] == "start":
            started = await store.start_sms_call(ledger, held, at=AT)
            return "ok" if isinstance(started, SmsLedger) else started.value
        moves: Mapping[str, Callable[[SmsLedger], SmsLedger]] = {
            "release": release_before_call,
            "accepted": record_accepted,
            "ambiguous": record_ambiguous,
            "not_charged": record_not_charged,
            "settle": lambda item: settle_cost(item, step["actual_minor"]),
        }
        moved = moves[step["operation"]](ledger)
        await store.save_sms_ledger(moved, expected=ledger)
    except ConflictError:
        return "conflict"
    return "ok"


async def every_sms_vector_holds_on_the_store(world: DynamoWorld) -> None:
    store = world.store()
    for scenario in SMS_VECTORS["scenarios"]:
        await _clear(world, store)
        plan = scenario["plan_version_id"].removesuffix("@1")
        await _seed_snapshot(store, {"plan": plan, "billing": "active", "snapshot_version": 1})
        for step in scenario["steps"]:
            where = (scenario["name"], step)
            if step["operation"] == "align":
                await _seed_snapshot(store, step)
                continue
            assert await _vector_step(store, step) == step["outcome"], where
            stored = await store.get_sms_budget_period(TENANT, PERIOD)
            expected = SmsBudgetPeriod.model_validate(step["period"])
            realigned = stored is not None and step["operation"] == "reserve"
            compared = SMS_TOTALS + (SMS_LIMITS if realigned else ())
            assert [getattr(stored, name, 0) for name in compared] == [
                getattr(expected, name) for name in compared
            ], where
            ledger = await store.get_sms_ledger(TENANT, PERIOD, step["reservation_id"])
            reservation = None if ledger is None else ledger.reservation.model_dump(mode="json")
            assert reservation == step.get("reservation"), where


async def _clear(world: DynamoWorld, store: DynamoBillingStore) -> None:
    for prefix in ("SMS_", "BILLING#"):
        for row in store.query_prefix_sync(f"TENANT#{TENANT}", prefix, consistent=True):
            key = store.serialize_item({"PK": row["PK"], "SK": row["SK"]})
            world.client.delete_item(TableName=world.domain_table, Key=key)


async def a_receipt_keeps_its_exact_expiry_and_a_numeric_ttl(world: DynamoWorld) -> None:
    store = world.store()
    expires_at = day(30) + timedelta(microseconds=1)
    receipt = ExternalProviderEventReceipt(
        provider="provider",
        event_id="evt_1",
        event_type="invoice.paid",
        status=ProviderEventStatus.FAILED,
        received_at=day(0),
        expires_at=expires_at,
        error_code="provider_unavailable",
    )
    assert await store.record_event_receipt(receipt)
    row = await store.get_item(
        {"PK": "BILLING_EVENT#provider#evt_1", "SK": "META"}, consistent=True
    )
    assert row is not None and row["expires_at"] == int(day(30).timestamp()) + 1
    assert await store.get_event_receipt("provider", "evt_1") == receipt
    processed = receipt.model_copy(
        update={"status": ProviderEventStatus.PROCESSED, "error_code": None}
    )
    await store.settle_event_receipt(processed)
    assert await store.get_event_receipt("provider", "evt_1") == processed
    with pytest.raises(ConflictError):
        await store.settle_event_receipt(receipt)
    assert await store.get_event_receipt("provider", "evt_1") == processed


DYNAMO_BILLING_CONTRACT: tuple[Callable[[DynamoWorld], Awaitable[None]], ...] = (
    concurrent_creates_stop_at_the_limit,
    concurrent_releases_all_succeed,
    a_create_loses_against_an_entitlement_change,
    a_recount_refuses_a_replace_between_its_pages,
    a_stale_snapshot_version_is_not_reused,
    the_audit_event_is_written_with_the_change_or_not_at_all,
    sms_writes_check_the_snapshot_in_their_transaction,
    a_reservation_loses_against_a_suspension,
    a_reservation_loses_against_a_downgrade,
    a_start_loses_against_a_suspension,
    a_start_loses_against_a_downgrade,
    a_denial_that_realigns_loses_against_a_release,
    a_stale_denial_is_a_conflict,
    every_sms_vector_holds_on_the_store,
    a_receipt_keeps_its_exact_expiry_and_a_numeric_ttl,
)
