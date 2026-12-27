import io
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_billing import UsageMeasurement
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    BillingBasis,
    EnforcementMode,
    InvoiceState,
    StopKind,
    open_account,
    reconcile,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.admin import billing
from limnopulse_workers.billing import BillingWorkerSettings
from tests.support.billing_strategies import (
    DAY_ZERO,
    day,
    evidence,
    invoice,
    subscription,
    trial_account,
)
from tests.support.billing_worker_world import CountingBillingStore
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

NOW = day(5)
DEVICES = QuotaDimension.DEVICES


@dataclass
class AdminStore(CountingBillingStore):
    tenants: set[str] = field(default_factory=set)

    async def get_item(
        self, key: dict[str, str], *, consistent: bool = False
    ) -> dict[str, Any] | None:
        assert (key["SK"], consistent) == ("META", True)
        return key if key["PK"].removeprefix("TENANT#") in self.tenants else None


def store_with(*tenants: str) -> AdminStore:
    return AdminStore(tenants=set(tenants))


def inventory(tmp_path: Path, *names: str) -> str:
    path = tmp_path / "tenants.txt"
    path.write_text("".join(f"{name}\n" for name in names), encoding="utf-8")
    return str(path)


async def call(store: AdminStore, *argv: str) -> tuple[int, list[dict[str, Any]]]:
    out = io.StringIO()
    code = await billing.run(argv, store=store, out=out, clock=lambda: NOW)
    return code, [json.loads(line) for line in out.getvalue().splitlines()]


async def backfill(store: AdminStore, path: str, *more: str) -> tuple[int, list[dict[str, Any]]]:
    return await call(store, "backfill", "--inventory", path, "--operator", "ana", *more)


async def ready(tmp_path: Path, *tenants: str) -> tuple[AdminStore, str]:
    store, path = store_with(*tenants), inventory(tmp_path, *tenants)
    code, _ = await backfill(store, path, "--apply")
    assert code == 0
    return store, path


def snapshot_of(store: AdminStore) -> tuple[object, ...]:
    return dict(store.accounts), dict(store.snapshots), dict(store.counters), dict(store.audits)


@pytest.mark.asyncio
async def test_a_backfill_is_a_dry_run_unless_it_is_applied(tmp_path: Path) -> None:
    store, path = store_with("a", "b"), inventory(tmp_path, "a", "b")
    store.counted[("a", DEVICES)] = 3

    code, lines = await backfill(store, path)

    assert code == 0
    assert snapshot_of(store) == ({}, {}, {}, {})
    assert [line["result"] for line in lines[:2]] == ["opened", "opened"]
    assert {line["apply"] for line in lines} == {False}


@pytest.mark.asyncio
async def test_an_applied_backfill_opens_grandfathered_accounts_and_counts(tmp_path: Path) -> None:
    store, path = store_with("a", "b"), inventory(tmp_path, "a", "b")
    store.counted[("a", DEVICES)] = 3
    await store.change("a", DEVICES, -1)

    code, _ = await backfill(store, path, "--apply")

    assert code == 0
    assert store.accounts["a"] == open_account("a", EnforcementMode.AUDIT, NOW)
    assert store.accounts["a"].plan_version_id == "grandfathered@1"
    assert store.snapshots["b"].facts == store.accounts["b"].facts
    counter = store.counters[("a", DEVICES)]
    assert (counter.used, counter.initialized) == (3, True)
    assert len(store.counters) == 2 * len(COUNTED_DIMENSIONS)
    actors = {(event.actor_type.value, event.actor_id) for event in store.audits.values()}
    assert actors == {("operator", "ana")}
    opened = [e.tenant_id for e in store.audits.values() if e.action == "billing.account_opened"]
    assert sorted(opened) == ["a", "b"]


@pytest.mark.parametrize("flags", [("--apply",), ()], ids=["apply", "dry_run"])
@pytest.mark.asyncio
async def test_a_second_backfill_changes_nothing(tmp_path: Path, flags: tuple[str, ...]) -> None:
    store, path = await ready(tmp_path, "a", "b")
    before = snapshot_of(store)

    code, lines = await backfill(store, path, *flags)

    assert (code, snapshot_of(store)) == (0, before)
    assert {line["result"] for line in lines[:-1]} == {"already_billed"}
    assert {result for line in lines[:-1] for result in line["usage"].values()} == {"unchanged"}


@pytest.mark.asyncio
async def test_a_backfill_keeps_an_account_that_was_opened_meanwhile(tmp_path: Path) -> None:
    store, path = store_with("a"), inventory(tmp_path, "a")
    create = store.create_billing_account

    async def lose_the_race(*args: Any, **options: Any) -> None:
        store.add_account(trial_account(None).model_copy(update={"tenant_id": "a"}))
        await create(*args, **options)

    store.create_billing_account = lose_the_race  # type: ignore[method-assign]

    code, lines = await backfill(store, path, "--apply")

    assert (code, lines[0]["result"]) == (0, "already_billed")
    assert store.accounts["a"].plan_version_id == "trial@1"


@pytest.mark.asyncio
async def test_a_backfill_counts_while_writes_continue(tmp_path: Path) -> None:
    store, path = store_with("a"), inventory(tmp_path, "a")
    measure, raced = store.measure_usage, []

    async def race(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        measured = await measure(tenant_id, dimension)
        if dimension is DEVICES and not raced:
            raced.append(1)
            store.counted[(tenant_id, dimension)] = 1
            await store.change(tenant_id, dimension, 1)
        return measured

    store.measure_usage = race  # type: ignore[method-assign]

    assert (await backfill(store, path, "--apply"))[0] == 0
    assert store.counters[("a", DEVICES)].used == 1


@pytest.mark.asyncio
async def test_a_tenant_that_does_not_exist_is_not_billed(tmp_path: Path) -> None:
    store, path = store_with("a"), inventory(tmp_path, "a", "typo")

    code, lines = await backfill(store, path, "--apply")

    assert code == billing.EXIT_PARTIAL
    assert set(store.accounts) == {"a"}
    assert lines[1] == {
        "tenant_id": "typo",
        "apply": True,
        "result": "unknown_tenant",
        "usage": {},
    }


@pytest.mark.asyncio
async def test_a_failing_tenant_does_not_stop_the_backfill(tmp_path: Path) -> None:
    store, path = store_with("a", "b"), inventory(tmp_path, "a", "b")
    create = store.create_billing_account

    async def fail_for_a(account: BillingAccount, *args: Any, **options: Any) -> None:
        if account.tenant_id == "a":
            raise ConflictError("lost")
        await create(account, *args, **options)

    store.create_billing_account = fail_for_a  # type: ignore[method-assign]

    code, lines = await backfill(store, path, "--apply")

    assert code == billing.EXIT_PARTIAL
    assert [line["result"] for line in lines[:2]] == ["failed", "opened"]


async def preflight(store: AdminStore, path: str, *more: str) -> tuple[int, list[dict[str, Any]]]:
    return await call(store, "preflight", "--inventory", path, *more)


@pytest.mark.asyncio
async def test_a_preflight_passes_only_with_the_digest_of_its_own_list(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a", "b")
    before = snapshot_of(store)

    code, lines = await preflight(store, path)
    summary = lines[-1]
    assert (code, summary["passed"], summary["failed"]) == (billing.EXIT_PARTIAL, False, 0)
    assert summary["grandfathered"] == 2
    code, lines = await preflight(store, path, "--acknowledge", summary["digest"])
    assert (code, lines[-1]["passed"]) == (0, True)
    assert snapshot_of(store) == before

    store.add_account(trial_account(None).model_copy(update={"tenant_id": "c"}))
    store.seed_new_tenant("c")
    code, lines = await preflight(store, path, "--acknowledge", summary["digest"])
    assert (code, lines[-1]["acknowledged"]) == (billing.EXIT_PARTIAL, False)
    assert lines[-1]["not_in_inventory"] == 1


def _forget_account(store: AdminStore) -> None:
    del store.accounts["a"]


def _forget_snapshot(store: AdminStore) -> None:
    del store.snapshots["a"]


def _age_snapshot(store: AdminStore) -> None:
    store.snapshots["a"] = store.snapshots["a"].model_copy(update={"plan_version_id": "farm@1"})


def _forget_counter(store: AdminStore) -> None:
    del store.counters[("a", DEVICES)]


def _uninitialize(store: AdminStore) -> None:
    held = store.counters[("a", DEVICES)]
    store.counters[("a", DEVICES)] = held.model_copy(update={"initialized": False})


def _miscount(store: AdminStore) -> None:
    store.counted[("a", DEVICES)] = 9


def _unknown_plan(store: AdminStore) -> None:
    for held in (store.accounts, store.snapshots):
        held["a"] = held["a"].model_copy(  # type: ignore[index]
            update={"plan_version_id": "enterprise@7"}
        )


@pytest.mark.parametrize(
    ("damage", "failures"),
    [
        (_forget_account, ["missing_registration", "missing_account"]),
        (_forget_snapshot, ["missing_snapshot"]),
        (_age_snapshot, ["snapshot_differs"]),
        (_forget_counter, ["devices_uncounted"]),
        (_uninitialize, ["devices_uncounted"]),
        (_miscount, ["devices_miscounted"]),
        (_unknown_plan, ["unknown_plan_version"]),
    ],
)
@pytest.mark.asyncio
async def test_a_preflight_fails_even_when_acknowledged(
    damage: Any, failures: list[str], tmp_path: Path
) -> None:
    store, path = await ready(tmp_path, "a", "b")
    damage(store)

    _, lines = await preflight(store, path)
    code, lines = await preflight(store, path, "--acknowledge", lines[-1]["digest"])

    assert lines[0]["failures"] == failures
    assert (code, lines[-1]["acknowledged"], lines[-1]["passed"]) == (3, True, False)


@pytest.mark.asyncio
async def test_a_write_during_the_count_is_not_a_miscount(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a")
    measure, raced = store.measure_usage, []

    async def race(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        if dimension is DEVICES and not raced:
            raced.append(1)
            measured = await measure(tenant_id, dimension)
            store.counted[(tenant_id, dimension)] = 1
            await store.change(tenant_id, dimension, 1)
            return UsageMeasurement(measured.counter, 1)
        return await measure(tenant_id, dimension)

    store.measure_usage = race  # type: ignore[method-assign]

    _, lines = await preflight(store, path)

    assert lines[0]["failures"] == []


@pytest.mark.asyncio
async def test_a_preflight_lists_who_would_lose_service(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a", "b", "c")
    old = trial_account(None).model_copy(update={"tenant_id": "a"})
    facts = old.facts.model_copy(update={"trial_started_at": day(-20)})
    store.add_account(old.model_copy(update={"facts": facts}))
    store.counted[("b", DEVICES)] = 501
    await store.change("b", DEVICES, 501)

    _, lines = await preflight(store, path)

    assert [line["would_lose_service"] for line in lines[:3]] == [
        ["restricted"],
        ["devices_over_limit"],
        [],
    ]
    assert lines[-1]["would_lose_service"] == 2


@pytest.mark.asyncio
async def test_an_unreadable_record_fails_its_tenant_by_name(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a", "b")
    read = store.get_billing_account

    async def broken(tenant_id: str) -> BillingAccount | None:
        if tenant_id == "a":
            raise ValueError("a record outside the contract")
        return await read(tenant_id)

    store.get_billing_account = broken  # type: ignore[method-assign]

    _, lines = await preflight(store, path)

    assert (lines[0]["tenant_id"], lines[0]["failures"]) == ("a", ["unreadable_record"])
    assert lines[1]["failures"] == []


async def assign(store: AdminStore, plan: str, *more: str) -> tuple[int, list[dict[str, Any]]]:
    return await call(
        store, "assign", "--tenant", "tenant-1", "--plan", plan, "--operator", "ana", *more
    )


def suspended() -> BillingAccount:
    paid = invoice(0, InvoiceState.PAID, first=True, period_end=1, settled=0)
    account = reconcile(trial_account(), evidence(0, subscription(paid)), DAY_ZERO)
    stopped = account.facts.model_copy(
        update={"stopped_at": day(4), "stop_kind": StopKind.SUSPENDED}
    )
    return account.model_copy(update={"facts": stopped})


@pytest.mark.asyncio
async def test_an_assignment_is_a_dry_run_unless_it_is_applied() -> None:
    store = store_with()
    store.add_account(suspended())
    before = snapshot_of(store)

    code, (line,) = await assign(store, "business@1")

    assert (code, line["result"], snapshot_of(store)) == (0, "would_assign", before)
    assert (line["before_status"], line["replaces_subscription"]) == ("suspended", True)


@pytest.mark.asyncio
async def test_an_applied_assignment_clears_the_stop_and_audits_it() -> None:
    store = store_with()
    store.add_account(suspended())

    code, _ = await assign(store, "business@1", "--apply")

    account = store.accounts["tenant-1"]
    assert (code, account.plan_version_id, account.facts.basis) == (
        0,
        "business@1",
        BillingBasis.INTERNAL,
    )
    assert store.snapshots["tenant-1"].snapshot_version == 2
    (audit,) = store.audits.values()
    assert (audit.action, audit.before_status, audit.after_status) == (
        "billing.stop_cleared",
        "suspended",
        "active",
    )
    code, (line,) = await assign(store, "business@1", "--apply")
    assert (code, line["result"], len(store.audits)) == (0, "unchanged", 1)
    await assign(store, "pro@1", "--apply")
    audit = list(store.audits.values())[-1]
    assert (audit.action, audit.before_status, audit.after_status) == (
        "billing.plan_assigned",
        "business@1",
        "pro@1",
    )


@pytest.mark.parametrize(
    ("plan", "known", "reason"),
    [
        ("enterprise@3", True, "unknown_plan_version"),
        ("nonsense", True, "unknown_plan_version"),
        ("farm@1", False, "unknown_tenant"),
    ],
)
@pytest.mark.asyncio
async def test_an_assignment_refuses_what_it_does_not_find(
    plan: str, known: bool, reason: str
) -> None:
    store = store_with()
    if known:
        store.add_account(trial_account())

    code, (line,) = await assign(store, plan, "--apply")

    assert (code, line["reason"]) == (billing.EXIT_PARTIAL, reason)
    assert store.audits == {}


@pytest.mark.asyncio
async def test_an_assignment_that_loses_a_race_is_refused() -> None:
    store = store_with()
    store.add_account(trial_account())
    read = store.get_entitlement_snapshot

    async def move(tenant_id: str, *, consistent: bool = False) -> Any:
        moved = store.accounts[tenant_id].model_copy(update={"version": 9})
        store.accounts[tenant_id] = moved
        return await read(tenant_id, consistent=consistent)

    store.get_entitlement_snapshot = move  # type: ignore[method-assign]

    code, (line,) = await assign(store, "farm@1", "--apply")

    assert (code, line["reason"]) == (billing.EXIT_PARTIAL, "conflict")
    assert store.accounts["tenant-1"].plan_version_id == "trial@1"


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["backfill", "--inventory", "x"],
        ["assign", "--tenant", "a#b", "--plan", "farm@1", "--operator", "ana"],
        ["preflight"],
        ["delete"],
    ],
)
@pytest.mark.asyncio
async def test_a_wrong_command_line_is_refused_without_echo(argv: list[str]) -> None:
    assert await call(store_with(), *argv) == (billing.EXIT_ERROR, [{"error": "usage"}])


@pytest.mark.parametrize("text", ["", "\n\n", "a\na\n", "a#b\n", "a b\n"])
@pytest.mark.asyncio
async def test_a_wrong_inventory_is_refused(text: str, tmp_path: Path) -> None:
    path = tmp_path / "tenants.txt"
    path.write_text(text, encoding="utf-8")

    for path_text in (str(path), str(tmp_path / "absent")):
        found = await preflight(store_with(), path_text)
        assert found == (billing.EXIT_ERROR, [{"error": "inventory"}])


@given(st.sets(st.from_regex(r"[a-z0-9][a-z0-9_-]{0,20}", fullmatch=True), min_size=1))
def test_an_inventory_does_not_depend_on_the_order_of_its_lines(names: set[str]) -> None:
    forward, backward = "\n".join(sorted(names)), "\r\n".join(sorted(names, reverse=True))

    assert billing.parse_inventory(forward) == billing.parse_inventory(backward)
    assert billing.parse_inventory(forward) == tuple(sorted(names))


@given(st.permutations(range(4)), st.sampled_from(["status", "losses", "failures", "listed"]))
def test_the_digest_follows_the_content_and_not_the_order(order: list[int], change: str) -> None:
    reports = [
        billing.TenantReport(f"t{number}", True, "farm@1", "active", (), ()) for number in range(4)
    ]
    changed = {
        "status": billing.TenantReport("t0", True, "farm@1", "grace", (), ()),
        "losses": billing.TenantReport("t0", True, "farm@1", "active", (), ("grace",)),
        "failures": billing.TenantReport("t0", True, "farm@1", "active", ("missing",), ()),
        "listed": billing.TenantReport("t0", False, "farm@1", "active", (), ()),
    }[change]

    assert billing.report_digest([reports[index] for index in order]) == billing.report_digest(
        reports
    )
    assert billing.report_digest([changed, *reports[1:]]) != billing.report_digest(reports)


class Unreachable(IngestionDynamoClient):
    def __getattribute__(self, name: str) -> Any:
        if name in ("get_item", "query"):
            raise ClientError({"Error": {"Code": "ThrottlingException"}}, name)
        return super().__getattribute__(name)


def command_line(path: str) -> dict[str, list[str]]:
    return {
        "assign": ["assign", "--tenant", "a", "--plan", "farm@1", "--operator", "ana", "--apply"],
        "preflight": ["preflight", "--inventory", path],
    }


@pytest.mark.parametrize("command", ["assign", "preflight"])
def test_the_entry_point_reports_a_store_that_does_not_answer(command: str, tmp_path: Path) -> None:
    out = io.StringIO()
    code = billing.main(
        command_line(inventory(tmp_path, "a"))[command],
        settings=BillingWorkerSettings(),
        dynamodb_client=Unreachable(),
        out=out,
    )

    assert code != 0
    assert "Traceback" not in out.getvalue()
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    assert lines[-1] == {"error": "store_unavailable"}


def test_the_entry_point_reads_the_tables_of_the_settings(tmp_path: Path) -> None:
    out = io.StringIO()
    code = billing.main(
        command_line(inventory(tmp_path, "a"))["preflight"],
        settings=BillingWorkerSettings(),
        dynamodb_client=IngestionDynamoClient(),
        out=out,
    )

    assert code == billing.EXIT_PARTIAL
    first, *_ = (json.loads(line) for line in out.getvalue().splitlines())
    assert first["failures"][:3] == ["missing_registration", "missing_account", "missing_snapshot"]


@pytest.mark.asyncio
async def test_a_counter_that_never_settles_fails_the_backfill(tmp_path: Path) -> None:
    store, path = store_with("a"), inventory(tmp_path, "a")
    measure = store.measure_usage

    async def move(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        measured = await measure(tenant_id, dimension)
        if dimension is DEVICES:
            await store.change(tenant_id, dimension, 1)
        return measured

    store.measure_usage = move  # type: ignore[method-assign]

    code, lines = await backfill(store, path, "--apply")

    assert lines[0]["usage"][DEVICES.value] == "conflict"
    assert (code, lines[0]["result"], lines[-1]["failed"]) == (billing.EXIT_PARTIAL, "failed", 1)


@pytest.mark.asyncio
async def test_a_counter_that_never_settles_fails_the_preflight(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a")
    measure = store.measure_usage

    async def move(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        measured = await measure(tenant_id, dimension)
        if dimension is DEVICES:
            await store.change(tenant_id, dimension, 1)
            return UsageMeasurement(measured.counter, 99)
        return measured

    store.measure_usage = move  # type: ignore[method-assign]

    _, lines = await preflight(store, path)

    assert lines[0]["failures"] == ["devices_unstable"]


@pytest.mark.asyncio
async def test_a_preflight_reads_every_page_of_the_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, _ = await ready(tmp_path, "a", "b", "c")
    monkeypatch.setattr(billing, "REGISTRY_PAGE_SIZE", 1)

    _, lines = await preflight(store, inventory(tmp_path, "a", "b"))

    assert [line["tenant_id"] for line in lines[:-1]] == ["a", "b", "c"]
    assert [line["failures"] for line in lines[:-1]] == [[], [], []]
    assert lines[-1]["not_in_inventory"] == 1


@pytest.mark.asyncio
async def test_a_tenant_in_grace_would_lose_service(tmp_path: Path) -> None:
    store, path = await ready(tmp_path, "a")
    paid = invoice(0, InvoiceState.PAID, first=True, period_end=3, settled=0)
    owed = invoice(1, failed=True, period_end=33, due=3)
    account = trial_account()
    for number, invoices in ((0, (paid,)), (3, (paid, owed))):
        account = reconcile(account, evidence(number, subscription(*invoices)), day(number))
    store.add_account(account.model_copy(update={"tenant_id": "a"}))

    _, lines = await preflight(store, path)

    assert (lines[0]["status"], lines[0]["would_lose_service"]) == ("grace", ["grace"])
