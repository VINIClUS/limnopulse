import asyncio
from typing import Any

import pytest

from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    BillingAccount,
    InvoiceState,
    ProviderEvidence,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.repositories.billing import TenantPage
from limnopulse_workers.services.billing_outcomes import PassResult
from tests.support.billing_strategies import CUSTOMER, TENANT, day, invoice, subscription
from tests.support.billing_strategies import trial_account as linked_trial
from tests.support.billing_worker_world import BillingWorkerWorld

PAID = subscription(invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1))
RESULTS = "billing_tenants_reconciled_total"
AGE = "billing_oldest_reconciliation_age_seconds"
UNREAD = "billing_unread_accounts"


def tenant(name: str, customer: str | None = None) -> BillingAccount:
    return linked_trial(customer).model_copy(update={"tenant_id": name})


def crowd(*names: str) -> BillingWorkerWorld:
    world = BillingWorkerWorld(PAID)
    for name in names:
        world.store.add_account(tenant(name))
    world.at_day(2)
    return world


@pytest.mark.asyncio
async def test_a_pass_reconciles_and_recounts_every_registered_tenant() -> None:
    world = crowd("tenant-2", "tenant-3", "tenant-4", "tenant-5")
    world.store.counted[("tenant-4", QuotaDimension.DEVICES)] = 7

    assert await world.billing_pass().run() is PassResult.COMPLETED

    assert world.account.plan_version_id == "farm@1"
    assert len(world.store.counters) == 5 * len(COUNTED_DIMENSIONS)
    assert all(counter.initialized for counter in world.store.counters.values())
    assert world.store.counters[("tenant-4", QuotaDimension.DEVICES)].used == 7
    assert world.metrics.values(AGE) == [0]
    assert world.marks == 5


@pytest.mark.asyncio
async def test_a_tenant_that_fails_does_not_stop_the_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = crowd("tenant-0", "tenant-2")
    world.store.add_account(tenant("tenant-0", "cus_gone"))
    measure = world.store.measure_usage

    async def fail_once(tenant_id: str, dimension: QuotaDimension) -> object:
        if (tenant_id, dimension) == ("tenant-0", QuotaDimension.SITES):
            raise RuntimeError("the store is gone")
        return await measure(tenant_id, dimension)

    monkeypatch.setattr(world.store, "measure_usage", fail_once)

    assert await world.billing_pass().run() is PassResult.COMPLETED

    assert world.metrics.labelled(RESULTS, "result") == ["provider_refused", "saved", "unchanged"]
    assert world.store.accounts["tenant-0"] == tenant("tenant-0", "cus_gone")
    assert ("tenant-0", QuotaDimension.SITES) not in world.store.counters
    assert ("tenant-0", QuotaDimension.DEVICES) in world.store.counters
    assert world.metrics.values(AGE) == [2 * 86_400]


@pytest.mark.asyncio
async def test_a_pass_over_its_budget_continues_after_the_last_tenant() -> None:
    names = ["tenant-2", "tenant-3", "tenant-4"]
    world = crowd(*names)
    visited: list[str] = []
    read = world.store.get_billing_account

    async def note(tenant_id: str) -> BillingAccount | None:
        if not visited or visited[-1] != tenant_id:
            visited.append(tenant_id)
            world.monotonic += 10
        return await read(tenant_id)

    world.store.get_billing_account = note  # type: ignore[method-assign]
    current = world.billing_pass(budget_seconds=15)

    assert await current.run() is PassResult.PARTIAL
    assert visited == [TENANT, "tenant-2"]
    assert world.metrics.values(AGE) == []
    assert await current.run() is PassResult.COMPLETED
    assert visited == [TENANT, *names]
    assert len(world.metrics.values(AGE)) == 1
    assert await current.run() is PassResult.PARTIAL
    assert visited[-2:] == [TENANT, "tenant-2"]


@pytest.mark.asyncio
async def test_the_age_is_that_of_the_oldest_customer_whose_reconciliation_fails() -> None:
    world = crowd()
    await world.billing_pass().run()
    world.provider.customers.clear()
    world.at_day(9)

    await world.billing_pass().run()

    assert world.metrics.values(AGE) == [0, 7 * 86_400]
    assert world.account.reconciled_at == day(2)


@pytest.mark.asyncio
async def test_a_registry_that_cannot_be_read_fails_the_pass_only() -> None:
    world = crowd()

    async def fail(*, cursor: str | None, limit: int) -> TenantPage:
        raise RuntimeError("the store is gone")

    world.store.list_billed_tenants = fail  # type: ignore[method-assign]

    assert await world.billing_pass().run() is PassResult.FAILED
    assert world.metrics.labelled("billing_passes_total", "result") == ["failed"]


@pytest.mark.asyncio
async def test_a_pass_without_a_provider_recounts_and_retrieves_nothing() -> None:
    world = BillingWorkerWorld(PAID, with_provider=False)
    world.store.counted[(TENANT, QuotaDimension.DEVICES)] = 2
    before = world.account

    assert await world.billing_pass().run() is PassResult.COMPLETED

    assert world.probe.calls == 0
    assert world.account == before
    assert world.store.counters[(TENANT, QuotaDimension.DEVICES)].used == 2


@pytest.mark.asyncio
async def test_a_stop_in_a_pass_uses_objects_of_that_pass() -> None:
    world = crowd()
    await world.billing_pass().run()
    seen: list[ProviderEvidence] = []
    canceled = PAID.model_copy(update={"ended_at": day(10), "end_reason": "customer"})
    world.show(type(PAID).model_validate(dict(canceled)))
    world.at_day(40)
    retrieve = world.provider.retrieve_evidence

    async def note(customer: str) -> ProviderEvidence:
        assert customer == CUSTOMER
        seen.append(await retrieve(customer))
        return seen[-1]

    world.provider.retrieve_evidence = note  # type: ignore[method-assign]

    await world.billing_pass().run()

    assert [found.retrieved_at for found in seen] == [day(40)]
    assert world.account.facts.stopped_at == day(40)


@pytest.mark.parametrize("hangs", ["retrieve_evidence", "measure_usage"])
@pytest.mark.asyncio
async def test_a_tenant_that_hangs_does_not_hold_the_pass(hangs: str) -> None:
    world = crowd("tenant-2")
    target = world.probe if hangs == "retrieve_evidence" else world.store
    real = getattr(target, hangs)

    async def first_tenant_hangs(*args: Any) -> Any:
        if args[0] in (CUSTOMER, TENANT):
            await asyncio.sleep(60)
        return await real(*args)

    setattr(target, hangs, first_tenant_hangs)

    async with asyncio.timeout(20):
        result = await world.billing_pass(tenant_deadline_seconds=0.5).run()

    assert result is PassResult.COMPLETED
    assert ("tenant-2", QuotaDimension.DEVICES) in world.store.counters


@pytest.mark.asyncio
async def test_the_age_starts_again_in_each_round() -> None:
    world = crowd()
    current = world.billing_pass()
    await current.run()
    customers = dict(world.provider.customers)
    world.provider.customers.clear()
    world.at_day(9)
    await current.run()
    world.provider.customers.update(customers)
    world.at_day(10)

    await current.run()

    assert world.metrics.values(AGE) == [0, 7 * 86_400, 0]


@pytest.mark.asyncio
async def test_an_account_that_cannot_be_read_is_counted_and_hides_no_age() -> None:
    world = crowd("tenant-2", "tenant-3")
    current = world.billing_pass()
    await current.run()
    world.provider.customers.clear()
    world.at_day(9)
    read, broken = world.store.get_billing_account, {"tenant-2", "tenant-3"}

    async def fail(tenant_id: str) -> BillingAccount | None:
        if tenant_id in broken:
            raise RuntimeError("the record is broken")
        return await read(tenant_id)

    world.store.get_billing_account = fail  # type: ignore[method-assign]
    await current.run()
    broken.clear()
    await current.run()

    assert world.metrics.values(AGE) == [0, 7 * 86_400, 7 * 86_400]
    assert world.metrics.values(UNREAD) == [0, 2, 0]
