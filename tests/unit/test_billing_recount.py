import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_billing import UsageMeasurement
from limnopulse_core.domain.billing import UsageCounter
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.services.billing_outcomes import RecountResult
from limnopulse_workers.services.billing_recount import (
    RECOUNT_ATTEMPTS,
    Recount,
    UsageRecounter,
    audit_count,
    compare_usage,
)
from tests.support.billing_strategies import DAY_ZERO, TENANT
from tests.support.billing_worker_world import PASS_ORIGIN, CountingBillingStore

SITES = QuotaDimension.SITES


def counter(used: int, *, initialized: bool = True, version: int = 4) -> UsageCounter:
    return UsageCounter(
        tenant_id=TENANT, dimension=SITES, used=used, initialized=initialized, version=version
    )


def counting(stored: UsageCounter | None, counted: int) -> CountingBillingStore:
    store = CountingBillingStore(counted={(TENANT, SITES): counted})
    if stored is not None:
        store.counters[(TENANT, SITES)] = stored
    return store


async def recount(store: CountingBillingStore) -> Recount:
    return await UsageRecounter(store, origin=PASS_ORIGIN, clock=lambda: DAY_ZERO).recount(
        TENANT, SITES
    )


@pytest.mark.parametrize(
    ("stored", "counted", "result", "audit"),
    [
        (None, 3, RecountResult.INITIALIZED, (None, "3")),
        (counter(-2, initialized=False), 3, RecountResult.INITIALIZED, ("-2", "3")),
        (counter(3, initialized=False), 3, RecountResult.INITIALIZED, ("3", "3")),
        (counter(5), 3, RecountResult.REPAIRED, ("5", "3")),
        (counter(5), 1_000_000, RecountResult.REPAIRED, ("5", None)),
        (counter(1_000_000), 999_999, RecountResult.REPAIRED, (None, "999999")),
        (counter(-1_000_000), 1_000_001, RecountResult.REPAIRED, (None, None)),
    ],
)
@pytest.mark.asyncio
async def test_a_wrong_or_uninitialized_counter_is_written_with_its_audit(
    stored: UsageCounter | None,
    counted: int,
    result: RecountResult,
    audit: tuple[str | None, str | None],
) -> None:
    store = counting(stored, counted)

    found = await recount(store)

    assert (found.result, found.counted) == (result, counted)
    saved = store.counters[(TENANT, SITES)]
    assert (saved.used, saved.initialized) == (counted, True)
    (event,) = store.audits.values()
    assert event.action == f"usage.counter_{result.value}"
    assert (event.before_status, event.after_status) == audit
    assert event.resource_id == "sites"


@pytest.mark.asyncio
async def test_a_correct_counter_is_not_written() -> None:
    store = counting(counter(3), 3)

    assert (await recount(store)).result is RecountResult.UNCHANGED
    assert store.counters[(TENANT, SITES)] == counter(3)
    assert store.audits == {}


@pytest.mark.asyncio
async def test_a_change_during_the_count_makes_it_count_again() -> None:
    store = counting(counter(5), 3)
    measure = store.measure_usage
    calls: list[int] = []

    async def race(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        measured = await measure(tenant_id, dimension)
        calls.append(1)
        if len(calls) == 1:
            await store.change(tenant_id, dimension, 1)
            store.counted[(tenant_id, dimension)] = 4
        return measured

    store.measure_usage = race  # type: ignore[method-assign]

    assert await recount(store) == Recount(RecountResult.REPAIRED, 4, 6)
    assert store.counters[(TENANT, SITES)].used == 4
    assert len(store.audits) == 1


@pytest.mark.asyncio
async def test_a_counter_that_always_changes_is_left_for_the_next_pass() -> None:
    store = counting(counter(5), 3)
    measure = store.measure_usage
    calls: list[int] = []

    async def race(tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        measured = await measure(tenant_id, dimension)
        calls.append(1)
        await store.change(tenant_id, dimension, 0)
        return measured

    store.measure_usage = race  # type: ignore[method-assign]

    assert (await recount(store)).result is RecountResult.CONFLICT
    assert len(calls) == RECOUNT_ATTEMPTS
    assert store.audits == {}


@given(st.integers())
def test_an_audited_count_is_the_count_or_nothing(count: int) -> None:
    assert audit_count(count) == (str(count) if abs(count) <= 999_999 else None)


@given(st.integers(), st.booleans(), st.integers(0, 10**9))
def test_only_an_initialized_equal_counter_is_unchanged(
    used: int, initialized: bool, counted: int
) -> None:
    found = compare_usage(UsageMeasurement(counter(used, initialized=initialized), counted))

    assert (found.result is RecountResult.UNCHANGED) is (initialized and used == counted)
