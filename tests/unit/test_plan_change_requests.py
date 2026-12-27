from datetime import datetime, timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters import stripe_billing
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import COUNTED_DIMENSIONS, UsageCounter
from limnopulse_core.domain.plan_change_requests import (
    ANSWER_RETENTION,
    QUIET_PERIOD,
    SEND_LEASE,
    SETTLE_AFTER,
    SOLD_PLAN_KEYS,
    Fit,
    PlanChange,
    PlanChangeFailure,
    PlanChangeState,
    PlanChangeTiming,
    answer_of,
    change_timing,
    end_without_answer,
    is_in_effect,
    is_quiet,
    is_running,
    is_settled_by_reading,
    plan_change_request_hash,
    plan_fit,
    plan_key_of,
    settle,
    sold_plan,
    start_sending,
)
from limnopulse_core.domain.plans import LAUNCH_CATALOG, PlanKey, catalog_plan_version
from tests.support.billing_request_kits import HASH_A, plan_change
from tests.support.billing_strategies import DAY_ZERO

CALLS_OF_A_PLAN_CHANGE = 9
SECONDS = st.integers(0, 3_600).map(lambda seconds: DAY_ZERO + timedelta(seconds=seconds))
PLANS = [plan.plan_version_id for plan in LAUNCH_CATALOG]


@st.composite
def _histories(draw: st.DrawFn) -> tuple[PlanChange, datetime]:
    change, at = plan_change(), DAY_ZERO
    for _ in range(draw(st.integers(0, 4))):
        at += timedelta(seconds=draw(st.integers(1, 900)))
        if is_running(change, at):
            change = end_without_answer(change, at, draw(st.none() | FAILURES))
        else:
            change = start_sending(change, at)
    return change, at


FAILURES = st.sampled_from(PlanChangeFailure)


def test_the_lease_outlasts_the_longest_provider_call() -> None:
    tries = 1 + stripe_billing.MAX_NETWORK_RETRIES
    call = stripe_billing.CONNECT_TIMEOUT_SECONDS + stripe_billing.READ_TIMEOUT_SECONDS
    backoff = stripe_billing.MAX_NETWORK_RETRIES * 5.0
    assert timedelta(seconds=CALLS_OF_A_PLAN_CHANGE * (tries * call + backoff)) <= SEND_LEASE


@given(_histories(), SECONDS)
def test_only_one_worker_holds_a_change(history: tuple[PlanChange, datetime], at: datetime) -> None:
    change, _ = history
    if is_running(change, at):
        with pytest.raises(ConflictError):
            start_sending(change, at)
        assert not is_quiet(change, at) and not is_settled_by_reading(change, at)
    else:
        assert is_running(start_sending(change, at), at)


@given(_histories(), SECONDS, st.none() | FAILURES)
def test_an_answered_change_never_moves_again(
    history: tuple[PlanChange, datetime], at: datetime, failure: PlanChangeFailure | None
) -> None:
    change, _ = history
    done = settle(change, failure, at)
    assert (done.state is PlanChangeState.APPLIED) is (failure is None)
    assert done.version == change.version + 1 and done.attempt == change.attempt
    answer = answer_of(done, HASH_A)
    assert (answer.request_hash, answer.state, answer.failure) == (HASH_A, done.state, failure)
    assert (answer.answered_at, answer.expires_at) == (at, at + ANSWER_RETENTION)
    for move in (start_sending, end_without_answer):
        with pytest.raises(ConflictError):
            move(done, at)
    with pytest.raises(ConflictError):
        settle(done, None, at)


@given(_histories())
def test_every_open_change_can_be_closed_in_the_end(
    history: tuple[PlanChange, datetime],
) -> None:
    change, at = history
    later = at + SEND_LEASE + SETTLE_AFTER + QUIET_PERIOD
    assert is_settled_by_reading(change, later) and is_quiet(change, later)


def test_the_provider_key_belongs_to_the_attempt() -> None:
    change = plan_change()
    resumed = start_sending(end_without_answer(start_sending(change, DAY_ZERO), DAY_ZERO), DAY_ZERO)
    assert resumed.provider_key == change.provider_key
    assert plan_change(attempt=2).provider_key != change.provider_key
    assert plan_change("tenant-2").provider_key != change.provider_key


def test_an_open_change_has_no_answer() -> None:
    with pytest.raises(ValueError):
        answer_of(plan_change(), HASH_A)


@given(st.sampled_from(PLANS), st.sampled_from(PlanKey))
def test_the_timing_follows_the_order_of_the_plans(current: str, target: PlanKey) -> None:
    timing = change_timing(current, target)
    key = plan_key_of(current)
    if key not in SOLD_PLAN_KEYS or target not in SOLD_PLAN_KEYS:
        assert timing is None
        return
    back = change_timing(f"{target.value}@1", key)
    expected = {
        PlanChangeTiming.NOW: PlanChangeTiming.PERIOD_END,
        PlanChangeTiming.PERIOD_END: PlanChangeTiming.NOW,
        PlanChangeTiming.KEEP: PlanChangeTiming.KEEP,
    }
    assert timing is not None and back is expected[timing]


def test_each_sold_plan_allows_at_least_as_much_as_the_one_before() -> None:
    limits = [plan.entitlements.devices_max for key in SOLD_PLAN_KEYS if (plan := sold_plan(key))]
    assert limits == sorted(limits) and len(limits) == len(SOLD_PLAN_KEYS)
    assert sold_plan(PlanKey.TRIAL) is sold_plan(PlanKey.ENTERPRISE) is None


@given(
    st.sampled_from(PLANS),
    st.dictionaries(
        st.sampled_from(COUNTED_DIMENSIONS),
        st.none() | st.tuples(st.integers(-5, 3_000), st.booleans()),
    ),
)
def test_only_initialized_counters_within_every_limit_fit(
    plan_version_id: str, used: dict[object, tuple[int, bool] | None]
) -> None:
    plan = catalog_plan_version(plan_version_id)
    assert plan is not None
    counters = {
        dimension: None
        if (value := used.get(dimension)) is None
        else UsageCounter(
            tenant_id="t", dimension=dimension, used=value[0], initialized=value[1], version=1
        )
        for dimension in COUNTED_DIMENSIONS
    }
    fit = plan_fit(plan.entitlements, counters)
    known = [item for item in fit.dimensions if item.used is not None]
    assert len(fit.dimensions) == len(COUNTED_DIMENSIONS)
    exceeded = any(item.used is not None and item.used > item.limit for item in known)
    complete = len(known) == len(COUNTED_DIMENSIONS)
    expected = Fit.EXCEEDS if exceeded else Fit.FITS if complete else Fit.UNKNOWN
    assert fit.fit is expected


def test_an_upgrade_is_in_effect_only_when_it_is_the_plan() -> None:
    now, later = PlanChangeTiming.NOW, PlanChangeTiming.PERIOD_END
    assert is_in_effect("pro@1", now, current="pro@1", scheduled=None)
    assert not is_in_effect("pro@1", now, current="farm@1", scheduled="pro@1")
    assert is_in_effect("starter@1", later, current="farm@1", scheduled="starter@1")
    assert is_in_effect("starter@1", later, current="starter@1", scheduled=None)
    assert not is_in_effect("farm@1", PlanChangeTiming.KEEP, current="farm@1", scheduled="pro@1")


IDEMPOTENCY_KEYS = st.text(
    st.characters(min_codepoint=33, max_codepoint=126), min_size=8, max_size=128
)
REQUESTS = st.tuples(IDEMPOTENCY_KEYS, st.sampled_from(PlanChangeTiming))


@given(REQUESTS, REQUESTS)
def test_a_request_is_named_by_its_key_and_its_timing(
    one: tuple[str, PlanChangeTiming], other: tuple[str, PlanChangeTiming]
) -> None:
    named = plan_change_request_hash(*one)
    assert plan_change(request_hash=named).request_hash == named
    assert (named == plan_change_request_hash(*other)) is (one == other)


@given(IDEMPOTENCY_KEYS)
def test_one_key_names_a_request_for_each_timing(key: str) -> None:
    named = {plan_change_request_hash(key, timing) for timing in PlanChangeTiming}
    assert len(named) == len(PlanChangeTiming)
