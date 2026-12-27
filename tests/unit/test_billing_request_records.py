from datetime import UTC, datetime, timedelta
from typing import Any

from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_billing_requests import (
    plan_change_answer_from_item,
    plan_change_answer_to_item,
    plan_change_from_item,
    plan_change_to_item,
)
from limnopulse_core.domain.plan_change_requests import (
    PlanChange,
    PlanChangeAnswer,
    PlanChangeFailure,
    PlanChangeState,
    PlanChangeTiming,
)
from limnopulse_core.domain.plans import LAUNCH_CATALOG

INSTANTS = st.datetimes(
    min_value=datetime(2020, 1, 1), max_value=datetime(2100, 1, 1), timezones=st.just(UTC)
)
HASHES = st.text("0123456789abcdef", min_size=64, max_size=64)
SHARED: dict[str, st.SearchStrategy[Any]] = {
    "tenant_id": st.from_regex(r"[a-z][a-z0-9-]{0,20}", fullmatch=True),
    "request_hash": HASHES,
    "target_plan_version_id": st.sampled_from([plan.plan_version_id for plan in LAUNCH_CATALOG]),
    "timing": st.sampled_from(PlanChangeTiming),
    "effective_at": INSTANTS,
    "failure": st.none() | st.sampled_from(PlanChangeFailure),
}
CHANGES = st.builds(
    PlanChange,
    **SHARED,
    provider_customer_id=st.from_regex(r"cus_[A-Za-z0-9]{1,20}", fullmatch=True),
    provider_subscription_id=st.from_regex(r"sub_[A-Za-z0-9]{1,20}", fullmatch=True),
    attempt=st.integers(1, 10**9),
    state=st.sampled_from(PlanChangeState),
    failures=st.integers(0, 10**9),
    started_at=INSTANTS,
    lease_until=st.none() | INSTANTS,
    last_ended_at=st.none() | INSTANTS,
    settled_at=st.none() | INSTANTS,
    version=st.integers(1, 10**9),
)
ANSWERS = st.builds(
    PlanChangeAnswer,
    **SHARED,
    state=st.sampled_from([PlanChangeState.APPLIED, PlanChangeState.CLOSED]),
    answered_at=INSTANTS,
    expires_at=INSTANTS,
)


def _through_dynamodb(item: dict[str, Any]) -> dict[str, Any]:
    write, read = TypeSerializer(), TypeDeserializer()
    return {name: read.deserialize(write.serialize(value)) for name, value in item.items()}


@given(CHANGES)
def test_a_plan_change_survives_its_round_trip(change: PlanChange) -> None:
    item = plan_change_to_item(change)
    assert plan_change_from_item(_through_dynamodb(item)) == change
    assert None not in item.values()


@given(ANSWERS)
def test_an_answer_survives_its_round_trip(answer: PlanChangeAnswer) -> None:
    item = plan_change_answer_to_item(answer)
    assert plan_change_answer_from_item(_through_dynamodb(item)) == answer
    assert None not in item.values()


@given(ANSWERS)
def test_the_table_never_drops_an_answer_before_it_expires(answer: PlanChangeAnswer) -> None:
    dropped_at = plan_change_answer_to_item(answer)["expires_at"]
    assert type(dropped_at) is int
    kept = datetime.fromtimestamp(dropped_at, UTC) - answer.expires_at
    assert timedelta(0) <= kept < timedelta(seconds=1)
