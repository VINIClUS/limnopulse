from datetime import UTC, datetime, timedelta, timezone

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingStatus,
    EnforcementMode,
    SubscriptionEnd,
    effective_status,
    notice_is_due,
    open_account,
    stop_schedule,
)
from limnopulse_core.domain.billing_notices import (
    BILLING_OUTBOX_PREFIX,
    BillingNoticeIntent,
    NoticeStep,
    billing_outbox_id,
    due_notice,
    next_intent,
)
from limnopulse_core.domain.notification_handoff import (
    fixed_instant,
    parse_fixed_instant,
    relay_index_key,
)
from tests.support.billing_strategies import TENANT, billing_facts, day, days, trial_account

INSTANTS = st.datetimes(
    min_value=datetime(1970, 1, 1), max_value=datetime(8999, 1, 1), timezones=st.just(UTC)
)
STEPS = st.sampled_from(NoticeStep)
SUBSCRIBED = BillingFacts(
    basis=BillingBasis.SUBSCRIPTION,
    subscribed_at=day(0),
    last_payment_at=day(0),
    paid_through=day(30),
)


def changed(**facts: object) -> BillingFacts:
    return BillingFacts.model_validate({**dict(SUBSCRIBED), **facts})


@pytest.mark.parametrize(
    ("at", "step", "caused", "effective", "until"),
    [
        (10.9, None, 0, 0, 0),
        (11, NoticeStep.TRIAL_ENDING, 14, 14, 14),
        (13.9, NoticeStep.TRIAL_ENDING, 14, 14, 14),
        (14, NoticeStep.RESTRICTED, 14, 28, 25),
        (24.9, NoticeStep.RESTRICTED, 14, 28, 25),
        (25, NoticeStep.STOP_DUE, 28, 28, 28),
        (26, NoticeStep.STOP_DUE, 28, 29, 29),
        (90, NoticeStep.STOP_DUE, 28, 93, 93),
    ],
)
def test_the_steps_of_a_trial(
    at: float, step: NoticeStep | None, caused: float, effective: float, until: float
) -> None:
    notice = due_notice(trial_account().facts, day(at))

    if step is None:
        assert notice is None
        return
    assert notice is not None
    assert (notice.step, notice.caused_at) == (step, day(caused))
    assert (notice.effective_at, notice.send_until) == (day(effective), day(until))


@pytest.mark.parametrize(
    ("facts", "at", "step", "caused"),
    [
        (SUBSCRIBED, 29, None, 0),
        (changed(unpaid_at=day(30)), 30, NoticeStep.PAYMENT_FAILED, 30),
        (changed(unpaid_at=day(30)), 36.9, NoticeStep.PAYMENT_FAILED, 30),
        (changed(unpaid_at=day(30)), 37, NoticeStep.RESTRICTED, 37),
        (changed(unpaid_at=day(30)), 48, NoticeStep.STOP_DUE, 51),
        (
            changed(ended_at=day(20), end_reason=SubscriptionEnd.CUSTOMER),
            26.9,
            None,
            0,
        ),
        (
            changed(ended_at=day(20), end_reason=SubscriptionEnd.CUSTOMER),
            27,
            NoticeStep.PAID_PERIOD_ENDING,
            30,
        ),
        (changed(ended_at=day(20), end_reason=SubscriptionEnd.CUSTOMER), 30, None, 0),
        (
            changed(ended_at=day(20), end_reason=SubscriptionEnd.OTHER),
            28,
            NoticeStep.PAID_PERIOD_ENDING,
            30,
        ),
        (changed(stopped_at=day(55), stop_kind="suspended"), 60, NoticeStep.STOPPED, 55),
        (changed(stopped_at=day(55), stop_kind="canceled"), 84.9, NoticeStep.STOPPED, 55),
        (changed(stopped_at=day(55), stop_kind="canceled"), 85, None, 0),
        (open_account(TENANT, EnforcementMode.AUDIT, day(0)).facts, 500, None, 0),
    ],
)
def test_the_steps_of_a_subscription(
    facts: BillingFacts, at: float, step: NoticeStep | None, caused: float
) -> None:
    notice = due_notice(facts, day(at))

    assert (None if notice is None else notice.step) is step
    if notice is not None:
        assert notice.caused_at == day(caused)


@given(billing_facts(), days())
def test_a_notice_agrees_with_the_status_and_the_schedule(
    facts: BillingFacts, at: datetime
) -> None:
    notice = due_notice(facts, at)
    schedule = stop_schedule(facts)
    if notice_is_due(facts, at):
        assert notice is not None and notice.step is NoticeStep.STOP_DUE
    if notice is None:
        return
    status = effective_status(facts, at)
    assert at < notice.send_until
    assert notice == due_notice(facts, at)
    match notice.step:
        case NoticeStep.STOP_DUE:
            assert schedule is not None and schedule.needs_notice
            assert notice.caused_at == schedule.due_at
            assert notice.effective_at >= max(schedule.due_at, at + LAUNCH_PERIODS.notice)
        case NoticeStep.STOPPED:
            assert status in (BillingStatus.SUSPENDED, BillingStatus.CANCELED)
        case NoticeStep.RESTRICTED:
            assert status is BillingStatus.RESTRICTED
        case NoticeStep.PAYMENT_FAILED:
            assert status is BillingStatus.GRACE
        case NoticeStep.TRIAL_ENDING:
            assert status is BillingStatus.TRIAL
        case NoticeStep.PAID_PERIOD_ENDING:
            assert status is BillingStatus.ACTIVE


@given(billing_facts(), days(), st.integers(0, 60))
def test_a_repeated_pass_keeps_the_cause_of_a_step(
    facts: BillingFacts, at: datetime, later: int
) -> None:
    first, again = due_notice(facts, at), due_notice(facts, at + timedelta(days=later))

    if first is not None and again is not None and first.step is again.step:
        assert first.caused_at == again.caused_at


@given(STEPS, STEPS, INSTANTS, INSTANTS, st.integers(1, 99), st.integers(1, 99))
def test_an_identity_names_one_tenant_step_cause_and_round(
    step: NoticeStep,
    other_step: NoticeStep,
    cause: datetime,
    other_cause: datetime,
    round_: int,
    other_round: int,
) -> None:
    identity = billing_outbox_id(TENANT, step, cause, round_)
    zone = timezone(timedelta(hours=-3))

    assert identity.startswith(BILLING_OUTBOX_PREFIX)
    assert identity == billing_outbox_id(TENANT, step, cause.astimezone(zone), round_)
    assert identity != billing_outbox_id("tenant-2", step, cause, round_)
    same = (step, cause, round_) == (other_step, other_cause, other_round)
    assert (identity == billing_outbox_id(TENANT, other_step, other_cause, other_round)) == same


@given(INSTANTS)
def test_a_relay_instant_round_trips(value: datetime) -> None:
    assert parse_fixed_instant(fixed_instant(value)) == value


def test_a_relay_instant_is_never_read_as_an_earlier_one() -> None:
    assert parse_fixed_instant("2027-01-01T00:00:00.000000001Z") == datetime(
        2027, 1, 1, 0, 0, 0, 1, tzinfo=UTC
    )
    assert parse_fixed_instant("2027-01-01T23:59:59.999999999Z") == datetime(
        2027, 1, 2, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "value",
    ["2027-01-01T00:00:00Z", "2027-01-01T00:00:00.000000Z", "2027-01-01T00:00:00.000000000", ""],
)
def test_another_instant_format_is_refused(value: str) -> None:
    with pytest.raises(ValueError):
        parse_fixed_instant(value)


@pytest.mark.parametrize("field", ["", "a\0b"])
def test_ambiguous_identity_fields_are_refused(field: str) -> None:
    with pytest.raises(ValueError):
        billing_outbox_id(field, NoticeStep.STOPPED, day(0), 1)
    with pytest.raises(ValueError):
        relay_index_key("INTENT", field, "item", day(0))
    with pytest.raises(ValueError):
        relay_index_key("INTENT", "tenant", field, day(0))


def test_a_naive_instant_and_a_round_below_one_are_refused() -> None:
    with pytest.raises(ValueError):
        fixed_instant(datetime(2027, 1, 1))
    with pytest.raises(ValueError):
        billing_outbox_id(TENANT, NoticeStep.STOPPED, day(0), 0)


def test_the_next_round_starts_after_the_latest_and_never_after_its_last_send() -> None:
    facts = trial_account().facts
    notice = due_notice(facts, day(26))
    assert notice is not None
    first = next_intent(TENANT, notice, None, day(26))
    second = next_intent(TENANT, notice, first, day(26))

    assert (first.round, second.round) == (1, 2)
    assert first.outbox_id != second.outbox_id
    assert first.announces(notice)
    assert first.may_be_sent(day(28.9)) and not first.may_be_sent(day(29))
    cancelled = first.model_copy(update={"cancelled_at": day(27)})
    assert not cancelled.may_be_sent(day(27))
    with pytest.raises(ValidationError):
        BillingNoticeIntent.model_validate({**dict(first), "created_at": day(29)})
