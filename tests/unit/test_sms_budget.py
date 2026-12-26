import json
import sys
from collections.abc import Callable
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.plans import LAUNCH_CATALOG, PlanVersion, catalog_plan_version
from limnopulse_core.domain.sms_budget import (
    SMS_RESERVATION_TRANSITIONS,
    SmsBudgetPeriod,
    SmsCountry,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservation,
    SmsReservationState,
    align_sms_budget_period,
    check_sms,
    new_sms_budget_period,
    record_accepted,
    record_ambiguous,
    record_not_charged,
    release_before_call,
    reserve_sms,
    settle_cost,
    start_provider_call,
)
from scripts.dev import export_sms_budget_vectors as exporter

COMMITTED_JSON = Path(__file__).resolve().parents[2] / "testdata/sms_budget_vectors.json"
State = SmsReservationState
TENANT = "tenant-1"
TOTALS = (
    "calls_reserved",
    "calls_started",
    "monetary_reserved_minor",
    "monetary_settled_minor",
    "monetary_released_minor",
)
TRANSITIONS: dict[SmsReservationState, Callable[[SmsLedger], SmsLedger]] = {
    State.RELEASED: release_before_call,
    State.PROVIDER_CALL_STARTED: start_provider_call,
    State.ACCEPTED: record_accepted,
    State.AMBIGUOUS: record_ambiguous,
    State.NOT_CHARGED: record_not_charged,
    State.SETTLED: lambda ledger: settle_cost(ledger, 3),
}


def _plan(key: str) -> PlanVersion:
    plan = catalog_plan_version(f"{key}@1")
    assert plan is not None
    return plan


def _request(price: int = 5, country: str = "BR", entitled: bool = True) -> SmsRequest:
    return SmsRequest(entitled, country, frozenset(SmsCountry), price)


def _period(key: str = "farm") -> SmsBudgetPeriod:
    return new_sms_budget_period(TENANT, "2027-01", _plan(key))


def _reserved(period: SmsBudgetPeriod | None = None, name: str = "r1") -> SmsLedger:
    ledger = reserve_sms(period or _period(), name, _request())
    assert isinstance(ledger, SmsLedger)
    return ledger


def _totals(ledger: SmsLedger) -> tuple[int, ...]:
    return tuple(getattr(ledger.period, name) for name in TOTALS)


def _in_state(state: SmsReservationState) -> SmsLedger:
    paths = {
        State.RESERVED: (),
        State.RELEASED: (State.RELEASED,),
        State.PROVIDER_CALL_STARTED: (State.PROVIDER_CALL_STARTED,),
        State.ACCEPTED: (State.PROVIDER_CALL_STARTED, State.ACCEPTED),
        State.AMBIGUOUS: (State.PROVIDER_CALL_STARTED, State.AMBIGUOUS),
        State.NOT_CHARGED: (State.PROVIDER_CALL_STARTED, State.NOT_CHARGED),
        State.SETTLED: (State.PROVIDER_CALL_STARTED, State.SETTLED),
    }
    ledger = _reserved()
    for target in paths[state]:
        ledger = TRANSITIONS[target](ledger)
    return ledger


@pytest.mark.parametrize("plan", LAUNCH_CATALOG, ids=lambda plan: plan.plan_version_id)
def test_a_new_period_takes_every_limit_from_the_plan(plan: PlanVersion) -> None:
    period = new_sms_budget_period(TENANT, "2027-01", plan)

    assert period.plan_version_id == plan.plan_version_id
    assert (
        period.message_limit,
        period.monetary_limit_minor,
        period.currency,
        period.max_price_per_message_minor,
    ) == (
        plan.entitlements.sms.monthly_messages_max,
        plan.entitlements.sms.monthly_budget_minor,
        "USD",
        plan.entitlements.sms.max_price_per_message_minor,
    )


@pytest.mark.parametrize(
    ("state", "totals"),
    [
        (State.RESERVED, (1, 0, 5, 0, 0)),
        (State.RELEASED, (0, 0, 0, 0, 5)),
        (State.PROVIDER_CALL_STARTED, (0, 1, 5, 0, 0)),
        (State.ACCEPTED, (0, 1, 5, 0, 0)),
        (State.AMBIGUOUS, (0, 1, 5, 0, 0)),
        (State.NOT_CHARGED, (0, 1, 0, 0, 5)),
        (State.SETTLED, (0, 1, 0, 3, 2)),
    ],
)
def test_each_state_holds_its_part_of_the_budget(
    state: SmsReservationState, totals: tuple[int, ...]
) -> None:
    ledger = _in_state(state)

    assert ledger.reservation.state is state
    assert _totals(ledger) == totals


@pytest.mark.parametrize("target", TRANSITIONS)
@pytest.mark.parametrize("state", State)
def test_only_the_listed_transitions_exist(
    state: SmsReservationState, target: SmsReservationState
) -> None:
    ledger = _in_state(state)
    allowed = target in SMS_RESERVATION_TRANSITIONS.get(state, frozenset())
    if state is target and target is not State.PROVIDER_CALL_STARTED:
        assert TRANSITIONS[target](ledger) == ledger
    elif allowed:
        after = TRANSITIONS[target](ledger)
        assert after.reservation.state is target
        assert after.period.version == ledger.period.version + 1
    else:
        with pytest.raises(ConflictError):
            TRANSITIONS[target](ledger)


def test_a_cost_above_the_reservation_is_recorded_and_blocks_the_next_message() -> None:
    period = _period().model_copy(update={"monetary_settled_minor": 41})
    ledger = settle_cost(start_provider_call(_reserved(period)), 9)

    assert ledger.period.monetary_settled_minor == 50
    assert ledger.period.monetary_released_minor == 0
    assert check_sms(ledger.period, _request(1)) is SmsDenial.BUDGET_EXHAUSTED


def test_a_second_and_different_cost_is_a_conflict() -> None:
    with pytest.raises(ConflictError):
        settle_cost(_in_state(State.SETTLED), 4)
    with pytest.raises(ValueError):
        settle_cost(_in_state(State.ACCEPTED), -1)


def test_a_reservation_of_another_period_is_a_conflict() -> None:
    ledger = _reserved()
    other = new_sms_budget_period(TENANT, "2027-02", _plan("farm"))

    with pytest.raises(ConflictError):
        start_provider_call(SmsLedger(other, ledger.reservation))


@pytest.mark.parametrize(
    ("request_", "used", "denial"),
    [
        (_request(9, "AR", False), {"calls_started": 10}, SmsDenial.NOT_ENTITLED),
        (_request(9, "AR"), {"calls_started": 10}, SmsDenial.COUNTRY_NOT_READY),
        (_request(9), {"calls_started": 10}, SmsDenial.PRICE_ABOVE_CAP),
        (_request(0), {}, SmsDenial.PRICE_ABOVE_CAP),
        (
            _request(),
            {"calls_started": 10, "monetary_settled_minor": 50},
            SmsDenial.CALLS_EXHAUSTED,
        ),
        (_request(), {"monetary_settled_minor": 46}, SmsDenial.BUDGET_EXHAUSTED),
        (_request(), {"monetary_settled_minor": 45}, None),
    ],
)
def test_the_checks_run_in_the_published_order(
    request_: SmsRequest, used: dict[str, int], denial: SmsDenial | None
) -> None:
    assert check_sms(_period().model_copy(update=used), request_) is denial


def test_a_country_that_is_not_ready_is_denied() -> None:
    request = SmsRequest(True, "US", frozenset({SmsCountry.BR}), 5)

    assert check_sms(_period(), request) is SmsDenial.COUNTRY_NOT_READY
    ready = SmsRequest(True, "US", frozenset({SmsCountry.US}), 5)
    assert check_sms(_period(), ready) is None


def test_a_plan_change_replaces_the_limits_and_keeps_the_usage() -> None:
    ledger = start_provider_call(_reserved(_period("pro")))
    aligned = align_sms_budget_period(ledger.period, _plan("farm"))

    assert (aligned.message_limit, aligned.monetary_limit_minor) == (10, 50)
    assert aligned.plan_version_id == "farm@1"
    assert _totals(SmsLedger(aligned, ledger.reservation)) == _totals(ledger)


OPERATIONS = st.lists(
    st.tuples(st.sampled_from(["reserve", *TRANSITIONS]), st.integers(0, 7), st.integers(0, 6)),
    max_size=60,
)


@given(st.sampled_from(["trial", "farm", "pro"]), OPERATIONS)
def test_no_sequence_exceeds_the_budget_or_loses_money(
    key: str, operations: list[tuple[str, int, int]]
) -> None:
    period = _period(key)
    ledgers: list[SmsReservation] = []
    reserved_total = 0
    for operation, target, price in operations:
        started = period.calls_started
        if operation == "reserve":
            result = reserve_sms(period, f"r{len(ledgers)}", _request(price))
            if isinstance(result, SmsLedger):
                period = result.period
                ledgers.append(result.reservation)
                reserved_total += price
        elif ledgers:
            index = target % len(ledgers)
            ledger = SmsLedger(period, ledgers[index])
            state = SmsReservationState(operation)
            try:
                after = (
                    settle_cost(ledger, min(price, ledger.reservation.amount_minor))
                    if state is State.SETTLED
                    else TRANSITIONS[state](ledger)
                )
            except ConflictError:
                continue
            period, ledgers[index] = after.period, after.reservation
        assert period.calls_started >= started
        assert period.calls_reserved + period.calls_started <= period.message_limit
        held = period.monetary_reserved_minor + period.monetary_settled_minor
        assert held <= period.monetary_limit_minor
        assert held + period.monetary_released_minor == reserved_total
        assert period.calls_reserved == sum(item.state is State.RESERVED for item in ledgers)


@pytest.mark.parametrize("state", State)
def test_records_round_trip(state: SmsReservationState) -> None:
    ledger = _in_state(state)

    assert SmsBudgetPeriod.model_validate_json(ledger.period.model_dump_json()) == ledger.period
    assert (
        SmsReservation.model_validate_json(ledger.reservation.model_dump_json())
        == ledger.reservation
    )


def _run_exporter(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["export_sms_budget_vectors.py", *args])
    return exporter.main()


def test_the_committed_vectors_hold_the_published_outcomes() -> None:
    document = json.loads(COMMITTED_JSON.read_text(encoding="utf-8"))
    outcomes = {
        scenario["name"]: [step["outcome"] for step in scenario["steps"]]
        for scenario in document["scenarios"]
    }

    assert document["check_order"] == [
        "sms_not_entitled",
        "sms_country_not_ready",
        "sms_price_above_cap",
        "sms_calls_exhausted",
        "sms_budget_exhausted",
    ]
    assert outcomes == {
        "failure_before_the_call_releases_both": ["ok"] * 3,
        "accepted_keeps_the_reservation_until_the_cost_is_known": ["ok"] * 5,
        "ambiguous_keeps_the_reservation": ["ok"] * 3,
        "not_charged_releases_the_money_and_not_the_call": ["ok"] * 3,
        "a_started_call_cannot_be_released_or_started_again": ["ok"] * 2 + ["conflict"] * 2,
        "a_cost_above_the_reservation_is_recorded_in_full": ["ok"] * 3,
        "the_tenth_call_is_the_last_of_farm": ["ok"] * 10 + ["sms_calls_exhausted"],
        "the_checks_run_in_order": [
            "sms_not_entitled",
            "sms_country_not_ready",
            "sms_price_above_cap",
            "sms_price_above_cap",
        ],
        "trial_has_no_sms": ["sms_not_entitled", "sms_price_above_cap"],
        "a_downgrade_keeps_what_was_used": ["ok"] * 11 + ["sms_calls_exhausted"],
    }
    assert [case["denial"] for case in document["checks"]] == [
        None,
        "sms_calls_exhausted",
        "sms_calls_exhausted",
        "sms_budget_exhausted",
        None,
    ]


def test_the_exporter_detects_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert _run_exporter(monkeypatch, "--check") == 0
    copied = tmp_path / "out" / "sms_budget_vectors.json"
    monkeypatch.setattr(exporter, "OUTPUT_PATH", copied)
    assert _run_exporter(monkeypatch, "--check") == 1
    assert _run_exporter(monkeypatch) == 0
    assert copied.read_bytes() == COMMITTED_JSON.read_bytes()
    copied.write_text(copied.read_text().replace('"message_limit": 10', '"message_limit": 11'))
    assert _run_exporter(monkeypatch, "--check") == 1
