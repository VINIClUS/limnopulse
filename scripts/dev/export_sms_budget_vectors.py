import argparse
import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TypedDict

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.plans import LAUNCH_CATALOG, PlanVersion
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

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/sms_budget_vectors.json"
TENANT_ID = "tenant-1"
PERIOD = "2027-01"
READY = frozenset(SmsCountry)
PLANS = {plan.plan_key.value: plan for plan in LAUNCH_CATALOG}


class Step(TypedDict, total=False):
    operation: str
    reservation_id: str
    price_minor: int
    country: str
    entitled: bool
    actual_minor: int
    plan: str


def _reserve(name: str, price: int = 5, country: str = "BR", entitled: bool = True) -> Step:
    return Step(
        operation="reserve",
        reservation_id=name,
        price_minor=price,
        country=country,
        entitled=entitled,
    )


def _step(operation: str, name: str) -> Step:
    return Step(operation=operation, reservation_id=name)


def _settle(name: str, actual: int) -> Step:
    return Step(operation="settle", reservation_id=name, actual_minor=actual)


TRANSITIONS: Mapping[str, Callable[[SmsLedger], SmsLedger]] = {
    "release": release_before_call,
    "start": start_provider_call,
    "accepted": record_accepted,
    "ambiguous": record_ambiguous,
    "not_charged": record_not_charged,
}

SCENARIOS: tuple[tuple[str, str, tuple[Step, ...]], ...] = (
    (
        "failure_before_the_call_releases_both",
        "farm",
        (_reserve("r1"), _step("release", "r1"), _step("release", "r1")),
    ),
    (
        "accepted_keeps_the_reservation_until_the_cost_is_known",
        "farm",
        (
            _reserve("r1"),
            _step("start", "r1"),
            _step("accepted", "r1"),
            _settle("r1", 3),
            _settle("r1", 3),
        ),
    ),
    (
        "ambiguous_keeps_the_reservation",
        "farm",
        (_reserve("r1"), _step("start", "r1"), _step("ambiguous", "r1")),
    ),
    (
        "not_charged_releases_the_money_and_not_the_call",
        "farm",
        (_reserve("r1"), _step("start", "r1"), _step("not_charged", "r1")),
    ),
    (
        "a_started_call_cannot_be_released_or_started_again",
        "farm",
        (_reserve("r1"), _step("start", "r1"), _step("release", "r1"), _step("start", "r1")),
    ),
    (
        "a_cost_above_the_reservation_is_recorded_in_full",
        "farm",
        (_reserve("r1"), _step("start", "r1"), _settle("r1", 9)),
    ),
    (
        "the_tenth_call_is_the_last_of_farm",
        "farm",
        tuple(_reserve(f"r{number}", 1) for number in range(1, 12)),
    ),
    (
        "the_checks_run_in_order",
        "farm",
        (
            _reserve("r1", 6, "AR", False),
            _reserve("r1", 6, "AR"),
            _reserve("r1", 6),
            _reserve("r1", 0),
        ),
    ),
    ("trial_has_no_sms", "trial", (_reserve("r1", 1, "BR", False), _reserve("r1", 1))),
    (
        "a_downgrade_keeps_what_was_used",
        "pro",
        (
            *(_reserve(f"r{number}") for number in range(1, 11)),
            Step(operation="align", plan="farm"),
            _reserve("r11"),
        ),
    ),
)

CHECK_CASES: tuple[tuple[str, dict[str, int]], ...] = (
    ("within_every_limit", {}),
    ("calls_exhausted_before_the_budget", {"calls_started": 10, "monetary_settled_minor": 50}),
    ("reserved_and_started_calls_both_count", {"calls_reserved": 4, "calls_started": 6}),
    ("budget_exhausted", {"monetary_settled_minor": 46}),
    ("budget_filled_exactly", {"monetary_reserved_minor": 20, "monetary_settled_minor": 25}),
)


def _request(step: Step) -> SmsRequest:
    return SmsRequest(
        entitled=step["entitled"],
        destination_country=step["country"],
        ready_countries=READY,
        price_minor=step["price_minor"],
    )


def _apply(
    step: Step, period: SmsBudgetPeriod, reservations: dict[str, SmsReservation]
) -> tuple[str, SmsBudgetPeriod]:
    operation = step["operation"]
    if operation == "align":
        return "ok", align_sms_budget_period(period, PLANS[step["plan"]])
    name = step["reservation_id"]
    if operation == "reserve":
        reserved = reserve_sms(period, name, _request(step))
        if isinstance(reserved, SmsDenial):
            return reserved.value, period
        reservations[name] = reserved.reservation
        return "ok", reserved.period
    ledger = SmsLedger(period, reservations[name])
    try:
        after = (
            settle_cost(ledger, step["actual_minor"])
            if operation == "settle"
            else TRANSITIONS[operation](ledger)
        )
    except ConflictError:
        return "conflict", period
    reservations[name] = after.reservation
    return "ok", after.period


def _scenario(name: str, plan: PlanVersion, steps: tuple[Step, ...]) -> dict[str, object]:
    period = new_sms_budget_period(TENANT_ID, PERIOD, plan)
    reservations: dict[str, SmsReservation] = {}
    trace: list[dict[str, object]] = []
    for step in steps:
        outcome, period = _apply(step, period, reservations)
        reservation = reservations.get(step.get("reservation_id", ""))
        trace.append(
            {
                **step,
                "outcome": outcome,
                "period": period.model_dump(mode="json"),
                "reservation": None if reservation is None else reservation.model_dump(mode="json"),
            }
        )
    return {"name": name, "plan_version_id": plan.plan_version_id, "steps": trace}


def _check_case(name: str, used: dict[str, int]) -> dict[str, object]:
    fresh = new_sms_budget_period(TENANT_ID, PERIOD, PLANS["farm"])
    period = SmsBudgetPeriod.model_validate({**fresh.model_dump(), **used})
    denial = check_sms(period, _request(_reserve("r1")))
    return {
        "name": name,
        "period": period.model_dump(mode="json"),
        "price_minor": 5,
        "country": "BR",
        "entitled": True,
        "denial": None if denial is None else denial.value,
    }


def render() -> str:
    document = {
        "check_order": [denial.value for denial in SmsDenial],
        "ready_countries": sorted(country.value for country in READY),
        "states": [state.value for state in SmsReservationState],
        "transitions": {
            state.value: sorted(target.value for target in targets)
            for state, targets in SMS_RESERVATION_TRANSITIONS.items()
        },
        "checks": [_check_case(name, used) for name, used in CHECK_CASES],
        "scenarios": [_scenario(name, PLANS[plan], steps) for name, plan, steps in SCENARIOS],
    }
    return json.dumps(document, ensure_ascii=False, indent=2) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rendered = render()
    if args.check:
        return int(not OUTPUT_PATH.exists() or OUTPUT_PATH.read_text(encoding="utf-8") != rendered)
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(rendered, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
