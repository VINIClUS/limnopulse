import itertools
import re
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

from limnopulse_core.domain.health import (
    CURRENT_HEALTH_POLICY,
    EvidenceCompleteness,
    HealthState,
    assess_component,
)
from limnopulse_core.domain.telemetry_v2 import QualityState, StoredObservation
from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text, string_set
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.health_evidence import CADENCE, NOW, SALINITY, component_evidence, reading

SPEC = FORMAL / "HealthTransitions.tla"
PASSING = sorted(FORMAL.glob("HealthTransitions*.cfg"))
MUTANTS = sorted((FORMAL / "expect-fail").glob("HealthTransitions.*.cfg"))
CONSTANTS = config_constants(FORMAL / "HealthTransitions.cfg")
WINDOW = int(CONSTANTS["WindowSlots"])
FRESH = int(CONSTANTS["FreshSlots"])
ENTER = int(CONSTANTS["EnterRun"])
EXIT = int(CONSTANTS["ExitRun"])
REGAIN = int(CONSTANTS["RegainReceipts"])
MODEL_POLICY = replace(CURRENT_HEALTH_POLICY, evidence_window=CADENCE * WINDOW)
GUARDS = {
    "HysteresisGuard",
    "RegainGuard",
    "ReplayGuard",
    "MissingEvidenceGuard",
    "ReceiptClockGuard",
}
EXAMPLE = re.compile(
    r"<<\s*<<((?:\s*\"\w+\"\s*,?)+)>>\s*,\s*(TRUE|FALSE)\s*,\s*(\d+)\s*,"
    r"\s*(TRUE|FALSE)\s*,\s*\"(\w+)\"\s*>>"
)


def examples() -> list[tuple[tuple[str, ...], bool, int, bool, str]]:
    block = spec_text(SPEC).split("TransitionExamples ==", 1)[1].split("}", 1)[0]
    rows = [
        (
            tuple(re.findall(r'"(\w+)"', slots)),
            stored == "TRUE",
            int(delay),
            reported == "TRUE",
            state,
        )
        for slots, stored, delay, reported, state in EXAMPLE.findall(block)
    ]
    assert len(rows) == block.count("<<<<")
    return rows


def model_reading(kind: str, slot: int, delay: int) -> StoredObservation:
    return reading(
        CADENCE * (WINDOW - 1 - slot),
        metric_key=SALINITY,
        state=QualityState.OUT_OF_RANGE if kind == "bad" else QualityState.VALID,
        replay=kind == "replayed",
        ingested_at=NOW - CADENCE * (WINDOW - 1 - slot - delay),
    )


def visible(slots: tuple[str, ...], delay: int) -> list[tuple[int, str]]:
    return [
        (slot, kind) for slot, kind in enumerate(slots) if kind != "none" and slot + delay < WINDOW
    ]


def code_state(slots: tuple[str, ...], *, stored: bool, reported: bool, delay: int = 0) -> str:
    live = [slot for slot, kind in visible(slots, delay) if kind != "replayed"]
    age = WINDOW - 1 - live[-1] if live else WINDOW
    evidence = component_evidence(
        [model_reading(kind, slot, delay) for slot, kind in visible(slots, delay)],
        last_received_at=NOW - CADENCE * age if live or reported else None,
        completeness=(
            EvidenceCompleteness.COMPLETE if stored else EvidenceCompleteness.UNAVAILABLE
        ),
    )
    return assess_component(evidence, evaluated_at=NOW, policy=MODEL_POLICY).state.value


def last_run(verdicts: list[bool], enter: int, leave: int) -> str:
    result = "undecided"
    for end in range(1, len(verdicts) + 1):
        if end >= enter and not any(verdicts[end - enter : end]):
            result = "entered"
        elif end >= leave and all(verdicts[end - leave : end]):
            result = "clear"
    return result


def spec_state(slots: tuple[str, ...], *, stored: bool, reported: bool, delay: int = 0) -> str:
    live = [slot for slot, kind in visible(slots, delay) if kind != "replayed"]
    if not live:
        return "failed" if reported else "unknown"
    silent = WINDOW - 1 - live[-1] > FRESH
    if not stored:
        return "degraded" if silent else "unknown"
    value = last_run([slots[slot] == "good" for slot in live], ENTER, EXIT)
    gaps = [later - earlier <= FRESH for earlier, later in itertools.pairwise(live)]
    fresh = "entered" if silent else last_run(gaps, 1, REGAIN)
    if value == "entered":
        return "unreliable"
    if fresh == "entered":
        return "degraded"
    return "unknown" if "undecided" in {value, fresh} else "healthy"


def test_the_states_match_the_spec() -> None:
    assert {state.value for state in HealthState} == string_set(SPEC, "HealthStates")
    assert string_set(SPEC, "ReachedStates") == string_set(SPEC, "HealthStates") - {"warning"}


@pytest.mark.parametrize("path", PASSING, ids=lambda path: path.stem)
def test_the_modelled_limits_are_the_policy_limits(path: Path) -> None:
    constants = config_constants(path)

    assert int(constants["FreshSlots"]) * CADENCE == CURRENT_HEALTH_POLICY.freshness_limit
    assert int(constants["EnterRun"]) == CURRENT_HEALTH_POLICY.enter_run
    assert int(constants["ExitRun"]) == CURRENT_HEALTH_POLICY.exit_run
    assert int(constants["RegainReceipts"]) == CURRENT_HEALTH_POLICY.regain_receipts
    assert timedelta(0) < CADENCE * int(constants["WindowSlots"])
    assert CADENCE * int(constants["WindowSlots"]) <= CURRENT_HEALTH_POLICY.evidence_window
    assert {constants[guard] for guard in GUARDS} == {"TRUE"}


@pytest.mark.parametrize(("slots", "stored", "delay", "reported", "expected"), examples())
def test_the_code_reaches_the_state_of_every_spec_example(
    slots: tuple[str, ...], stored: bool, delay: int, reported: bool, expected: str
) -> None:
    assert len(slots) == WINDOW
    assert delay in {0, int(CONSTANTS["LagSlots"])}
    assert code_state(slots, stored=stored, reported=reported, delay=delay) == expected
    assert spec_state(slots, stored=stored, reported=reported, delay=delay) == expected


def test_the_examples_cover_every_kind_of_evidence() -> None:
    covered = {(stored, delay > 0, reported) for _, stored, delay, reported, _ in examples()}

    assert covered == set(itertools.product((True, False), repeat=3))


@pytest.mark.parametrize("stored", [True, False])
@pytest.mark.parametrize("delay", [0, int(CONSTANTS["LagSlots"])])
def test_the_code_follows_the_spec_for_every_short_history(stored: bool, delay: int) -> None:
    different = [
        slots
        for slots in itertools.product(("none", "good", "bad"), repeat=WINDOW)
        if code_state(slots, stored=stored, reported=True, delay=delay)
        != spec_state(slots, stored=stored, reported=True, delay=delay)
    ]

    assert different == []


def test_a_component_that_never_reported_is_unknown_in_both() -> None:
    slots = ("none",) * WINDOW

    assert code_state(slots, stored=True, reported=False) == "unknown"
    assert spec_state(slots, stored=True, reported=False) == "unknown"


def test_every_guard_has_a_mutant_that_removes_it() -> None:
    removed = {
        guard
        for path in MUTANTS
        for guard, value in config_constants(path).items()
        if guard in GUARDS and value == "FALSE"
    }

    assert removed == GUARDS == set(re.findall(r"^\s+(\w+Guard),?$", spec_text(SPEC), re.MULTILINE))


def test_every_reached_state_except_unknown_has_a_reachability_check() -> None:
    reached = {
        match.group(1).lower()
        for path in MUTANTS
        if (match := re.search(r"^\\\* expect: Never(\w+)$", path.read_text(), re.MULTILINE))
    }

    assert reached >= string_set(SPEC, "ReachedStates") - {"unknown"}
