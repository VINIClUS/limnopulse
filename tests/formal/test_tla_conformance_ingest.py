import asyncio
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder, ingress_receipt_from_item
from limnopulse_core.domain.ingestion import (
    INGRESS_RECEIPT_TTL,
    ComponentIngestState,
    IngressReceiptAction,
    IngressReceiptState,
    SequenceEvent,
    classify_component_sequence,
    decide_receipt_replay,
    new_ingress_receipt,
)
from limnopulse_core.domain.telemetry_v2 import NormalizationVersions
from limnopulse_ingress.adapters.dynamodb_ingress_receipts import DynamoIngressReceiptRepository
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

FORMAL = Path(__file__).resolve().parents[2] / "formal" / "tla"
SPEC = FORMAL / "IngestIdempotency.tla"
SAFETY_CFG = FORMAL / "IngestIdempotency.cfg"
RECLAIM_CFG = FORMAL / "IngestIdempotency.Reclaim.cfg"
LIVENESS_CFG = FORMAL / "IngestIdempotency.Liveness.cfg"
EXPECT_FAIL = FORMAL / "expect-fail"

ABSENT = "absent"
NO_PREVIOUS = "none"
SAFETY_PROPERTIES = frozenset(
    {
        "AtMostOnceEffect",
        "MonotoneIngestState",
        "ReplayNoop",
        "OutOfOrderNoRegression",
        "NoDeleteBeforeDurable",
    }
)
LIVENESS_PROPERTY = "EveryAcceptedMessageSettles"
GUARDS = frozenset(
    {
        "CompletionLedger",
        "ResolutionHorizon",
        "ConditionalMarks",
        "DeleteAfterDurable",
        "DeadLetterQueue",
    }
)

TABLE = "LimnopulseDomain"
ACCOUNT = "ia_" + "1" * 32
TENANT = "tenant-1"
KEY_SHA = "c" * 64
REQUEST_SHA = "d" * 64
FIRST_INGRESS = "ing_" + "4" * 32
SECOND_INGRESS = "ing_" + "5" * 32
CLAIMED = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
LIVE = CLAIMED + timedelta(minutes=5)
EXPIRED = CLAIMED + INGRESS_RECEIPT_TTL + timedelta(seconds=1)

PREVIOUS_AT = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
PREVIOUS_SEQUENCE = 5
TIME_RELATIONS = {
    "after": PREVIOUS_AT + timedelta(seconds=1),
    "same": PREVIOUS_AT,
    "before": PREVIOUS_AT - timedelta(seconds=1),
}
SEQUENCE_RELATIONS = {
    "next": PREVIOUS_SEQUENCE + 1,
    "skip": PREVIOUS_SEQUENCE + 3,
    "same": PREVIOUS_SEQUENCE,
    "back": PREVIOUS_SEQUENCE - 1,
}

_STRING = r'"([^"\\]*)"'
_PAIR = re.compile(rf"<<\s*{_STRING}\s*,\s*{_STRING}\s*>>")
_TRIPLE = re.compile(rf"<<\s*{_STRING}\s*,\s*{_STRING}\s*,\s*{_STRING}\s*>>")
_CFG_KEYWORDS = (
    "SPECIFICATION",
    "INIT",
    "NEXT",
    "CONSTANT",
    "CONSTANTS",
    "INVARIANT",
    "INVARIANTS",
    "PROPERTY",
    "PROPERTIES",
    "SYMMETRY",
    "CHECK_DEADLOCK",
    "VIEW",
    "CONSTRAINT",
    "CONSTRAINTS",
    "ACTION_CONSTRAINT",
    "ACTION_CONSTRAINTS",
)


def strip_tla_comments(text: str) -> str:
    previous = None
    while previous != text:
        previous = text
        text = re.sub(r"\(\*(?:(?!\(\*)(?!\*\)).)*\*\)", " ", text, flags=re.DOTALL)
    return re.sub(r"\\\*[^\n]*", "", text)


def spec_text() -> str:
    return strip_tla_comments(SPEC.read_text(encoding="utf-8"))


def definition_body(text: str, name: str) -> str:
    bodies = re.findall(
        rf"^{re.escape(name)}\s*==\s*\{{(.*?)\}}\s*$", text, flags=re.MULTILINE | re.DOTALL
    )
    assert len(bodies) == 1, f"{name} must be defined exactly once as a set literal"
    return bodies[0]


def literal_tuples(body: str, pattern: re.Pattern[str]) -> set[tuple[str, ...]]:
    tuples = {match.groups() for match in pattern.finditer(body)}
    leftover = pattern.sub("", body).replace(",", "").strip()
    assert leftover == "", f"the set literal holds more than string tuples: {leftover!r}"
    return tuples


def spec_receipt_transitions() -> set[tuple[str, str]]:
    return literal_tuples(definition_body(spec_text(), "ReceiptTransitions"), _PAIR)


def spec_sequence_table() -> set[tuple[str, str, str]]:
    return literal_tuples(definition_body(spec_text(), "SequenceTruthTable"), _TRIPLE)


def receipt(ingress_id: str, created_at: datetime):
    return new_ingress_receipt(
        integration_account_id=ACCOUNT,
        tenant_id=TENANT,
        key_sha256=KEY_SHA,
        request_sha256=REQUEST_SHA,
        ingress_id=ingress_id,
        received_at=created_at,
        mapping_versions=NormalizationVersions(),
        created_at=created_at,
    )


class ReceiptStore:
    def __init__(self) -> None:
        self.client = IngestionDynamoClient()
        self.repository = DynamoIngressReceiptRepository(TABLE, self.client)
        key = DynamoV2KeyBuilder().ingress_receipt(ACCOUNT, KEY_SHA)
        self.row_key = (key["PK"], key["SK"])

    def row(self) -> tuple[str, str]:
        item = self.client.items.get(self.row_key)
        if item is None:
            return (ABSENT, "")
        stored = ingress_receipt_from_item(item)
        return (stored.state.value, stored.ingress_id)

    async def seed(self, state: str) -> None:
        if state == ABSENT:
            return
        await self.repository.claim_ingress_receipt(receipt(FIRST_INGRESS, CLAIMED), now=CLAIMED)
        if state == IngressReceiptState.ENQUEUED.value:
            await self.repository.mark_ingress_receipt_enqueued(
                ACCOUNT, KEY_SHA, FIRST_INGRESS, at=CLAIMED
            )
        assert self.row()[0] == state

    async def claim_if_admitted(self, now: datetime) -> None:
        current = await self.repository.get_ingress_receipt(ACCOUNT, KEY_SHA)
        action = decide_receipt_replay(current, request_sha256=REQUEST_SHA, now=now)
        if action is IngressReceiptAction.ADMIT:
            await self.repository.claim_ingress_receipt(receipt(SECOND_INGRESS, now), now=now)

    async def mark(self, ingress_id: str) -> None:
        await self.repository.mark_ingress_receipt_enqueued(
            ACCOUNT, KEY_SHA, ingress_id, at=CLAIMED
        )


async def python_receipt_transitions() -> set[tuple[str, str]]:
    states = [ABSENT, *(state.value for state in IngressReceiptState)]
    operations = {
        "claim_live": lambda store: store.claim_if_admitted(LIVE),
        "claim_expired": lambda store: store.claim_if_admitted(EXPIRED),
        "mark_first": lambda store: store.mark(FIRST_INGRESS),
        "mark_other": lambda store: store.mark(SECOND_INGRESS),
    }
    transitions: set[tuple[str, str]] = set()
    for state in states:
        for operation in operations.values():
            store = ReceiptStore()
            await store.seed(state)
            before = store.row()
            await operation(store)
            after = store.row()
            if after != before:
                transitions.add((before[0], after[0]))
    return transitions


def python_sequence_table() -> set[tuple[str, str, str]]:
    table = {(NO_PREVIOUS, NO_PREVIOUS, classify_component_sequence(None, [(PREVIOUS_AT, 1)])[0])}
    state = ComponentIngestState(
        tenant_id=TENANT,
        component_id="cmp_" + "3" * 32,
        device_id="dev-1",
        last_observed_at=PREVIOUS_AT,
        last_observed_sequence=PREVIOUS_SEQUENCE,
    )
    for time_relation, observed_at in TIME_RELATIONS.items():
        for sequence_relation, sequence in SEQUENCE_RELATIONS.items():
            (event,) = classify_component_sequence(state, [(observed_at, sequence)])
            table.add((time_relation, sequence_relation, event.value))
    return {(time, sequence, str(event)) for time, sequence, event in table}


def cfg_entries(path: Path) -> dict[str, list[str]]:
    text = strip_tla_comments(path.read_text(encoding="utf-8"))
    pattern = r"^(" + "|".join(_CFG_KEYWORDS) + r")\b"
    sections: dict[str, list[str]] = {}
    current = None
    for line in text.splitlines():
        match = re.match(pattern, line.strip())
        if match:
            current = match.group(1).rstrip("S") if match.group(1) != "PROPERTIES" else "PROPERTY"
            line = line.strip()[len(match.group(1)) :]
        if current is not None and line.strip():
            sections.setdefault(current, []).append(line.strip())
    return sections


def checked_names(path: Path) -> set[str]:
    sections = cfg_entries(path)
    names = sections.get("INVARIANT", []) + sections.get("PROPERTY", [])
    return {word for line in names for word in line.split()}


def constant_values(path: Path) -> dict[str, str]:
    lines = cfg_entries(path).get("CONSTANT", [])
    pairs = re.findall(r"(\w+)\s*=\s*(\{[^}]*\}|\S+)", " ".join(lines))
    return {name: value.strip() for name, value in pairs}


def guard_values(path: Path) -> dict[str, str]:
    return {name: value for name, value in constant_values(path).items() if name in GUARDS}


def expected_violation(path: Path) -> str | None:
    first_line = path.read_text(encoding="utf-8").splitlines()[0]
    match = re.fullmatch(r"\\\*\s*expect:\s*(\w+)\s*", first_line)
    return None if match is None else match.group(1)


def test_the_spec_and_its_configs_exist() -> None:
    assert SPEC.is_file()
    assert SAFETY_CFG.is_file()
    assert RECLAIM_CFG.is_file()
    assert LIVENESS_CFG.is_file()


def test_receipt_states_match_the_python_enum() -> None:
    transitions = spec_receipt_transitions()

    assert transitions
    states = {state for transition in transitions for state in transition} - {ABSENT}
    assert states == {state.value for state in IngressReceiptState}


def test_receipt_transitions_match_what_the_adapter_allows() -> None:
    assert spec_receipt_transitions() == asyncio.run(python_receipt_transitions())


def test_sequence_events_match_the_python_enum() -> None:
    table = spec_sequence_table()

    assert table
    assert {event for *_, event in table} == {event.value for event in SequenceEvent}


def test_sequence_truth_table_matches_the_python_classifier() -> None:
    assert spec_sequence_table() == python_sequence_table()


@pytest.mark.parametrize("name", ["ReceiptTransitions", "SequenceTruthTable"])
def test_next_uses_each_conformance_operator(name: str) -> None:
    uses = re.findall(rf"\b{name}\b", spec_text())

    assert len(uses) >= 2, f"{name} is defined but never used by the transition relation"


def test_the_spec_has_no_comments() -> None:
    raw = SPEC.read_text(encoding="utf-8")

    assert strip_tla_comments(raw) == raw


@pytest.mark.parametrize("path", [SAFETY_CFG, RECLAIM_CFG], ids=lambda path: path.name)
def test_the_safety_configs_check_every_property_with_every_guard(path: Path) -> None:
    assert checked_names(path) >= SAFETY_PROPERTIES
    assert guard_values(path) == dict.fromkeys(GUARDS, "TRUE")


def test_the_liveness_config_uses_fairness_without_symmetry() -> None:
    sections = cfg_entries(LIVENESS_CFG)

    assert sections.get("SPECIFICATION") == ["Spec"]
    assert LIVENESS_PROPERTY in checked_names(LIVENESS_CFG)
    assert "SYMMETRY" not in sections
    assert guard_values(LIVENESS_CFG) == dict.fromkeys(GUARDS, "TRUE")


def expect_fail_configs() -> list[Path]:
    return sorted(EXPECT_FAIL.glob("IngestIdempotency.*.cfg"))


@pytest.mark.parametrize("prop", sorted(SAFETY_PROPERTIES | {LIVENESS_PROPERTY}))
def test_every_property_has_a_mutation_that_drops_one_guard(prop: str) -> None:
    mutations = [
        path
        for path in expect_fail_configs()
        if checked_names(path) == {prop}
        and expected_violation(path) == prop
        and list(guard_values(path).values()).count("FALSE") == 1
    ]

    assert mutations, f"no expect-fail mutation config checks {prop} alone"


def test_the_current_design_is_kept_as_an_expected_failure() -> None:
    current = EXPECT_FAIL / "IngestIdempotency.Current.cfg"
    values = constant_values(current)

    assert values["CompletionLedger"] == "FALSE"
    assert values["ResolutionHorizon"] == "FALSE"
    assert checked_names(current) >= SAFETY_PROPERTIES
