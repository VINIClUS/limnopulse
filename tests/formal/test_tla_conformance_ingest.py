import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    ComponentIngestState,
    SequenceEvent,
    classify_component_sequence,
)
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id

FORMAL = Path(__file__).resolve().parents[2] / "formal" / "tla"
SPEC = FORMAL / "IngestIdempotency.tla"
SAFETY_CFG = FORMAL / "IngestIdempotency.cfg"
DUPLICATES_CFG = FORMAL / "IngestIdempotency.Duplicates.cfg"
LIVENESS_CFG = FORMAL / "IngestIdempotency.Liveness.cfg"
EXPECT_FAIL = FORMAL / "expect-fail"

NO_PREVIOUS = "none"
SAFETY_PROPERTIES = frozenset(
    {
        "AtMostOnceEffect",
        "SingleIngressPerPublish",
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
        "DeterministicIngressId",
    }
)

SQS_RETENTION = timedelta(days=14)

TENANT = "tenant-1"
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


def spec_sequence_table() -> set[tuple[str, str, str]]:
    return literal_tuples(definition_body(spec_text(), "SequenceTruthTable"), _TRIPLE)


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
    assert DUPLICATES_CFG.is_file()
    assert LIVENESS_CFG.is_file()


def test_sequence_events_match_the_python_enum() -> None:
    table = spec_sequence_table()

    assert table
    assert {event for *_, event in table} == {event.value for event in SequenceEvent}


def test_sequence_truth_table_matches_the_python_classifier() -> None:
    assert spec_sequence_table() == python_sequence_table()


def test_the_transition_relation_uses_the_sequence_truth_table() -> None:
    assert len(re.findall(r"\bSequenceTruthTable\b", spec_text())) >= 2


def test_the_spec_has_no_comments() -> None:
    raw = SPEC.read_text(encoding="utf-8")

    assert strip_tla_comments(raw) == raw


@pytest.mark.parametrize("path", [SAFETY_CFG, DUPLICATES_CFG], ids=lambda path: path.name)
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


def test_the_producer_is_modelled_without_the_https_receipt() -> None:
    forbidden = r"\b(receipt|client|http|Claimable|ReceiptTransitions|FirstRequestClaims)\b"

    assert re.search(forbidden, spec_text()) is None


def test_the_duplicates_config_delivers_more_than_one_copy_of_a_publish() -> None:
    assert int(constant_values(DUPLICATES_CFG)["RuleCopies"]) >= 2
    assert int(constant_values(LIVENESS_CFG)["RuleCopies"]) >= 2


def test_the_non_deterministic_id_mutation_duplicates_a_publish() -> None:
    mutation = EXPECT_FAIL / "IngestIdempotency.NonDeterministicIngressId.cfg"
    values = constant_values(mutation)

    assert values["DeterministicIngressId"] == "FALSE"
    assert int(values["RuleCopies"]) >= 2
    assert expected_violation(mutation) == "SingleIngressPerPublish"


def test_the_completion_ledger_outlives_the_queue_retention() -> None:
    assert INGRESS_COMPLETION_TTL > SQS_RETENTION


provider_keys = st.from_regex(r"[a-z][a-z0-9_]{0,15}(\.[a-z0-9_]{1,8}){0,2}", fullmatch=True)
integration_ids = st.uuids().map(lambda value: "di_" + value.hex)
streams = st.sampled_from(ProviderStream)
payloads = st.binary(min_size=1, max_size=256)


@given(provider_keys, integration_ids, streams, payloads)
def test_copies_of_one_publish_share_one_ingress_id(
    provider_key: str, integration_id: str, stream: ProviderStream, payload: bytes
) -> None:
    first = provider_ingress_id(provider_key, integration_id, stream, payload)
    second = provider_ingress_id(provider_key, integration_id, stream, bytes(payload))

    assert first == second


@given(provider_keys, integration_ids, integration_ids, streams, payloads, payloads)
def test_distinct_publishes_get_distinct_ingress_ids(
    provider_key: str,
    first_integration: str,
    second_integration: str,
    stream: ProviderStream,
    first_payload: bytes,
    second_payload: bytes,
) -> None:
    base = provider_ingress_id(provider_key, first_integration, stream, first_payload)

    if first_payload != second_payload:
        assert base != provider_ingress_id(provider_key, first_integration, stream, second_payload)
    if first_integration != second_integration:
        assert base != provider_ingress_id(provider_key, second_integration, stream, first_payload)
    other_stream = next(item for item in ProviderStream if item is not stream)
    assert base != provider_ingress_id(provider_key, first_integration, other_stream, first_payload)
