import ast
import asyncio
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.billing import BillingStatus, EnforcementMode
from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    INGRESS_FAILURE_TABLE,
    INGRESS_RETRY_ATTEMPTS,
    PROVIDER_PENDING_MAX_ATTEMPTS,
    ComponentIngestState,
    IngressFailureCategory,
    IngressRecordAction,
    SequenceEvent,
    classify_component_sequence,
)
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id
from limnopulse_stream.options import job_options
from limnopulse_stream.settings import StreamSettings
from limnopulse_workers.services.keyed_retry import record_key
from limnopulse_workers.services.suspension_gate import Admission, SuspensionGate
from tests.support.ingestion_contract_kits import RECEIVED, envelope
from tests.support.provider_ingress_world import (
    MQTT_IDENTITY_HASH,
    NOW,
    ingress_record,
    make_provider_world,
    provider_body,
    reading,
)
from tests.support.suspension_world import FakeEntitlements, standing

FORMAL = Path(__file__).resolve().parents[2] / "formal" / "tla"
SPEC = FORMAL / "IngestIdempotency.tla"
SAFETY_CFG = FORMAL / "IngestIdempotency.cfg"
DUPLICATES_CFG = FORMAL / "IngestIdempotency.Duplicates.cfg"
DEAD_LETTERS_CFG = FORMAL / "IngestIdempotency.DeadLetters.cfg"
LIVENESS_CFG = FORMAL / "IngestIdempotency.Liveness.cfg"
SUSPENSION_CFG = FORMAL / "IngestIdempotency.Suspension.cfg"
SUSPENSION_LIVENESS_CFG = FORMAL / "IngestIdempotency.SuspensionLiveness.cfg"
EXPECT_FAIL = FORMAL / "expect-fail"
ROOT = FORMAL.parents[1]
JOB = ROOT / "packages/stream/src/limnopulse_stream/job.py"
PROCESSOR = ROOT / "packages/workers/src/limnopulse_workers/services/ingest_processor.py"
STREAMS_VECTOR = ROOT / "testdata/infra/streams.json"

NO_PREVIOUS = "none"
SAFETY_PROPERTIES = frozenset(
    {
        "AtMostOnceEffect",
        "SingleIngressPerPublish",
        "MonotoneIngestState",
        "ReplayNoop",
        "OutOfOrderNoRegression",
        "NoCheckpointBeforeDurable",
        "NoSilentTrim",
        "PerKeyOrder",
    }
)
LIVENESS_PROPERTIES = frozenset({"EveryAppendedRecordSettles", "PoisonLeavesTheQueue"})
SUSPENSION_PROPERTIES = frozenset(
    {"CompletedHasEffect", "DropNeedsStop", "DropSparesEarlier", "DropLeavesNoTrace"}
)
GUARDS = frozenset(
    {
        "CompletionLedger",
        "ResolutionHorizon",
        "ConditionalMarks",
        "CheckpointAfterDurable",
        "ArchiveBeforeTrim",
        "AttemptBudget",
        "KeyOrdering",
        "DeterministicIngressId",
        "DropKeepsLedger",
        "FailedReadRetries",
        "StopSparesEarlier",
    }
)

STREAM_RETENTION = timedelta(hours=24)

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


@pytest.mark.parametrize(
    "path",
    [SAFETY_CFG, DUPLICATES_CFG, DEAD_LETTERS_CFG, SUSPENSION_CFG],
    ids=lambda path: path.name,
)
def test_the_safety_configs_check_every_property_with_every_guard(path: Path) -> None:
    assert checked_names(path) >= SAFETY_PROPERTIES
    assert guard_values(path) == dict.fromkeys(GUARDS, "TRUE")


def test_the_liveness_config_uses_fairness_without_symmetry() -> None:
    sections = cfg_entries(LIVENESS_CFG)

    assert sections.get("SPECIFICATION") == ["Spec"]
    assert checked_names(LIVENESS_CFG) == LIVENESS_PROPERTIES
    assert "SYMMETRY" not in sections
    assert guard_values(LIVENESS_CFG) == dict.fromkeys(GUARDS, "TRUE")


def expect_fail_configs() -> list[Path]:
    return sorted(EXPECT_FAIL.glob("IngestIdempotency.*.cfg"))


@pytest.mark.parametrize(
    "prop",
    sorted(
        SAFETY_PROPERTIES | LIVENESS_PROPERTIES | SUSPENSION_PROPERTIES | {"DroppedReadingReturns"}
    ),
)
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
    assert checked_names(current) >= {
        "MonotoneIngestState",
        "ReplayNoop",
        "OutOfOrderNoRegression",
        "NoCheckpointBeforeDurable",
    }
    assert expected_violation(current) == "ReplayNoop"


def test_the_transport_is_modelled_without_sqs_or_the_https_receipt() -> None:
    forbidden = (
        r"\b(sqs|queue url|visibility|receive|receipt|redrive|client|http|"
        r"MaxReceive|DeleteAfterDurable|DeadLetterQueue)\b"
    )

    assert re.search(forbidden, spec_text(), flags=re.IGNORECASE) is None


def test_the_guards_are_declared_constants_of_the_spec() -> None:
    constants = re.search(r"CONSTANTS(.*?)\n\n", spec_text(), flags=re.DOTALL)

    assert constants is not None
    assert GUARDS <= set(re.findall(r"\w+", constants.group(1)))


def spec_record_actions() -> set[str]:
    body = definition_body(spec_text(), "RecordActions")
    return set(re.findall(_STRING, body))


def test_the_spec_record_actions_match_the_python_record_actions() -> None:
    assert spec_record_actions() == {action.value for action in IngressRecordAction}


def test_every_failure_category_maps_onto_a_spec_record_action() -> None:
    assert set(INGRESS_FAILURE_TABLE) == set(IngressFailureCategory)
    actions = {action for _outcome, action in INGRESS_FAILURE_TABLE.values()}

    assert {action.value for action in actions} == spec_record_actions()


def test_a_category_never_both_retries_and_dead_letters_unconditionally() -> None:
    retried = {
        category
        for category, (_outcome, action) in INGRESS_FAILURE_TABLE.items()
        if action is IngressRecordAction.RETRY
    }
    dead_lettered = {
        category
        for category, (_outcome, action) in INGRESS_FAILURE_TABLE.items()
        if action is IngressRecordAction.DEAD_LETTER
    }

    assert retried
    assert dead_lettered
    assert retried.isdisjoint(dead_lettered)


def test_the_attempt_budget_in_the_configs_fits_the_python_budget() -> None:
    assert 1 < PROVIDER_PENDING_MAX_ATTEMPTS < INGRESS_RETRY_ATTEMPTS
    configs = [
        SAFETY_CFG,
        DUPLICATES_CFG,
        DEAD_LETTERS_CFG,
        LIVENESS_CFG,
        SUSPENSION_CFG,
        SUSPENSION_LIVENESS_CFG,
        *expect_fail_configs(),
    ]
    for path in configs:
        assert 2 <= int(constant_values(path)["Attempts"]) <= INGRESS_RETRY_ATTEMPTS


def test_the_liveness_config_holds_a_record_that_always_fails_transiently() -> None:
    values = constant_values(LIVENESS_CFG)

    assert values["Poisoned"] != "{}"
    assert values["AttemptBudget"] == "TRUE"


def test_the_dead_letters_config_has_both_dead_letter_causes() -> None:
    values = constant_values(DEAD_LETTERS_CFG)

    assert values["Poisoned"] != "{}"
    assert values["Permanent"] != "{}"


@pytest.mark.parametrize(
    ("mutation", "guard", "violation"),
    [
        ("CheckpointBeforeDurable", "CheckpointAfterDurable", "NoCheckpointBeforeDurable"),
        ("NoArchive", "ArchiveBeforeTrim", "NoSilentTrim"),
        ("NoArchiveUnsettled", "ArchiveBeforeTrim", "EveryAppendedRecordSettles"),
        ("NoDeadLetter", "AttemptBudget", "PoisonLeavesTheQueue"),
        ("UnorderedRetry", "KeyOrdering", "PerKeyOrder"),
        ("DropWritesLedger", "DropKeepsLedger", "CompletedHasEffect"),
        ("DropLeavesATrace", "DropKeepsLedger", "DropLeavesNoTrace"),
        ("DropNeverReturns", "DropKeepsLedger", "DroppedReadingReturns"),
        ("DropOnFailedRead", "FailedReadRetries", "DropNeedsStop"),
        ("DropReceivedBefore", "StopSparesEarlier", "DropSparesEarlier"),
    ],
)
def test_each_transport_mutation_drops_exactly_its_guard(
    mutation: str, guard: str, violation: str
) -> None:
    path = EXPECT_FAIL / f"IngestIdempotency.{mutation}.cfg"
    guards = guard_values(path)

    assert [name for name, value in guards.items() if value == "FALSE"] == [guard]
    assert expected_violation(path) == violation
    assert checked_names(path) == {violation}


def test_the_duplicates_config_delivers_more_than_one_copy_of_a_publish() -> None:
    assert int(constant_values(DUPLICATES_CFG)["RuleCopies"]) >= 2
    assert int(constant_values(LIVENESS_CFG)["RuleCopies"]) >= 2


def test_the_non_deterministic_id_mutation_duplicates_a_publish() -> None:
    mutation = EXPECT_FAIL / "IngestIdempotency.NonDeterministicIngressId.cfg"
    values = constant_values(mutation)

    assert values["DeterministicIngressId"] == "FALSE"
    assert int(values["RuleCopies"]) >= 2
    assert expected_violation(mutation) == "SingleIngressPerPublish"


def test_the_completion_ledger_outlives_the_stream_retention() -> None:
    assert INGRESS_COMPLETION_TTL > STREAM_RETENTION


def test_key_ordering_is_the_job_keying_every_record_by_its_device_integration() -> None:
    tree = ast.parse(JOB.read_text(encoding="utf-8"))
    (build,) = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "build_environment"
    ]
    keyed = [
        node
        for node in ast.walk(build)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "key_by"
    ]

    assert [ast.unparse(node.args[0]) for node in keyed] == ["record_key"]
    assert record_key('{"device_integration_id": "di_a"}') == "di_a"


def test_checkpoint_after_durable_is_a_retained_checkpoint_the_job_restores(
    tmp_path: Path,
) -> None:
    checkpoint = tmp_path / ("a" * 32) / "chk-3"
    checkpoint.mkdir(parents=True)
    (checkpoint / "_metadata").write_text("x")

    options = job_options(StreamSettings(_env_file=None, telemetry_stream_checkpoint_dir=tmp_path))

    assert options["execution.checkpointing.externalized-checkpoint-retention"] == (
        "RETAIN_ON_CANCELLATION"
    )
    assert options["execution.state-recovery.path"] == str(checkpoint)
    assert options["execution.state-recovery.claim-mode"] == "CLAIM"


def test_archive_before_trim_is_the_archive_reading_the_whole_retained_stream() -> None:
    streams = json.loads(STREAMS_VECTOR.read_text(encoding="utf-8"))["telemetry"]

    assert timedelta(hours=streams["retention_hours"]) == STREAM_RETENTION
    assert streams["archive"]["buffer_interval_seconds"] < STREAM_RETENTION.total_seconds()
    assert streams["archive"]["expiration_days"] * 24 > streams["retention_hours"]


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


def test_only_the_suspension_configs_stop_a_tenant() -> None:
    suspended = {
        path.name
        for path in [*FORMAL.glob("IngestIdempotency*.cfg"), *expect_fail_configs()]
        if constant_values(path)["MaxStops"] != "0"
    }

    assert suspended == {
        "IngestIdempotency.Suspension.cfg",
        "IngestIdempotency.SuspensionLiveness.cfg",
        "IngestIdempotency.DropWritesLedger.cfg",
        "IngestIdempotency.DropLeavesATrace.cfg",
        "IngestIdempotency.DropNeverReturns.cfg",
        "IngestIdempotency.DropOnFailedRead.cfg",
        "IngestIdempotency.DropReceivedBefore.cfg",
        "IngestIdempotency.ReachDropped.cfg",
        "IngestIdempotency.ReachAcceptedAfterDrop.cfg",
        "IngestIdempotency.ReachAcceptedWhileStopped.cfg",
    }


def test_the_suspension_configs_check_the_drop_and_the_return() -> None:
    assert checked_names(SUSPENSION_CFG) >= SUSPENSION_PROPERTIES
    assert cfg_entries(SUSPENSION_LIVENESS_CFG)["SPECIFICATION"] == ["SuspensionSpec"]
    assert checked_names(SUSPENSION_LIVENESS_CFG) == {
        "EveryAppendedRecordSettles",
        "DroppedReadingReturns",
    }
    assert guard_values(SUSPENSION_LIVENESS_CFG) == dict.fromkeys(GUARDS, "TRUE")


SPEC_RECEIVED_AT = {"rA": 2, "rB": 1}


def spec_instant(number: int) -> datetime:
    return PREVIOUS_AT + timedelta(seconds=number)


@pytest.mark.parametrize("stopped", [False, True], ids=["served", "stopped"])
@pytest.mark.parametrize("request_name", sorted(SPEC_RECEIVED_AT))
@pytest.mark.parametrize("status", [BillingStatus.SUSPENDED, BillingStatus.CANCELED])
def test_the_gate_drops_exactly_when_the_spec_calls_a_reading_stopped(
    status: BillingStatus, request_name: str, stopped: bool
) -> None:
    text = spec_text()
    first = re.search(r"FirstReceivedAt == \[rA \|-> (\d+), rB \|-> (\d+)\]", text)
    instant = re.search(r"^StopInstant == (\d+)$", text, flags=re.MULTILINE)
    assert first is not None and instant is not None
    assert dict(zip(("rA", "rB"), map(int, first.groups()), strict=True)) == SPEC_RECEIVED_AT
    assert "stoppedAt # 0 /\\ (StopSparesEarlier => ReceivedAt(s) >= stoppedAt)" in text
    stop_instant, received = int(instant.group(1)), SPEC_RECEIVED_AT[request_name]
    snapshot = standing(
        status if stopped else BillingStatus.ACTIVE, spec_instant(stop_instant), tenant_id=TENANT
    )

    admission = asyncio.run(
        SuspensionGate(FakeEntitlements(snapshot), EnforcementMode.ENFORCE).admission(
            TENANT, received_at=spec_instant(received), at=spec_instant(9)
        )
    )

    assert (admission is Admission.DROP) == (stopped and received >= stop_instant)


def test_a_failed_read_takes_the_retry_of_the_spec_and_a_missing_snapshot_admits() -> None:
    async def admission(entitlements: FakeEntitlements) -> Admission:
        gate = SuspensionGate(entitlements, EnforcementMode.ENFORCE)
        return await gate.admission(TENANT, received_at=PREVIOUS_AT, at=PREVIOUS_AT)

    assert asyncio.run(admission(FakeEntitlements(error=RuntimeError()))) is Admission.RETRY
    assert asyncio.run(admission(FakeEntitlements())) is Admission.ADMIT


@pytest.mark.parametrize("request_name", sorted(SPEC_RECEIVED_AT))
def test_the_processor_drops_retries_and_writes_as_the_spec_says(request_name: str) -> None:
    match = re.search(r"^StopInstant == (\d+)$", spec_text(), flags=re.MULTILINE)
    assert match is not None
    stop, received = int(match.group(1)), SPEC_RECEIVED_AT[request_name]

    async def run() -> None:
        body = provider_body({"observations": [reading(sequence=1)]})
        failed = await make_provider_world(enforcement=EnforcementMode.ENFORCE)
        failed.entitlements.error = RuntimeError()
        retried = await failed.processor.process(ingress_record(body))
        assert retried.action is IngressRecordAction.RETRY
        assert failed.writer.points == [] and failed.store.completions == {}

        world = await make_provider_world(enforcement=EnforcementMode.ENFORCE)
        world.clock[0] = NOW + timedelta(days=2)
        world.entitlements.snapshot = standing(
            BillingStatus.SUSPENDED, RECEIVED + timedelta(seconds=stop - received)
        )
        decided = await world.processor.process(ingress_record(body))
        assert decided.action is IngressRecordAction.DONE
        assert bool(world.writer.points) == (received < stop)
        assert bool(world.store.completions) == (received < stop)

        replay = envelope(
            replay=True, provider_key="mqtt_direct", external_identity_hash=MQTT_IDENTITY_HASH
        )
        world.entitlements.snapshot = standing(
            BillingStatus.SUSPENDED, RECEIVED + timedelta(seconds=stop - received)
        )
        replayed = await world.processor.process(ingress_record(replay.to_json()))
        assert (replayed.category is IngressFailureCategory.REJECTED) == (received >= stop)

    asyncio.run(run())


def test_the_drop_precedes_every_write_of_the_processor() -> None:
    tree = ast.parse(PROCESSOR.read_text(encoding="utf-8"))
    (ingest,) = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_ingest"
    ]
    awaited = [
        ast.unparse(node.value.func)
        for node in sorted(
            (node for node in ast.walk(ingest) if isinstance(node, ast.Await)),
            key=lambda node: (node.lineno, node.col_offset),
        )
        if isinstance(node.value, ast.Call)
    ]

    assert awaited[:2] == ["self.suspension.admission", "self.state.advance_horizons"]


def test_the_archive_outlives_the_ledger() -> None:
    archive = json.loads(STREAMS_VECTOR.read_text(encoding="utf-8"))["telemetry"]["archive"]

    assert timedelta(days=archive["expiration_days"]) > INGRESS_COMPLETION_TTL
