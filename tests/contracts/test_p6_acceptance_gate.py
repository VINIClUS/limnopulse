import ast
import re
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from pydantic import BaseModel
from tests.support.health_world import HEADERS, HealthWorld

from limnopulse_api.api.openapi_contract import iter_effective_api_routes
from limnopulse_api.api.v2.schemas import calibrations as calibration_schemas
from limnopulse_api.api.v2.schemas import health as health_schemas
from limnopulse_core.domain import calibrations, health, ingestion, telemetry_v2
from limnopulse_core.domain.devices_v2 import CapabilityAvailability, CapabilityOperation
from limnopulse_core.domain.health import derive_capability_availability
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.telemetry_v2 import P2_WRITTEN_QUALITY_STATES, QualityState
from tests.contracts.test_p5_acceptance_gate import (
    SKIPPING_MARKERS,
    _dry_run,
    _marks,
    _module_marks,
    _skipping_calls,
    _top_level_tests,
)
from tests.support.go_sources import strip_comments
from tests.support.health_evidence import (
    ACCOUNT,
    COMPONENT,
    DEVICE,
    OXYGEN,
    SALINITY,
    TENANT,
    assessed,
    calibration,
    capability,
    series,
    verdict_series,
)

ROOT = Path(__file__).resolve().parents[2]
DECISIONS = tuple(f"H{number}" for number in range(1, 11))
ADR_GATES = (
    "ADR-004 deterministic health",
    "ADR-004 health hysteresis",
    "ADR-004 capability hysteresis",
    "ADR-006 receive time",
    "ADR-006 replay",
    "ADR-006 sequence state",
    "ADR-008 unknown and overdue calibration",
    "ADR-008 provenance",
    "ADR-008 missing data",
    "ADR-008 indeterminate data and incidents",
    "ADR-008 no certified accuracy",
)
SERVICE_TARGETS = {"tests/ingestion": "verify-ingestion", "tests/influx": "verify-influx"}

HEALTH = "tests/unit/test_health.py"
HEALTH_PROPERTIES = "tests/unit/test_health_properties.py"
HEALTH_SPEC = "tests/formal/test_tla_conformance_health.py"
HEALTH_ROUTES = "tests/api/test_v2_health.py"
HEALTH_SCENARIOS = "tests/ingestion/test_health_scenarios.py"
HEALTH_ALERTS = "tests/ingestion/test_health_alert_regressions.py"
CALIBRATIONS = "tests/unit/test_calibrations.py"
CALIBRATION_ROUTES = "tests/api/test_v2_calibrations.py"
CALIBRATION_STORE = "tests/unit/test_calibration_repository.py"
SUMMARY_ROUTE = "tests/api/test_v2_observation_summary.py"
EVALUATOR = "internal/alertevaluator/state_machine_test.go"
EVALUATOR_RUNNER = "internal/alertevaluator/runner_test.go"
EVALUATOR_QUERY = "internal/alertevaluator/influx/query_test.go"
PANEL_TEXT = "frontend/src/lib/deviceHealth.test.ts"
PANEL = "frontend/src/pages/Dashboard.test.tsx"
THIS = "tests/contracts/test_p6_acceptance_gate.py"


@dataclass(frozen=True)
class Proof:
    path: str
    tests: tuple[str, ...]


EVIDENCE: dict[str, tuple[Proof, ...]] = {
    "H1": (
        Proof(
            HEALTH_ROUTES,
            (
                "test_a_component_with_good_evidence_is_healthy",
                "test_a_device_reports_one_summary_per_component",
                "test_an_account_reports_its_connector_health",
                "test_one_request_reads_the_clock_once",
                "test_a_device_request_makes_a_bounded_number_of_calls",
            ),
        ),
        Proof("tests/unit/test_dynamodb_health_evidence.py", ("test_the_port_only_reads",)),
        Proof("tests/unit/test_no_scan_guard.py", ("test_no_dynamodb_scan_in_application_code",)),
        Proof(
            THIS,
            (
                "test_every_health_route_only_reads",
                "test_the_read_check_catches_a_planted_write",
            ),
        ),
    ),
    "H2": (
        Proof(
            "tests/unit/test_telemetry_quality.py",
            ("test_only_p2_written_states_are_produced_and_confidence_is_always_none",),
        ),
        Proof(
            "tests/unit/test_health_stays_out_of_ingestion.py",
            ("test_nothing_that_writes_telemetry_reaches_the_health_rules",),
        ),
        Proof(HEALTH, ("test_a_device_reports_what_it_does_not_evaluate",)),
        Proof(
            EVALUATOR_QUERY,
            (
                "TestBuildQueryAssetWideMatchesContract",
                "TestBuildQueryComponentScopedAddsComponentFilterAfterAsset",
            ),
        ),
        Proof(SUMMARY_ROUTE, ("test_only_valid_points_reach_the_aggregates_in_one_query",)),
        Proof(
            HEALTH_ALERTS,
            (
                "test_every_plausible_point_is_stored_as_valid_whatever_happened_to_it",
                "test_a_rule_opens_on_the_readings_that_health_finds_fault_with",
            ),
        ),
        Proof(
            THIS,
            (
                "test_only_the_classifier_builds_a_point_quality",
                "test_no_writer_names_a_quality_state_outside_the_policy",
                "test_the_writer_check_catches_a_planted_state",
                "test_the_point_serializer_is_one_of_the_checked_writers",
            ),
        ),
    ),
    "H3": (
        Proof(
            HEALTH_PROPERTIES,
            (
                "test_the_ingest_time_never_changes_the_result",
                "test_replayed_evidence_never_changes_the_result",
                "test_a_clock_correction_inside_the_window_never_changes_the_verdict",
            ),
        ),
        Proof(
            HEALTH_SCENARIOS,
            (
                "test_a_quarantine_replay_never_makes_a_silent_component_look_alive",
                "test_late_messages_are_judged_when_they_arrive_not_when_they_were_measured",
                "test_a_wrong_device_clock_and_its_correction_stay_healthy",
            ),
        ),
    ),
    "H4": (
        Proof(
            "tests/unit/test_provider_contracts.py",
            ("test_the_presence_rule_sql_is_frozen",),
        ),
        Proof(
            "tests/unit/test_aws_iot_rotation.py",
            ("test_a_disconnected_or_foreign_event_never_activates",),
        ),
    ),
    "H5": (
        Proof(
            HEALTH,
            (
                "test_the_frozen_policy_values",
                "test_the_age_of_the_last_reading",
                "test_a_device_is_offline_after_twenty_minutes",
            ),
        ),
        Proof(HEALTH_SPEC, ("test_the_modelled_limits_are_the_policy_limits",)),
    ),
    "H6": (
        Proof(
            HEALTH,
            (
                "test_three_rejected_readings_enter_and_three_good_ones_leave",
                "test_freshness_returns_after_two_receipts_within_the_limit",
                "test_a_metric_that_stops_is_stale_for_seven_days",
                "test_a_declared_metric_is_never_forgotten",
            ),
        ),
        Proof(
            HEALTH_PROPERTIES,
            (
                "test_the_last_run_of_three_decides_and_no_run_is_never_healthy",
                "test_a_buffered_reconnection_needs_two_more_receipts_to_be_fresh",
            ),
        ),
        Proof(HEALTH_SPEC, ("test_the_code_follows_the_spec_for_every_short_history",)),
        Proof(
            HEALTH_SCENARIOS,
            (
                "test_silence_goes_stale_then_offline_then_lost_and_needs_three_receipts_to_return",
                "test_out_of_range_values_enter_and_leave_after_three_consecutive_readings",
            ),
        ),
    ),
    "H7": (
        Proof(
            HEALTH_PROPERTIES,
            (
                "test_incomplete_evidence_is_never_healthy",
                "test_no_evidence_is_never_healthy",
                "test_healthy_means_a_recent_receipt_and_a_complete_result",
            ),
        ),
        Proof(
            HEALTH_ROUTES,
            (
                "test_a_failed_observation_store_leaves_the_durable_answer",
                "test_an_unconfigured_observation_store_leaves_the_durable_answer",
                "test_a_page_as_long_as_the_limit_is_truncated",
            ),
        ),
        Proof(
            PANEL_TEXT,
            ("says that an unknown or unrecognised state lacks evidence",),
        ),
    ),
    "H8": (
        Proof(
            CALIBRATIONS,
            (
                "test_no_record_is_unknown_and_not_overdue",
                "test_a_record_without_validity_lapses_after_ninety_days",
                "test_a_correction_recorded_later_wins_whatever_its_identifier",
            ),
        ),
        Proof(
            CALIBRATION_ROUTES,
            (
                "test_a_calibration_is_recorded_with_the_server_snapshot",
                "test_server_owned_fields_are_refused",
                "test_a_correction_is_a_new_record_listed_first",
            ),
        ),
        Proof(
            "tests/api/test_v2_health_calibration.py",
            ("test_the_health_answer_says_where_each_validity_comes_from",),
        ),
        Proof(CALIBRATION_STORE, ("test_calibration_records_are_append_only",)),
        Proof(
            "tests/unit/test_calibration_eligibility.py",
            (
                "test_the_table_covers_every_combination",
                "test_only_a_live_probe_that_measures_the_metric_is_calibrated",
            ),
        ),
    ),
    "H9": (
        Proof(HEALTH, ("test_overdue_calibration_warns_and_unknown_calibration_does_not",)),
        Proof(HEALTH_ROUTES, ("test_a_recorded_calibration_changes_the_health_answer",)),
        Proof(
            THIS,
            (
                "test_no_health_answer_claims_certified_accuracy",
                "test_the_claim_check_catches_a_planted_claim",
            ),
        ),
        Proof(PANEL_TEXT, ("never speaks of certified accuracy",)),
    ),
    "H10": (Proof(HEALTH, ("test_the_frozen_condition_keys",)),),
    "ADR-004 deterministic health": (
        Proof(
            HEALTH_PROPERTIES,
            (
                "test_reordered_and_duplicated_evidence_gives_the_same_result",
                "test_replayed_evidence_never_changes_the_result",
            ),
        ),
        Proof(
            HEALTH_SCENARIOS,
            (
                "test_a_duplicate_delivery_keeps_one_copy_and_the_verdict_of_a_single_one",
                "test_out_of_order_delivery_gives_the_verdict_of_the_ordered_one",
            ),
        ),
    ),
    "ADR-004 health hysteresis": (
        Proof(HEALTH_PROPERTIES, ("test_alternating_readings_do_not_toggle_the_state",)),
        Proof(HEALTH, ("test_a_connector_does_not_toggle_with_the_newest_mark",)),
        Proof(
            HEALTH_SPEC,
            (
                "test_the_code_follows_the_spec_for_every_short_history",
                "test_every_guard_has_a_mutant_that_removes_it",
            ),
        ),
        Proof(
            HEALTH_SCENARIOS,
            ("test_a_flapping_cadence_stays_stale_instead_of_toggling",),
        ),
    ),
    "ADR-004 capability hysteresis": (
        Proof(HEALTH, ("test_a_read_capability_follows_the_component_health",)),
        Proof(
            HEALTH_PROPERTIES,
            ("test_a_capability_is_available_only_when_declared_readable_and_reporting",),
        ),
        Proof(THIS, ("test_alternating_readings_do_not_toggle_the_capability",)),
    ),
    "ADR-006 receive time": (
        Proof(HEALTH_PROPERTIES, ("test_the_ingest_time_never_changes_the_result",)),
        Proof(HEALTH, ("test_a_late_copy_of_a_reading_does_not_refresh_it",)),
        Proof(
            HEALTH_SCENARIOS,
            ("test_late_messages_are_judged_when_they_arrive_not_when_they_were_measured",),
        ),
    ),
    "ADR-006 replay": (
        Proof(HEALTH_PROPERTIES, ("test_replayed_evidence_never_changes_the_result",)),
        Proof(HEALTH_ROUTES, ("test_a_replay_does_not_hide_a_metric_that_stopped",)),
        Proof(
            HEALTH_SCENARIOS,
            ("test_a_quarantine_replay_never_makes_a_silent_component_look_alive",),
        ),
    ),
    "ADR-006 sequence state": (
        Proof(HEALTH, ("test_a_device_reports_what_it_does_not_evaluate",)),
    ),
    "ADR-008 unknown and overdue calibration": (
        Proof(CALIBRATIONS, ("test_no_record_is_unknown_and_not_overdue",)),
        Proof(HEALTH, ("test_overdue_calibration_warns_and_unknown_calibration_does_not",)),
    ),
    "ADR-008 provenance": (
        Proof(
            CALIBRATIONS,
            (
                "test_a_declared_validity_ends_at_its_instant",
                "test_a_record_without_validity_lapses_after_ninety_days",
            ),
        ),
        Proof(
            CALIBRATION_ROUTES,
            ("test_a_calibration_is_recorded_with_the_server_snapshot",),
        ),
    ),
    "ADR-008 missing data": (
        Proof(
            HEALTH_PROPERTIES,
            ("test_no_evidence_is_never_healthy", "test_silence_never_heals_a_component"),
        ),
        Proof(
            PANEL_TEXT,
            ("says that nothing is wrong only for a healthy device that reports",),
        ),
        Proof(PANEL, ("hides an old good answer when the next request fails",)),
    ),
    "ADR-008 indeterminate data and incidents": (
        Proof(
            EVALUATOR,
            (
                "TestIndeterminateDataNeverOpensOrResolves",
                "TestAbsentValueNeverResolvesActiveIncident",
            ),
        ),
        Proof(EVALUATOR_RUNNER, ("TestRunnerDropsWindowValueOnQueryError",)),
        Proof(HEALTH_ALERTS, ("test_silence_neither_opens_nor_resolves_an_incident",)),
    ),
    "ADR-008 no certified accuracy": (
        Proof(THIS, ("test_no_health_answer_claims_certified_accuracy",)),
        Proof(PANEL_TEXT, ("never speaks of certified accuracy",)),
    ),
}
PROOFS = tuple(
    pytest.param(proof, id=f"{name}-{proof.path}")
    for name, proofs in EVIDENCE.items()
    for proof in proofs
)


def _python_problems(source: str, names: tuple[str, ...]) -> list[str]:
    tree = ast.parse(source)
    tests = _top_level_tests(tree)
    skipped = _module_marks(tree) & SKIPPING_MARKERS or any(
        _skipping_calls(node)
        for node in tree.body
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    )
    problems = ["the module is skipped"] if skipped else []
    for name in names:
        node = tests.get(name)
        if node is None:
            problems.append(f"{name} is missing")
        elif _skipping_calls(node) or any(
            _marks(item) & SKIPPING_MARKERS for item in node.decorator_list
        ):
            problems.append(f"{name} is skipped")
    return problems


def _go_problems(source: str, names: tuple[str, ...]) -> list[str]:
    code = strip_comments(source)
    if re.search(r"^//\s*(?:go:build|\+build)\b", source, re.MULTILINE):
        return ["the file has a build constraint"]
    problems = []
    for name in names:
        found = re.search(
            rf"^func {name}\(t \*testing\.T\) \{{\n(.*?)^\}}", code, re.MULTILINE | re.DOTALL
        )
        if found is None:
            problems.append(f"{name} is missing")
        elif re.search(r"\bt\.Skip", found.group(1)):
            problems.append(f"{name} is skipped")
    return problems


def _frontend_problems(source: str, names: tuple[str, ...]) -> list[str]:
    code = strip_comments(source)
    declared = set(re.findall(r'^\s*it\(\s*"([^"]+)"', code, re.MULTILINE))
    skipped = re.search(
        r"\.(?:skip|skipIf|runIf|only|todo|fails)\b|\bskip\("
        r"|\b(?:skip|only|todo|fails)[\"']?\s*:",
        code,
    )
    return [
        *(["the module is skipped"] if skipped else []),
        *(f"{name} is missing" for name in names if name not in declared),
    ]


def problems_of(root: Path, proof: Proof) -> list[str]:
    path = root / proof.path
    if not path.is_file():
        return [f"{proof.path} is missing"]
    source = path.read_text(encoding="utf-8")
    if path.suffix == ".py":
        return _python_problems(source, proof.tests)
    if path.name.endswith("_test.go"):
        return _go_problems(source, proof.tests)
    if path.name.endswith((".test.ts", ".test.tsx")):
        return _frontend_problems(source, proof.tests)
    return [f"{proof.path} is not a test file"]


def test_every_decision_and_gate_has_evidence_that_needs_no_service() -> None:
    assert tuple(EVIDENCE) == (*DECISIONS, *ADR_GATES)
    for name, proofs in EVIDENCE.items():
        assert any(not item.path.startswith(tuple(SERVICE_TARGETS)) for item in proofs), name
        assert all(item.tests for item in proofs), name


@pytest.mark.parametrize("proof", PROOFS)
def test_every_named_test_exists_and_runs(proof: Proof) -> None:
    assert problems_of(ROOT, proof) == []


@pytest.mark.parametrize(
    ("path", "source", "problem"),
    [
        ("test_a.py", "def test_other() -> None: ...\n", "named is missing"),
        ("test_a.py", "class TestA:\n    def named(self) -> None: ...\n", "named is missing"),
        ("test_a.py", "@pytest.mark.skip\ndef test_named() -> None: ...\n", "named is skipped"),
        ("test_a.py", "def test_named() -> None:\n    pytest.skip()\n", "named is skipped"),
        ("a_test.go", "func TestOther(t *testing.T) {\n}\n", "named is missing"),
        ("a_test.go", "// func TestNamed(t *testing.T) {\n// }\n", "named is missing"),
        ("a_test.go", "func TestNamed(t *testing.T) {\n\tt.Skip()\n}\n", "named is skipped"),
        ("a.test.ts", 'it("other", () => {});\n', "named is missing"),
        ("a.test.ts", '/*\n  it("named", () => {});\n*/\n', "named is missing"),
        (
            "a_test.go",
            "//go:build integration\n\nfunc TestNamed(t *testing.T) {\n}\n",
            "the file has a build constraint",
        ),
        ("a.test.ts", '// it("named", () => {});\n', "named is missing"),
    ],
)
def test_a_missing_or_skipped_test_is_caught(
    tmp_path: Path, path: str, source: str, problem: str
) -> None:
    name = {".py": "test_named", ".go": "TestNamed", ".ts": "named"}[Path(path).suffix]
    (tmp_path / path).write_text(source, encoding="utf-8")

    assert problems_of(tmp_path, Proof(path, (name,))) == [problem.replace("named", name)]


@pytest.mark.parametrize(
    ("path", "source"),
    [
        ("test_a.py", "pytestmark = pytest.mark.skip\ndef test_named() -> None: ...\n"),
        (
            "test_a.py",
            "pytest.skip('no', allow_module_level=True)\ndef test_named() -> None: ...\n",
        ),
        ("test_a.py", "z3 = pytest.importorskip('z3')\ndef test_named() -> None: ...\n"),
        ("a.test.ts", 'describe.skip("all", () => {\n  it("test_named", () => {});\n});\n'),
        ("a.test.ts", 'describe.runIf(ready)("all", () => {\n  it("test_named", () => {});\n});\n'),
        ("a.test.ts", 'it("test_named", (context) => {\n  context.skip();\n});\n'),
        ("a.test.ts", 'it("test_named", ({ skip }) => {\n  skip();\n});\n'),
        ("a.test.ts", 'it("test_named", () => {});\nit.only("other", () => {});\n'),
        *(
            ("a.test.ts", source % option)
            for option in ("skip", "todo", "fails", "only")
            for source in (
                'it("test_named", { %s: true }, () => {});\n',
                'describe("all", { %s: true }, () => {\n  it("test_named", () => {});\n});\n',
            )
        ),
        ("a.test.ts", 'it("test_named", { retry: 1, "skip": !ready }, () => {});\n'),
    ],
)
def test_a_skipped_module_is_caught(tmp_path: Path, path: str, source: str) -> None:
    (tmp_path / path).write_text(source, encoding="utf-8")

    assert problems_of(tmp_path, Proof(path, ("test_named",))) == ["the module is skipped"]


def test_a_missing_file_is_caught(tmp_path: Path) -> None:
    assert problems_of(tmp_path, Proof("test_a.py", ("test_a",))) == ["test_a.py is missing"]


def test_the_evidence_that_needs_services_runs_in_ci() -> None:
    used = {
        folder
        for proofs in EVIDENCE.values()
        for proof in proofs
        for folder in SERVICE_TARGETS
        if proof.path.startswith(f"{folder}/")
    }
    workflow: dict[str, Any] = yaml.load(
        (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )
    commands = {step.get("run") for job in workflow["jobs"].values() for step in job["steps"]}

    assert used == {"tests/ingestion"}
    for folder in used:
        target = SERVICE_TARGETS[folder]
        assert f"make {target}" in commands
        assert any(line.endswith(f"pytest -q {folder}") for line in _dry_run(target))


CLASSIFIER = "packages/workers/src/limnopulse_workers/domain/telemetry_quality.py"
WRITER_PACKAGES = (
    "packages/workers/src/limnopulse_workers",
    "packages/stream/src/limnopulse_stream",
)
POINT_SERIALIZER = "packages/core/src/limnopulse_core/domain/telemetry_v2_schema.py"
FORBIDDEN_STATES = frozenset(QualityState) - P2_WRITTEN_QUALITY_STATES
DELAYED_IS_ALSO_A_FLAG = {"delayed"}


def _refers_to(node: ast.expr, name: str, aliases: set[str]) -> bool:
    if isinstance(node, ast.Attribute):
        return node.attr == name
    return isinstance(node, ast.Name) and node.id in {name, *aliases}


def _aliases(tree: ast.Module, name: str) -> set[str]:
    return {
        item.asname or item.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for item in node.names
        if item.name == name
    }


def quality_offences(relative: str, source: str) -> set[str]:
    tree = ast.parse(source)
    states = _aliases(tree, "QualityState")
    qualities = _aliases(tree, "ObservationQuality")
    written = {state.name for state in P2_WRITTEN_QUALITY_STATES}
    offences = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if _refers_to(node.func, "ObservationQuality", qualities) and relative != CLASSIFIER:
                offences.add("builds ObservationQuality")
            if _refers_to(node.func, "QualityState", states):
                offences.add("builds QualityState from a value")
        if isinstance(node, ast.Attribute) and _refers_to(node.value, "QualityState", states):
            if node.attr not in written:
                offences.add(f"names {node.attr}")
        if isinstance(node, ast.Subscript) and _refers_to(node.value, "QualityState", states):
            key = node.slice.value if isinstance(node.slice, ast.Constant) else "a computed state"
            if key not in written:
                offences.add(f"names {key}")
        if (
            isinstance(node, ast.Constant)
            and node.value in FORBIDDEN_STATES
            and node.value not in DELAYED_IS_ALSO_A_FLAG
        ):
            offences.add(f"writes {node.value}")
    return offences


def writer_offences(root: Path) -> dict[str, set[str]]:
    paths = [
        *(path for package in WRITER_PACKAGES for path in (root / package).rglob("*.py")),
        root / POINT_SERIALIZER,
    ]
    found = {
        path.relative_to(root).as_posix(): quality_offences(
            path.relative_to(root).as_posix(), path.read_text(encoding="utf-8")
        )
        for path in sorted(paths)
    }
    return {relative: offences for relative, offences in found.items() if offences}


def test_only_the_classifier_builds_a_point_quality() -> None:
    builders = {
        path.relative_to(ROOT).as_posix()
        for path in sorted((ROOT / "packages").glob("*/src/**/*.py"))
        if "builds ObservationQuality" in quality_offences("", path.read_text(encoding="utf-8"))
    }

    assert builders == {CLASSIFIER}


def test_no_writer_names_a_quality_state_outside_the_policy() -> None:
    assert (ROOT / CLASSIFIER).is_file()
    assert writer_offences(ROOT) == {}


def test_the_point_serializer_is_one_of_the_checked_writers(tmp_path: Path) -> None:
    planted = tmp_path / POINT_SERIALIZER
    planted.parent.mkdir(parents=True)
    planted.write_text("state = QualityState.SUSPECT\n", encoding="utf-8")

    assert writer_offences(tmp_path) == {POINT_SERIALIZER: {"names SUSPECT"}}


@pytest.mark.parametrize(
    ("planted", "offence"),
    [
        ("state = QualityState.IMPOSSIBLE_JUMP", "names IMPOSSIBLE_JUMP"),
        ("state = telemetry_v2.QualityState.SUSPECT", "names SUSPECT"),
        ("from a import QualityState as State\nstate = State.UNCALIBRATED", "names UNCALIBRATED"),
        ("state = QualityState['IMPOSSIBLE_JUMP']", "names IMPOSSIBLE_JUMP"),
        ("state = QualityState[name]", "names a computed state"),
        ("state = QualityState('valid')", "builds QualityState from a value"),
        ("fields = {'quality_state': 'calibration_unknown'}", "writes calibration_unknown"),
        ("quality = telemetry_v2.ObservationQuality(state=state)", "builds ObservationQuality"),
    ],
)
def test_the_writer_check_catches_a_planted_state(planted: str, offence: str) -> None:
    assert quality_offences("packages/workers/src/planted.py", planted) == {offence}


@pytest.mark.parametrize("start", ["ggg", "bbb"])
@pytest.mark.parametrize("pattern", ["gb", "bg"])
def test_alternating_readings_do_not_toggle_the_capability(start: str, pattern: str) -> None:
    verdicts = start + pattern * 20
    answers = [
        derive_capability_availability(
            capability(), assessed(verdict_series(verdicts[:length], metric_key=SALINITY))
        )
        for length in range(3, len(verdicts) + 1)
    ]
    settled = {
        "ggg": CapabilityAvailability.AVAILABLE,
        "bbb": CapabilityAvailability.UNAVAILABLE,
    }[start]

    assert capability().operation is CapabilityOperation.READ
    assert answers[0] is settled
    changes = [
        later for earlier, later in zip(answers, answers[1:], strict=False) if earlier is not later
    ]
    assert changes in ([], [CapabilityAvailability.UNKNOWN])


CLAIM = re.compile(
    r"certifi(?!cate)|accura"
    r"|(?<!é )precis(?!a de (?:calibração|calibrar|atenção)\b)"
    r"|é precis(?!o (?:\w*[aei]r|pôr)\b)"
    r"|exat|acur|garant|guarant|warrant|aferid|confi[aá]ve",
    re.I,
)
PANEL_SOURCES = (
    "frontend/src/lib/deviceHealth.ts",
    "frontend/src/components/DeviceSection.tsx",
)


def claims(texts: set[str]) -> set[str]:
    return {text for text in texts if CLAIM.search(text)}


def _health_vocabulary() -> set[str]:
    models = {
        value
        for schemas in (health_schemas, calibration_schemas)
        for value in vars(schemas).values()
        if isinstance(value, type)
        and issubclass(value, BaseModel)
        and value.__module__ == schemas.__name__
    }
    states = {
        value
        for module in (health, calibrations, telemetry_v2, ingestion)
        for value in vars(module).values()
        if isinstance(value, type) and issubclass(value, StrEnum) and value is not StrEnum
    }
    assert {
        health_schemas.V2DeviceHealthResponse,
        calibration_schemas.V2CalibrationResponse,
    } <= models
    assert {health.HealthReasonCode, calibrations.CalibrationEvidenceLabel} <= states
    return {
        *(name for model in models for name in model.model_fields),
        *(field.description or "" for model in models for field in model.model_fields.values()),
        *(member.value for state in states for member in state),
    }


def test_no_health_answer_claims_certified_accuracy() -> None:
    panel = {(ROOT / path).read_text(encoding="utf-8") for path in PANEL_SOURCES}

    assert claims(_health_vocabulary()) == set()
    assert claims(panel) == set()


@pytest.mark.parametrize(
    "planted",
    [
        "certified_accuracy",
        "accurate",
        "Leitura precisa",
        "A leitura é precisa",
        "Leitura precisa de oxigênio",
        "Medição precisa de pH",
        "O valor é preciso",
        "Alta precisão",
        "Calibração certificada",
    ],
)
def test_the_claim_check_catches_a_planted_claim(planted: str) -> None:
    assert claims({"healthy", planted}) == {planted}


def test_a_need_is_not_a_claim() -> None:
    needs = {
        "O sensor precisa de calibração",
        "O sensor precisa de atenção",
        "É preciso calibrar o sensor",
    }

    assert claims(needs) == set()


HEALTH_PATHS = {
    "/v2/tenants/{tenant_id}/components/{component_id}/health": f"/components/{COMPONENT}/health",
    "/v2/tenants/{tenant_id}/devices/{device_id}/health": f"/devices/{DEVICE}/health",
    "/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/health": (
        f"/integration-accounts/{ACCOUNT}/health"
    ),
}
READ_OPERATIONS = {"get_item", "query", "transact_get_items", "batch_get_item"}


class RecordingClient:
    def __init__(self, client: Any) -> None:
        self.client = client
        self.called: set[str] = set()

    def __getattr__(self, name: str) -> Any:
        self.called.add(name)
        return getattr(self.client, name)


def recorded_world() -> tuple[HealthWorld, RecordingClient]:
    world = HealthWorld()
    world.add_device()
    world.mark_device()
    world.add_component(expected=(OXYGEN,))
    world.add_capability(capability())
    world.add_account()
    world.observe(series([6.0] * 24))
    world.add_calibration(calibration())
    client = RecordingClient(world.dynamo)
    state = world.app.state
    for repository in (
        state.device_component_repository,
        state.integration_repository,
        state.health_evidence_reader,
        state.calibration_repository,
    ):
        assert repository.client is world.dynamo
        repository.client = client
    return world, client


def test_every_health_route_only_reads() -> None:
    world, client = recorded_world()
    routes = {
        (route.path_format, method)
        for route in iter_effective_api_routes(world.app)
        for method in route.methods
        if route.path_format.startswith("/v2/") and "health" in route.path_format
    }
    before = dict(world.dynamo.items)

    for path in HEALTH_PATHS.values():
        response = world.get(path)
        assert (response.status_code, response.json()["state"]) == (200, "healthy")

    assert routes == {(path, "GET") for path in HEALTH_PATHS}
    assert {"get_item", "query"} <= client.called <= READ_OPERATIONS
    assert (world.dynamo.write_calls, world.dynamo.scan_calls) == (0, 0)
    assert world.dynamo.items == before
    assert {name for name, _, _ in world.observations.calls} == {"window", "latest"}


def test_the_read_check_catches_a_planted_write() -> None:
    world, client = recorded_world()
    world.memberships.role = TenantRole.OWNER
    response = TestClient(world.app, headers={**HEADERS, "Idempotency-Key": "gate-key-0001"}).post(
        f"/v2/tenants/{TENANT}/components/{COMPONENT}/calibrations",
        json={
            "metric_key": OXYGEN,
            "performed_at": "2026-12-20T12:00:00Z",
            "performed_by": "Operator",
            "method": "two-point",
        },
    )

    assert response.status_code == 201, response.text
    assert client.called - READ_OPERATIONS == {"transact_write_items"}
