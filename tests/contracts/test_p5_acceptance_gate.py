import ast
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.unit.test_phase3c_local_runtime import ELASTICMQ_CONF, _elasticmq_queue_lines

ROOT = Path(__file__).resolve().parents[2]
TLA_DIR = ROOT / "formal/tla"
TLC_RUNNER = ROOT / "scripts/dev/tlc.sh"
FORMAL_TESTS = ROOT / "tests/formal"
SERVICE_GATED_DIRECTORIES = (
    ROOT / "tests/ingestion",
    ROOT / "tests/influx",
    ROOT / "tests/integration",
)
LOCAL_INGESTION_PROOF = ROOT / "tests/ingestion/test_provider_ingress_local.py"
SKIPPING_MARKERS = frozenset({"skip", "skipif", "xfail"})
SKIPPING_CALLS = frozenset({"skip", "xfail", "importorskip"})
TLC_SECTION_KEYWORDS = frozenset(
    {
        "CONSTANT",
        "CONSTANTS",
        "SPECIFICATION",
        "INIT",
        "NEXT",
        "SYMMETRY",
        "VIEW",
        "CONSTRAINT",
        "CONSTRAINTS",
        "ACTION_CONSTRAINT",
        "ACTION_CONSTRAINTS",
        "CHECK_DEADLOCK",
        "INVARIANT",
        "INVARIANTS",
        "PROPERTY",
        "PROPERTIES",
    }
)
CHECKED_SECTIONS = frozenset({"INVARIANT", "INVARIANTS", "PROPERTY", "PROPERTIES"})


@dataclass(frozen=True)
class TlcProof:
    module: str
    properties: frozenset[str]


@dataclass(frozen=True)
class GateProof:
    gate: str
    path: str
    tests: tuple[str, ...]
    tlc: TlcProof | None = None


ADR_001_GATES = (
    GateProof(
        gate="Cross-device policy denial",
        path="tests/formal/test_device_policy_smt.py",
        tests=(
            "test_every_allowed_request_lies_inside_the_device_own_resources",
            "test_the_own_resources_of_two_devices_never_overlap",
            "test_no_device_is_allowed_a_resource_another_device_owns",
            "test_a_widened_device_segment_yields_a_witness_with_two_distinct_devices",
            "test_a_semantic_mutant_is_caught_by_the_solver",
        ),
    ),
    GateProof(
        gate="Tenant and ownership chain from the mapping only",
        path="tests/unit/test_provider_ingress_admission.py",
        tests=(
            "test_a_matching_enabled_credential_is_admitted_with_the_trusted_mapping",
            "test_step_2_an_identity_taken_from_user_input_never_resolves",
            "test_step_4_a_principal_of_another_integration_is_rejected_as_spoofing",
            "test_step_4_a_principal_bound_in_another_tenant_is_rejected",
            "test_step_5_payload_ownership_fields_are_quarantined_never_used",
        ),
    ),
    GateProof(
        gate="Replay and out of order",
        path="tests/unit/test_provider_ingress_replay.py",
        tests=(
            "test_identical_bytes_published_twice_are_one_ingress",
            "test_a_redelivery_after_completion_changes_nothing_even_after_decommission",
            "test_out_of_order_delivery_never_regresses_the_ingest_state",
            "test_a_completion_recorded_while_processing_turns_the_late_worker_into_a_noop",
        ),
        tlc=TlcProof(
            module="IngestIdempotency",
            properties=frozenset({"ReplayNoop", "OutOfOrderNoRegression", "AtMostOnceEffect"}),
        ),
    ),
    GateProof(
        gate="Rotation",
        path="tests/unit/test_aws_iot_rotation.py",
        tests=(
            "test_a_rotation_issues_the_new_certificate_and_keeps_the_old_one_enabled",
            "test_the_old_credential_is_disabled_only_after_the_new_one_connects",
            "test_an_event_for_the_old_certificate_during_rotation_changes_nothing",
            "test_a_rejected_replacement_fails_only_the_new_credential",
        ),
        tlc=TlcProof(
            module="CredentialLifecycle",
            properties=frozenset(
                {"OldDisabledOnlyAfterNewVerified", "FailedReplacementKeepsOld", "AtMostTwoEnabled"}
            ),
        ),
    ),
    GateProof(
        gate="Decommission fence",
        path="tests/unit/test_aws_iot_decommission_fence.py",
        tests=(
            "test_a_queued_enroll_after_decommission_makes_no_provider_call",
            "test_a_decommission_between_steps_stops_before_the_next_provider_call",
            "test_decommission_revokes_every_credential_and_removes_the_identity",
            "test_an_event_after_decommission_never_enables",
        ),
        tlc=TlcProof(
            module="DecommissionFence",
            properties=frozenset(
                {
                    "NoAcceptAfterDecommissionCommit",
                    "NoEnableAfterDecommission",
                    "LatePointsNeverAccepted",
                }
            ),
        ),
    ),
    GateProof(
        gate="Immutable audit",
        path="tests/unit/test_provider_audit_immutability.py",
        tests=(
            "test_an_event_cannot_be_reassigned",
            "test_the_evidence_cannot_be_mutated_in_place",
            "test_audit_rows_are_only_ever_put_into_the_audit_table",
            "test_a_recorded_audit_row_is_never_overwritten",
        ),
    ),
    GateProof(
        gate="CSR only, no private key stored",
        path="tests/unit/test_aws_iot_adapter_csr_only.py",
        tests=(
            "test_enrollment_sends_only_the_csr_and_never_creates_keys",
            "test_a_response_carrying_key_material_is_refused",
            "test_no_runtime_module_can_create_keys_or_update_things",
        ),
    ),
)
ADR_001_GATE_NAMES = (
    "Cross-device policy denial",
    "Tenant and ownership chain from the mapping only",
    "Replay and out of order",
    "Rotation",
    "Decommission fence",
    "Immutable audit",
    "CSR only, no private key stored",
)
LOCAL_INGESTION_SCENARIOS = (
    "test_a_provider_ingress_message_produces_an_observation_in_observation_numeric",
    "test_a_duplicate_provider_ingress_message_is_a_noop",
    "test_a_message_consumed_after_decommission_is_denied_as_integration_inactive",
    "test_a_decommission_committed_during_the_write_fences_the_message",
    "test_a_principal_bound_to_another_device_integration_is_rejected",
)
TLC_PROOFS = tuple(proof.tlc for proof in ADR_001_GATES if proof.tlc is not None)


def _gate_id(proof: GateProof) -> str:
    return proof.gate


def _tlc_id(proof: TlcProof) -> str:
    return proof.module


def _module(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"))


def _top_level_tests(tree: ast.Module) -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    return {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
        and node.name.startswith("test_")
    }


def _attribute_chain(node: ast.expr) -> tuple[str, ...]:
    if isinstance(node, ast.Call):
        return _attribute_chain(node.func)
    if isinstance(node, ast.Attribute):
        return (*_attribute_chain(node.value), node.attr)
    if isinstance(node, ast.Name):
        return (node.id,)
    return ()


def _marks(node: ast.expr) -> set[str]:
    elements = node.elts if isinstance(node, ast.List | ast.Tuple) else [node]
    found: set[str] = set()
    for element in elements:
        chain = _attribute_chain(element)
        if chain[:2] == ("pytest", "mark") and len(chain) > 2:
            found.add(chain[2])
    return found


def _module_marks(tree: ast.Module) -> set[str]:
    found: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "pytestmark" for target in node.targets
        ):
            found |= _marks(node.value)
    return found


def _skipping_calls(node: ast.AST) -> set[str]:
    found: set[str] = set()
    for inner in ast.walk(node):
        if isinstance(inner, ast.Call):
            chain = _attribute_chain(inner.func)
            if chain[:1] == ("pytest",) and chain[-1] in SKIPPING_CALLS:
                found.add(chain[-1])
    return found


def _dry_run(target: str) -> list[str]:
    result = subprocess.run(
        ["make", "--no-print-directory", "-n", "UV=uv", target],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def _tlc_sections(config: str) -> dict[str, set[str]]:
    sections: dict[str, set[str]] = {}
    current = ""
    for token in config.split():
        if token in TLC_SECTION_KEYWORDS:
            current = token
            sections.setdefault(current, set())
        elif current:
            sections[current].add(token)
    return sections


def _checked_names(config: str) -> set[str]:
    sections = _tlc_sections(config)
    return {name for section in CHECKED_SECTIONS for name in sections.get(section, set())}


def test_every_adr_001_gate_is_mapped_exactly_once() -> None:
    assert tuple(proof.gate for proof in ADR_001_GATES) == ADR_001_GATE_NAMES
    assert len({proof.path for proof in ADR_001_GATES}) == len(ADR_001_GATES)
    assert {proof.module for proof in TLC_PROOFS} == {
        "IngestIdempotency",
        "CredentialLifecycle",
        "DecommissionFence",
    }
    for proof in ADR_001_GATES:
        assert proof.tests, proof.gate
        assert len(set(proof.tests)) == len(proof.tests), proof.gate


@pytest.mark.parametrize("proof", ADR_001_GATES, ids=_gate_id)
def test_every_proof_module_runs_under_plain_pytest(proof: GateProof) -> None:
    path = ROOT / proof.path
    assert path.is_file(), proof.path
    assert path.name.startswith("test_") and path.suffix == ".py"
    assert (ROOT / "tests") in path.parents
    assert not any(gated in path.parents for gated in SERVICE_GATED_DIRECTORIES), proof.path
    tree = _module(path)
    assert not _module_marks(tree) & SKIPPING_MARKERS, proof.path
    assert not any(
        _skipping_calls(node)
        for node in tree.body
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    ), proof.path


@pytest.mark.parametrize("proof", ADR_001_GATES, ids=_gate_id)
def test_every_named_proof_test_exists_and_never_skips(proof: GateProof) -> None:
    tests = _top_level_tests(_module(ROOT / proof.path))
    for name in proof.tests:
        assert name in tests, f"{proof.gate}: {proof.path}::{name} is missing"
        node = tests[name]
        decorators = set().union(*(_marks(item) for item in node.decorator_list))
        assert not decorators & SKIPPING_MARKERS, f"{proof.path}::{name}"
        assert not _skipping_calls(node), f"{proof.path}::{name}"


def test_the_device_policy_proof_is_a_z3_proof_run_by_make_formal() -> None:
    (proof,) = [item for item in ADR_001_GATES if item.gate == "Cross-device policy denial"]
    path = ROOT / proof.path
    assert path.parent == FORMAL_TESTS
    imported = {
        alias.name
        for node in _module(path).body
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    assert "z3" in imported
    assert "uv run --locked --no-sync python -m pytest -q tests/formal" in _dry_run("formal")


def test_make_formal_model_checks_every_config_under_formal_tla() -> None:
    commands = _dry_run("formal")
    assert commands[0] == "scripts/dev/tlc.sh formal/tla"
    assert _dry_run("tla") == ["scripts/dev/tlc.sh formal/tla"]
    runner = TLC_RUNNER.read_text(encoding="utf-8")
    assert 'passing_cfgs=("${TLA_DIR}"/*.cfg)' in runner
    assert 'echo "${TLA_DIR}/${stem%%.*}.tla"' in runner
    assert "tlc: FAIL ${label} (exit ${TLC_STATUS}, expected a clean run)" in runner


@pytest.mark.parametrize("proof", TLC_PROOFS, ids=_tlc_id)
def test_every_tlc_module_has_a_clean_config_that_checks_the_gate(proof: TlcProof) -> None:
    spec = TLA_DIR / f"{proof.module}.tla"
    config = TLA_DIR / f"{proof.module}.cfg"
    assert spec.is_file() and config.is_file(), proof.module
    source = spec.read_text(encoding="utf-8")
    assert re.match(rf"^-+ MODULE {proof.module} -+$", source.splitlines()[0])
    checked = _checked_names(config.read_text(encoding="utf-8"))
    assert proof.properties <= checked, sorted(proof.properties - checked)
    for name in proof.properties:
        assert re.search(rf"^{name}\s*==", source, flags=re.MULTILINE), name


def test_ci_runs_make_formal_in_its_own_job() -> None:
    workflow: dict[str, Any] = yaml.load(
        (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )
    steps = workflow["jobs"]["formal"]["steps"]
    assert [step["run"] for step in steps if "run" in step] == ["make formal"]


def test_the_local_ingestion_proof_names_every_scenario() -> None:
    assert LOCAL_INGESTION_PROOF.is_file()
    assert (ROOT / "tests/ingestion") == LOCAL_INGESTION_PROOF.parent
    tests = _top_level_tests(_module(LOCAL_INGESTION_PROOF))
    assert set(LOCAL_INGESTION_SCENARIOS) <= set(tests)
    for name in LOCAL_INGESTION_SCENARIOS:
        node = tests[name]
        decorators = set().union(*(_marks(item) for item in node.decorator_list))
        assert not decorators & SKIPPING_MARKERS, name
        assert not _skipping_calls(node), name
    assert any("RUN_INGESTION_INTEGRATION=1" in line for line in _dry_run("verify-ingestion"))


def test_the_local_elasticmq_config_declares_the_provisioning_queues() -> None:
    config = ELASTICMQ_CONF.read_text(encoding="utf-8")
    for queue in ("limnopulse-provisioning-commands", "limnopulse-device-connection-events"):
        lines = _elasticmq_queue_lines(config, queue)
        assert "defaultVisibilityTimeout = 120 seconds" in lines, queue
        assert lines[-4:] == [
            "deadLettersQueue {",
            f'name = "{queue}-dlq"',
            "maxReceiveCount = 8",
            "}",
        ], queue
        assert _elasticmq_queue_lines(config, f"{queue}-dlq"), queue
