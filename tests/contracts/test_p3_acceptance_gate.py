import ast
import base64
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from fastapi import FastAPI
from pydantic import ValidationError

from limnopulse_api.api.openapi_contract import (
    iter_effective_api_routes,
    render_v1_openapi_contract,
)
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder
from limnopulse_core.adapters.kinesis_ingestion import KinesisIngressStream
from limnopulse_core.adapters.telemetry_metrics_log import (
    METRICS_LOGGER,
    StructuredLogTelemetryMetrics,
)
from limnopulse_core.core.errors import IngressRecordTooLarge
from limnopulse_core.domain.ingestion import (
    INGEST_METRICS,
    MAX_INGEST_BODY_BYTES,
    MAX_INGEST_OBSERVATIONS,
    MAX_INGRESS_RECORD_BYTES,
    IngressFenceReason,
)
from limnopulse_core.domain.provider_ingress import ProviderIngressMessage
from limnopulse_workers.admin import telemetry_quarantine, telemetry_replay
from limnopulse_workers.services.ingest_processor import ProviderPayloadRejection
from tests.contracts.test_p2_acceptance_gate import fenced_blocks, markdown_section
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    COMPONENT,
    TENANT,
    record_of_bytes,
)
from tests.support.provider_ingress_world import (
    CREDENTIAL_ID,
    make_provider_world,
    payload_bytes,
    provider_body,
    reading,
)

ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "docs/runbooks/telemetry-ingest.md"
RUNBOOK_LINK = "docs/runbooks/telemetry-ingest.md"
README = ROOT / "README.md"
GOLDEN = ROOT / "tests/contracts/openapi/v1.json"
INGESTION_GATE = ROOT / "tests/ingestion/test_p3_acceptance_ingestion.py"
ADR_DIR = ROOT / "docs/adr"
ADR_006 = ADR_DIR / "ADR-006-telemetry-has-three-timestamps.md"
ADR_007 = ADR_DIR / "ADR-007-influx-v2-dual-write-migration.md"
ADR_016 = ADR_DIR / "ADR-016-eventbridge-is-selective-sqs-is-durable.md"
GATES = range(2, 15)


# --- Gate map completeness ----------------------------------------------------------------------


def _gate_tests(path: Path) -> dict[int, list[str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: dict[int, list[str]] = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            match = re.fullmatch(r"test_gate(\d+)_\w+", node.name)
            if match:
                found.setdefault(int(match.group(1)), []).append(node.name)
    return found


def test_every_gate_has_a_named_test() -> None:
    here = _gate_tests(Path(__file__))
    there = _gate_tests(INGESTION_GATE)
    assert set(here) | set(there) == set(GATES)
    for gate in GATES:
        names = here.get(gate, []) + there.get(gate, [])
        assert names, f"G{gate} has no test_gate{gate}_ test"
    assert set(here) == {11, 12, 13, 14}
    assert set(there) == {2, 3, 4, 5, 6, 7, 8, 9, 10, 12}


# --- G11: limits ---------------------------------------------------------------------------------


def _message(document: object) -> ProviderIngressMessage:
    return ProviderIngressMessage.model_validate_json(provider_body(document))


def test_gate11_the_provider_payload_is_bounded_before_any_mapping() -> None:
    at_limit = b" " * (MAX_INGEST_BODY_BYTES - 2) + b"{}"
    assert len(at_limit) == MAX_INGEST_BODY_BYTES
    assert _message(at_limit).payload() == at_limit

    for body in (
        payload_bytes(b" " * MAX_INGEST_BODY_BYTES + b"{}"),
        b"",
    ):
        with pytest.raises(ValidationError):
            _message(body)

    raw = json.loads(provider_body())
    for payload_b64 in ("", "!!!!", base64.b64encode(b"{}").decode().rstrip("=")):
        with pytest.raises(ValidationError):
            ProviderIngressMessage.model_validate({**raw, "payload_b64": payload_b64})


@pytest.mark.asyncio
async def test_gate11_too_many_observations_are_fenced_as_an_invalid_payload() -> None:
    world = await make_provider_world()
    compact = reading()
    document = {"observations": [compact] * (MAX_INGEST_OBSERVATIONS + 1)}
    raw = payload_bytes(document)
    assert len(raw) <= MAX_INGEST_BODY_BYTES

    admission = await world.mapping.admit(_message(raw))

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.reason == IngressFenceReason.PAYLOAD_INVALID
    assert world.writer.points == []


class _RecordingKinesis:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_record(self, **kwargs: Any) -> dict[str, str]:
        self.puts.append(kwargs)
        return {"SequenceNumber": f"{len(self.puts):056d}", "ShardId": "shardId-000000000000"}


@pytest.mark.asyncio
async def test_gate11_record_size_guard_never_puts_an_oversized_record() -> None:
    client = _RecordingKinesis()
    stream = KinesisIngressStream(client=client, stream_name="telemetry")

    with pytest.raises(IngressRecordTooLarge):
        await stream.put(
            record_of_bytes(MAX_INGRESS_RECORD_BYTES + 1, partition_key="di"), partition_key="di"
        )
    assert client.puts == []

    await stream.put(
        record_of_bytes(MAX_INGRESS_RECORD_BYTES, partition_key="di"), partition_key="di"
    )
    assert len(client.puts) == 1


# --- G12: closed metric names and labels ---------------------------------------------------------

PLAN_METRICS: dict[str, dict[str, frozenset[str]]] = {
    "ingest_admission_denied_total": {
        "reason": frozenset(
            {
                "identity_unresolved",
                "integration_mismatch",
                "integration_inactive",
                "account_inactive",
                "device_inactive",
                "component_required",
                "component_invalid",
                "credential_inactive",
                "credential_mismatch",
            }
        )
    },
    "ingress_messages_total": {
        "outcome": frozenset({"processed", "fenced", "retry", "permanent", "dropped"}),
        "category": frozenset(
            {
                "envelope_invalid",
                "fenced",
                "fenced_unverified",
                "deferred",
                "unexpected",
                "store_unavailable",
                "write_retryable",
                "write_permanent",
                "contract_violation",
                "processed",
                "rejected",
                "duplicate",
            }
        ),
    },
    "ingress_observations_total": {"result": frozenset({"accepted", "quarantined"})},
    "ingress_quarantined_total": {
        "reason": frozenset(
            {
                "metric_unknown",
                "unit_unsupported",
                "value_invalid",
                "observed_at_invalid",
                "component_not_owned",
                "component_not_measuring",
                "deployment_unresolved",
            }
        )
    },
    "ingress_fenced_total": {
        "reason": frozenset(
            {
                "identity_unresolved",
                "integration_mismatch",
                "integration_decommissioned",
                "account_revoked",
                "device_decommissioned",
                "payload_invalid",
                "payload_ownership_field",
            }
        )
    },
    "ingress_deferred_total": {
        "reason": frozenset(
            {
                "integration_not_active",
                "account_not_active",
                "device_not_active",
                "credential_pending",
                "rate_limited",
            }
        )
    },
    "ingress_quality_flags_total": {
        "flag": frozenset(
            {
                "delayed",
                "clock_skew_future",
                "clock_skew_past_extreme",
                "replay",
                "duplicate",
                "sequence_gap",
                "sequence_regression",
            }
        )
    },
    "ingress_sequence_events_total": {
        "event": frozenset({"first", "contiguous", "gap", "regression", "duplicate", "late"})
    },
    "ingress_write_failures_total": {"retryable": frozenset({"true", "false"})},
    "ingress_normalization_duration_seconds": {},
    "ingress_suspension_dropped_total": {},
    "ingress_suspension_would_drop_total": {},
    "ingress_dead_lettered_total": {
        "category": frozenset(
            {
                "envelope_invalid",
                "fenced",
                "fenced_unverified",
                "deferred",
                "unexpected",
                "store_unavailable",
                "write_retryable",
                "write_permanent",
                "contract_violation",
                "processed",
                "rejected",
                "duplicate",
            }
        )
    },
    "ingress_dead_letter_write_failures_total": {
        "category": frozenset(
            {
                "envelope_invalid",
                "fenced",
                "fenced_unverified",
                "deferred",
                "unexpected",
                "store_unavailable",
                "write_retryable",
                "write_permanent",
                "contract_violation",
                "processed",
                "rejected",
                "duplicate",
            }
        )
    },
    "ingress_replayed_total": {"result": frozenset({"replayed", "skipped", "failed"})},
    "ingress_quarantine_replayed_total": {"result": frozenset({"replayed", "skipped", "failed"})},
}


def test_gate12_metrics_use_the_closed_name_and_label_sets(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert {name: dict(labels) for name, labels in INGEST_METRICS.items()} == {
        name: {label: frozenset(str(v) for v in values) for label, values in labels.items()}
        for name, labels in PLAN_METRICS.items()
    }
    caplog.set_level(logging.INFO, logger=METRICS_LOGGER)
    metrics_logger = logging.getLogger(METRICS_LOGGER)
    monkeypatch.setattr(metrics_logger, "propagate", False)
    monkeypatch.setattr(metrics_logger, "handlers", [caplog.handler])
    metrics = StructuredLogTelemetryMetrics()
    metrics.increment("ingress_fenced_total", reason="account_revoked")
    for name, labels in (
        ("ingress_fenced_total", {"reason": TENANT}),  # an open value
        ("ingress_fenced_total", {"reason": "account_revoked", "tenant": TENANT}),  # open label
        ("ingress_tenant_total", {}),  # an unknown name
        ("ingress_messages_total", {"outcome": CREDENTIAL_ID, "category": "processed"}),
    ):
        with pytest.raises(ValueError):
            metrics.increment(name, **labels)
    lines = [json.loads(record.getMessage()) for record in caplog.records]
    assert lines == [
        {"metric": "ingress_fenced_total", "value": 1, "labels": {"reason": "account_revoked"}}
    ]
    for value in (TENANT, CREDENTIAL_ID, ACCOUNT, COMPONENT):
        assert value not in caplog.text


# --- G13: switch matrix --------------------------------------------------------------------------

CONTROL_PLANE_OPERATIONS = frozenset(
    {
        ("/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/status", "post"),
        (
            (
                "/v2/tenants/{tenant_id}/devices/{device_id}/integrations/{device_integration_id}"
                "/status"
            ),
            "post",
        ),
    }
)


def _operations(app: FastAPI) -> frozenset[tuple[str, str]]:
    return frozenset(
        (route.path_format, method.lower())
        for route in iter_effective_api_routes(app)
        for method in route.methods
    )


def _api_app() -> FastAPI:
    return create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))


def test_gate13_the_api_keeps_v1_and_the_control_plane_and_never_mounts_the_ingest_route() -> None:
    golden = GOLDEN.read_text(encoding="utf-8")
    api = _operations(_api_app())
    tenant_operations = [op for op in api if "{tenant_id}" in op[0]]

    assert len(tenant_operations) == 27 + 42
    assert len([op for op in tenant_operations if op[0].startswith("/v1/")]) == 27
    assert len([op for op in tenant_operations if op[0].startswith("/v2/")]) == 42
    assert CONTROL_PLANE_OPERATIONS <= api
    assert not any(path.startswith("/ingest") for path, _ in api)
    assert render_v1_openapi_contract(_api_app()) == golden


STREAM_JOB = ROOT / "packages/stream/src/limnopulse_stream/job.py"


def test_gate13_the_job_refuses_to_start_without_a_stream_arn_as_a_configuration_error() -> None:
    tree = ast.parse(STREAM_JOB.read_text(encoding="utf-8"))
    constants = {
        target.id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    assert constants["EXIT_CONFIG"] == 78
    (main,) = [
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main"
    ]
    guard = [
        node
        for node in ast.walk(main)
        if isinstance(node, ast.If) and "telemetry_stream_arn" in ast.unparse(node.test)
    ]
    assert len(guard) == 1
    assert "return EXIT_CONFIG" in ast.unparse(guard[0])


def test_gate13_the_job_exits_78_unless_it_can_read_the_stream(tmp_path: Path) -> None:
    pytest.importorskip("pyflink")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("AWS_", "INFLUXDB_", "TELEMETRY_"))
    }
    env.update({"APP_ENV": "test", "AUTH_MODE": "dev", "TELEMETRY_STREAM_ARN": ""})
    completed = subprocess.run(
        [sys.executable, "-m", "limnopulse_stream"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert completed.returncode == 78, completed.stderr
    assert "telemetry stream settings are invalid: no stream ARN" in completed.stderr


# --- G14: storage rules and the optional cache ---------------------------------------------------

SRC = ROOT / "packages/api/src/limnopulse_api"
CORE_SRC = ROOT / "packages/core/src/limnopulse_core"
WORKERS_SRC = ROOT / "packages/workers/src/limnopulse_workers"
P3_MODULES = (
    "adapters/dynamodb_quarantine.py",
    "adapters/dynamodb_ingest_state.py",
    "adapters/kinesis_ingestion.py",
    "adapters/s3_telemetry_archive.py",
    "adapters/telemetry_metrics_log.py",
    "api/v2/routers/integration_lifecycle.py",
    "services/ingest_processor.py",
    "services/ingest_state.py",
    "services/keyed_retry.py",
    "services/integration_lifecycle.py",
    "services/trusted_mapping.py",
    "telemetry_composition.py",
    "telemetry_ingest_limits.py",
)


def _source_module(relative: str) -> Path:
    roots = (SRC, CORE_SRC, WORKERS_SRC)
    found = [root / relative for root in roots if (root / relative).is_file()]
    assert len(found) == 1, (relative, found)
    return found[0]


def _python_sources() -> dict[Path, str]:
    roots = [SRC, CORE_SRC, WORKERS_SRC, ROOT / "scripts/admin"]
    return {
        path: path.read_text(encoding="utf-8")
        for root in roots
        for path in sorted(root.rglob("*.py"))
    }


def test_gate14_no_scan_no_new_index_no_new_table_and_no_cache_dependency() -> None:
    sources = _python_sources()
    # No Scan anywhere; GSIs are queried only by the pre-P3 alert-event adapter.
    for path, text in sources.items():
        assert not re.search(r"\.scan\(|[\"']Scan[\"']|paginate\([\"']scan", text), path
        assert "GlobalSecondaryIndex" not in text and "create_table" not in text, path
    users = {
        path.relative_to(SRC).as_posix() for path, text in sources.items() if "IndexName" in text
    }
    assert users == {"adapters/alert_events.py"}

    # No new table and no new GSI: two tables and the four pre-P3 indexes, locally and in tofu.
    init = (ROOT / "scripts/dev/init_dynamodb.py").read_text(encoding="utf-8")
    assert sorted(re.findall(r'"IndexName": "(\w+)"', init)) == sorted(
        {
            "AlertEvaluationByDue",
            "AlertEventsByTenantTime",
            "ActiveAlertEventsByTenantTime",
            "NotificationRelayByAvailableAt",
        }
    )

    keys = DynamoV2KeyBuilder()
    assert keys.quarantine_partition(TENANT).split("#")[0] == "QUARANTINE"
    assert keys.component_ingest_state(COMPONENT)["SK"] == "INGEST_STATE#CURRENT"
    assert keys.connector_health(ACCOUNT)["SK"] == "CONNECTOR_HEALTH#CURRENT"

    for module in P3_MODULES:
        text = _source_module(module).read_text(encoding="utf-8")
        assert not re.search(
            r"redis|cache_repository|repositories\.cache|CacheRepository", text, re.IGNORECASE
        ), module


# --- Runbook -------------------------------------------------------------------------------------

RUNBOOK_SECTIONS = (
    "Stream, archive and grants",
    "Alarms and deadlines",
    "Dead-letter drill",
    "Archive replay",
    "Checkpoint restore",
    "Quarantine reconciliation drill",
    "Decommissioning",
    "Rollback",
)


def runbook() -> str:
    assert RUNBOOK.is_file(), f"missing {RUNBOOK.relative_to(ROOT)}"
    return RUNBOOK.read_text(encoding="utf-8")


def section(name: str) -> str:
    return " ".join(markdown_section(runbook(), name).split())


def numbered_items(text: str) -> list[str]:
    items = re.split(r"^\d+\. ", text, flags=re.MULTILINE)[1:]
    return [" ".join(item.split()) for item in items]


def test_runbook_has_the_sections_in_order() -> None:
    headings = re.findall(r"^## (.+?)\s*$", runbook(), flags=re.MULTILINE)
    assert headings == list(RUNBOOK_SECTIONS)
    assert runbook().startswith("# Telemetry Ingest Runbook\n")


def test_runbook_records_the_stream_properties() -> None:
    text = section("Stream, archive and grants")
    for pattern in (
        r"one shard",
        r"24 h retention",
        r"server-side encryption",
        r"365 days",
        r"blocks public access",
        r"`deadletter/",
        r"least privilege",
        r"`telemetry_stream` IAM user",
        r"`testdata/infra/streams.json`",
    ):
        assert re.search(pattern, text, re.IGNORECASE), pattern
    assert "`provider-ingress@1`" in runbook()
    assert "`telemetry-ingress@1`" in section("Quarantine reconciliation drill")


def test_runbook_alarms_and_deadlines() -> None:
    text = section("Alarms and deadlines")
    for pattern in (
        r"stream iterator age",
        r"dead letter",
        r"`TELEMETRY_INGEST_RETRY_ATTEMPTS`",
        r"20.{0,3}45 minutes",
        r"14 days",
        r"quarantine",
        r"reconcil",
        r"stopped for longer",
    ):
        assert re.search(pattern, text, re.IGNORECASE), pattern


def _commands(text: str, script: str) -> list[list[str]]:
    found = []
    for block in fenced_blocks(text, "bash"):
        for line in block.splitlines():
            match = re.search(
                rf"uv run --locked python -m limnopulse_workers\.admin\.{script}\s+(.*)$",
                line.strip(),
            )
            if match:
                found.append(match.group(1).split())
    return found


def _substitute(argv: list[str]) -> list[str]:
    values = {
        "<tenant_id>": "tnt_local_001",
        "<entry_key>": "2026-10-31T00:00:00.000000Z#qtn_x",
        "<integration_account_id>": "ia_" + "1" * 32,
    }
    return [values.get(arg, arg) for arg in argv]


def test_runbook_dead_letter_drill_commands_parse_and_dry_run_is_the_default() -> None:
    raw = markdown_section(runbook(), "Dead-letter drill")
    commands = _commands(raw, "telemetry_replay")
    assert ["dead-letters"] in [argv[:1] for argv in commands if "--apply" not in argv]
    assert any(argv[0] == "dead-letters" and "--apply" in argv for argv in commands)
    for argv in commands:
        args = telemetry_replay._parser().parse_args(_substitute(argv))
        assert args.command == "dead-letters"
        assert args.apply is ("--apply" in argv)
    text = " ".join(raw.split())
    for pattern in (
        r"dry run",
        r"diagnos",
        r"`--apply`",
        r"never its body",
        r"ran|rehears",
    ):
        assert re.search(pattern, text, re.IGNORECASE), pattern


def test_runbook_archive_replay_commands_parse_and_dry_run_is_the_default() -> None:
    raw = markdown_section(runbook(), "Archive replay")
    commands = _commands(raw, "telemetry_replay")
    assert ["archive"] in [argv[:1] for argv in commands if "--apply" not in argv]
    assert any(argv[0] == "archive" and "--apply" in argv for argv in commands)
    for argv in commands:
        args = telemetry_replay._parser().parse_args(_substitute(argv))
        assert args.command == "archive"
        assert args.start < args.end
        assert args.start.tzinfo is not None
    assert "`--beyond-ledger`" in " ".join(raw.split())


def test_runbook_quarantine_drill_commands_parse_and_cover_reruns() -> None:
    raw = markdown_section(runbook(), "Quarantine reconciliation drill")
    commands = _commands(raw, "telemetry_quarantine")
    assert {argv[0] for argv in commands} >= {"list", "replay", "dismiss"}
    assert any(argv[0] == "replay" and "--apply" in argv for argv in commands)
    for argv in commands:
        telemetry_quarantine._parser().parse_args(_substitute(argv))
    text = " ".join(raw.split())
    for pattern in (
        r"dry run",
        r"deployment_unresolved",
        r"`replayed`",
        r"`dismissed`",
        r"partial",
        r"new replay id|new replay `ingress_id`",
        r"#116",
        r"14 days",
        r"test_gate8_\w+",
    ):
        assert re.search(pattern, text, re.IGNORECASE), pattern


def test_runbook_decommissioning_fences_replays_and_drops_publishes() -> None:
    text = section("Decommissioning")
    for pattern in (
        r"decommission",
        r"`fenced_integration_decommissioned`",
        r"`fenced_account_revoked`",
        r"temporary fence",
        r"`TELEMETRY_INGEST_RETRY_ATTEMPTS`",
        r"certificate",
    ):
        assert re.search(pattern, text, re.IGNORECASE), pattern


def test_runbook_rollback_stops_the_job_and_keeps_the_records() -> None:
    raw = markdown_section(runbook(), "Rollback")
    items = numbered_items(raw)
    assert len(items) == 2
    assert re.search(r"`telemetry-stream` replicas to 0", items[0])
    assert re.search(r"Retain the data", items[1], re.IGNORECASE)
    text = " ".join(raw.split())
    for pattern in (r"§24", r"retain", r"`telemetry_ingress = true`", r"24 h", r"365 days"):
        assert re.search(pattern, text, re.IGNORECASE), pattern


AWS_ACCESS_KEY_ID = re.compile(r"(?<![A-Z0-9])(?:AKIA|ASIA)[0-9A-Z]{16}(?![A-Z0-9])")
# 40 characters of the secret-key alphabet, mixed case, bounded on both sides (a hex digest is not).
AWS_SECRET_ACCESS_KEY = re.compile(
    r"(?<![A-Za-z0-9/+=])(?=[A-Za-z0-9/+]*[a-z])(?=[A-Za-z0-9/+]*[A-Z])"
    r"[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+=])"
)


def test_runbook_never_carries_a_secret() -> None:
    text = runbook()
    assert not re.search(r"Bearer [A-Za-z0-9_-]{20,}", text)
    assert AWS_ACCESS_KEY_ID.search("id " + "AKIA" + "Q7" * 8 + " end")
    secret_control = "wJalrXUtnFEMI/K7MDENG/bPxRfiCY" + "Ab3/xY9+Zq"
    assert AWS_SECRET_ACCESS_KEY.search(f"key {secret_control}.")
    assert not AWS_SECRET_ACCESS_KEY.search("sha " + "0123456789abcdef" * 2 + "01234567")
    assert not AWS_ACCESS_KEY_ID.search(text)
    assert not AWS_SECRET_ACCESS_KEY.search(text)


def test_readme_links_the_telemetry_ingest_runbook() -> None:
    text = README.read_text(encoding="utf-8")
    assert f"[telemetry ingest runbook]({RUNBOOK_LINK})" in text
    assert (ROOT / RUNBOOK_LINK).is_file()


# --- ADR phase split (D19) -----------------------------------------------------------------------

HEADINGS = [
    "Context",
    "Decision",
    "Consequences",
    "V4 traceability",
    "Implementation gate",
    "Non-goals",
]
ADR_GATE_SHA256 = MappingProxyType(
    {
        ADR_006: "d672657a27fadb63ec54b27e10e0abd95c34995fdf6190b8ee55f6f1285e1fef",
        ADR_007: "becb59c35d99e56a34fbb677a9e50e67160b5978309b5351adcc64831d34b129",
        ADR_016: "7242c4de30b994bd844148d1e9d237c85f5742136589f058a7dfb1a189501576",
    }
)
ADR_REFERENCES = {
    ADR_006: (r"\bP3\b", r"\bP6\b", r"#17\b", r"quarantine", r"connector health", r"INGEST_STATE"),
    ADR_007: (r"\bP3\b", r"redrive", r"\bD16\b", r"Backlog", r"\bG15\b", r"HTTPS only \(#104\)"),
    ADR_016: (r"\bP3\b", r"Idempotency-Key", r"(?i)entitlement", r"#20\b", r"DLQ redrive"),
}


@pytest.mark.parametrize("adr", list(ADR_REFERENCES), ids=lambda p: p.name[:7])
def test_adr_implementation_gate_ends_with_the_p3_phase_split(adr: Path) -> None:
    text = adr.read_text(encoding="utf-8")
    assert re.findall(r"^## (.+?)\s*$", text, flags=re.MULTILINE) == HEADINGS
    assert text.count("**Phase split (P3).**") == 1
    paragraphs = [
        p.strip()
        for p in markdown_section(text, "Implementation gate").strip().split("\n\n")
        if p.strip()
    ]
    assert paragraphs[-1].startswith("**Phase split (P3).**")
    before = "\n\n".join(paragraphs[:-1])
    assert hashlib.sha256(before.encode("utf-8")).hexdigest() == ADR_GATE_SHA256[adr]
    if adr in (ADR_006, ADR_007):
        assert paragraphs[-2].startswith("**Phase split (P2).**")
    phase_split = " ".join(paragraphs[-1].split())
    for reference in ADR_REFERENCES[adr]:
        assert re.search(reference, phase_split), reference
    assert "](ADR-022-iot-core-is-the-only-device-ingress.md)" in phase_split


def test_adr_016_records_the_entitlement_deferral_and_the_pre_enqueue_hook() -> None:
    paragraphs = markdown_section(ADR_016.read_text(encoding="utf-8"), "Implementation gate")
    phase_split = " ".join(paragraphs.strip().split("\n\n")[-1].split())
    assert re.search(r"entitlement enforcement[^.]*\bP4\b[^.]*#20", phase_split, re.IGNORECASE)
    assert re.search(r"\bP3\b[^.]*\bships\b[^.]*pre-enqueue[^.]*hook", phase_split, re.IGNORECASE)
    assert not re.search(r"(?:\bnot|n't|\bnever) ship", phase_split, re.IGNORECASE)  # #116


def test_adr_016_phase_split_avoids_the_forbidden_phrases() -> None:
    from tests.unit.test_architecture_inventory import FORBIDDEN_ADR_GATE_PATTERNS

    text = ADR_016.read_text(encoding="utf-8")
    for pattern in FORBIDDEN_ADR_GATE_PATTERNS[ADR_016.name]:
        assert not re.search(pattern, text, re.IGNORECASE), pattern
