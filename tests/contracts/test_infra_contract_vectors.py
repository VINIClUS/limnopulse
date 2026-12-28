import json
import shutil
import sys
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    INGRESS_RETRY_ATTEMPTS,
    PROVIDER_PENDING_MAX_ATTEMPTS,
)
from limnopulse_stream.settings import StreamSettings
from limnopulse_workers.settings import WorkerSettings
from scripts.dev import export_infra_contract as exporter
from tests.support.iam_scan import (
    KINESIS_CONSUMER_ACTIONS,
    KINESIS_RESOURCE,
    _grant_entry,
    _Write,
    _write_entries,
)

ROOT = Path(__file__).resolve().parents[2]
COMMITTED = ROOT / "testdata" / "infra"
NAMES = st.text(alphabet="abcdefghijklmnopqrstuvwxyz_/.:", min_size=1, max_size=24)
TABLES = st.frozensets(st.sampled_from(["domain", "audit"]), min_size=1)
WRITES = st.builds(
    _Write,
    site=NAMES,
    operation=st.sampled_from(["Put", "Update", "Delete", "ConditionCheck"]),
    action=st.sampled_from(["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"]),
    tables=TABLES,
    standalone=st.booleans(),
)
CONDITIONS = st.one_of(
    st.just(()),
    st.tuples(NAMES, NAMES, st.lists(NAMES, max_size=3).map(tuple)),
)
GRANTS = st.tuples(NAMES, NAMES, CONDITIONS)


def _run(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["export_infra_contract.py", *args])
    return exporter.main()


def _decoded(entry: list[object]) -> tuple[object, ...]:
    action, resource, condition = json.loads(json.dumps(entry))
    return action, resource, (condition[0], condition[1], tuple(condition[2])) if condition else ()


@pytest.fixture
def committed_copy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    copy = tmp_path / "infra"
    shutil.copytree(COMMITTED, copy)
    monkeypatch.setattr(exporter, "OUTPUT_DIRECTORY", copy)
    rendered = {path.name: path.read_text(encoding="utf-8") for path in COMMITTED.iterdir()}
    monkeypatch.setattr(exporter, "render", lambda: rendered)
    return copy


def test_the_committed_vectors_are_current(monkeypatch: pytest.MonkeyPatch) -> None:
    assert exporter.OUTPUT_DIRECTORY == COMMITTED
    assert _run(monkeypatch, "--check") == 0


def test_check_fails_when_a_vector_drifts(
    monkeypatch: pytest.MonkeyPatch, committed_copy: Path
) -> None:
    (committed_copy / "streams.json").write_text("{}\n", encoding="utf-8")

    assert _run(monkeypatch, "--check") == 1


def test_check_fails_on_a_vector_nobody_renders(
    monkeypatch: pytest.MonkeyPatch, committed_copy: Path
) -> None:
    (committed_copy / "stray.json").write_text("{}\n", encoding="utf-8")

    assert _run(monkeypatch, "--check") == 1


def test_writing_then_checking_passes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    rendered = {path.name: path.read_text(encoding="utf-8") for path in COMMITTED.iterdir()}
    monkeypatch.setattr(exporter, "render", lambda: rendered)
    monkeypatch.setattr(exporter, "OUTPUT_DIRECTORY", tmp_path / "infra")

    assert _run(monkeypatch) == 0
    assert _run(monkeypatch, "--check") == 0


def _vector(name: str) -> dict:
    return json.loads((COMMITTED / name).read_text(encoding="utf-8"))


def test_the_queue_vector_is_gone_and_the_stream_vector_replaces_it() -> None:
    assert not (COMMITTED / "queues.json").exists()
    assert set(_vector("streams.json")) == {"telemetry"}


def test_the_relay_principal_contract_has_metrics_and_no_queue() -> None:
    relay = _vector("iam_required.json")["go_roles"]["notification-relay"]

    assert "cloudwatch:PutMetricData" in relay["operations"]
    assert not [action for action in relay["operations"] if action.startswith("sqs:")]
    assert not (COMMITTED / "ses_feedback_templates.json").exists()


def test_the_api_contract_names_the_two_queues_it_sends_to() -> None:
    assert _vector("iam_required.json")["api"] == [
        ["sqs:SendMessage", "setting/BILLING_EVENTS_QUEUE_URL", []],
        ["sqs:SendMessage", "setting/PROVISIONING_COMMANDS_QUEUE_URL", []],
    ]


def test_the_metrics_vector_names_what_the_billing_worker_publishes() -> None:
    published = _vector("metrics.json")["billing_worker"]
    role = {"Role": "billing-worker"}

    assert published["namespace"] == "Limnopulse/Workers"
    assert [(entry["name"], entry["dimensions"]) for entry in published["metrics"]] == [
        ("BillingProviderErrors", role | {"Retryable": "true"}),
        ("BillingProviderErrors", role | {"Retryable": "false"}),
        ("BillingPassesFailed", role),
        ("BillingUnreadAccounts", role),
        ("BillingNoticesUndelivered", role),
        ("BillingOldestReconciliationAgeSeconds", role),
    ]


def test_the_telemetry_stream_vector_reads_the_code_constants() -> None:
    telemetry = _vector("streams.json")["telemetry"]

    assert telemetry["shard_count"] == 1
    assert telemetry["retention_hours"] == 24
    assert telemetry["completion_ttl_seconds"] == int(INGRESS_COMPLETION_TTL.total_seconds())
    assert telemetry["retry_attempts"] == INGRESS_RETRY_ATTEMPTS
    assert telemetry["pending_max_attempts"] == PROVIDER_PENDING_MAX_ATTEMPTS
    assert telemetry["archive"]["prefix"] == WorkerSettings().telemetry_archive_prefix
    assert (
        telemetry["archive"]["dead_letter_prefix"] == WorkerSettings().telemetry_dead_letter_prefix
    )
    assert telemetry["archive"]["delimiter"] == "\n"
    assert telemetry["archive"]["compression"] == "GZIP"
    assert telemetry["archive"]["buffer_interval_seconds"] == 900
    assert telemetry["archive"]["buffer_size_mb"] == 128
    assert telemetry["archive"]["expiration_days"] == 365
    assert StreamSettings(telemetry_stream_empty_fetch_interval_ms=1_000)
    with pytest.raises(ValidationError):
        StreamSettings(
            telemetry_stream_empty_fetch_interval_ms=telemetry["consumer"][
                "empty_fetch_interval_ms_min"
            ]
            - 1
        )


def test_the_rule_action_partitions_the_stream_by_the_device_integration() -> None:
    iot = _vector("aws_iot.json")
    partition_key = _vector("streams.json")["telemetry"]["partition_key"]

    assert iot["telemetry_rule_action"] == {"kind": "kinesis", "partition_key": partition_key}
    assert partition_key == "${topic(3)}"
    assert "topic(3) AS device_integration_id" in iot["telemetry_rule_sql"]


def test_the_stream_principal_contract_declares_the_connector_calls() -> None:
    grants = {
        (action, resource)
        for action, resource, _ in _vector("iam_required.json")["telemetry_stream"]
    }

    assert {(action, KINESIS_RESOURCE) for action in KINESIS_CONSUMER_ACTIONS} <= grants
    assert ("s3:PutObject", "s3/dead_letter_objects") in grants
    assert "telemetry_ingest" not in _vector("iam_required.json")["dynamodb_writes"]
    assert "telemetry_stream" in _vector("iam_required.json")["dynamodb_writes"]


def test_the_deployed_policy_shape_is_what_the_proof_reads() -> None:
    document = json.loads((COMMITTED / "device_policy.json").read_text(encoding="utf-8"))

    assert document == exporter._device_policy()


@given(st.lists(WRITES, max_size=12), st.randoms())
def test_write_entries_ignore_order_and_duplicates(writes: list[_Write], random) -> None:
    shuffled = [*writes, *writes]
    random.shuffle(shuffled)

    assert _write_entries(shuffled) == _write_entries(writes)


@given(st.lists(WRITES, max_size=12), st.integers(min_value=1, max_value=9999))
def test_write_entries_drop_go_line_numbers(writes: list[_Write], line: int) -> None:
    numbered = [
        _Write(f"{write.site}x:{line}", write.operation, write.action, write.tables, False)
        for write in writes
    ]
    unnumbered = [
        _Write(f"{write.site}x", write.operation, write.action, write.tables, False)
        for write in writes
    ]

    assert _write_entries(numbered) == _write_entries(unnumbered)


@given(GRANTS)
def test_a_grant_entry_round_trips_through_json(grant: tuple[str, str, tuple]) -> None:
    assert _decoded(list(_grant_entry(grant))) == grant
