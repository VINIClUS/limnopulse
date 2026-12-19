import re
from pathlib import Path

import yaml

from limnopulse_core.domain.ingestion import IngressAdmissionDenied
from tests.contracts.test_p2_acceptance_gate import markdown_section
from tests.support.iam_scan import KINESIS_CONSUMER_ACTIONS

ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "docs/runbooks/telemetry-ingest.md"
ADR_006 = ROOT / "docs/adr/ADR-006-telemetry-has-three-timestamps.md"


def _p3_paragraph(adr: Path) -> str:
    section = markdown_section(adr.read_text(encoding="utf-8"), "Implementation gate")
    (paragraph,) = [
        p for p in section.split("\n\n") if p.strip().startswith("**Phase split (P3).**")
    ]
    return " ".join(paragraph.split())


def _section(name: str) -> str:
    return " ".join(markdown_section(RUNBOOK.read_text(encoding="utf-8"), name).split())


def test_adr_006_does_not_claim_the_observed_mark_ignores_the_device_clock() -> None:
    text = _p3_paragraph(ADR_006)
    assert "never by a replay or a device clock" not in text
    assert re.search(r"skewed device clock never pins the observed mark", text)
    assert re.search(r"`received_at`", text)


def test_runbook_suspended_device_is_its_own_bullet() -> None:
    raw = markdown_section(RUNBOOK.read_text(encoding="utf-8"), "Decommissioning")
    bullets = [" ".join(b.split()) for b in re.split(r"^- ", raw, flags=re.MULTILINE)[1:]]
    (account,) = [b for b in bullets if b.startswith("**IntegrationAccount.**")]
    assert "suspended" not in account
    (device,) = [b for b in bullets if b.startswith("**Suspended Device.**")]
    assert re.search(r"temporary fence", device) and re.search(r"dead-lettered", device)


def test_runbook_says_device_publishes_are_dropped_while_the_device_is_suspended() -> None:
    raw = markdown_section(RUNBOOK.read_text(encoding="utf-8"), "Decommissioning")
    bullets = [" ".join(b.split()) for b in re.split(r"^- ", raw, flags=re.MULTILINE)[1:]]
    (device,) = [b for b in bullets if b.startswith("**Suspended Device.**")]
    assert re.search(r"dropped as `device_inactive`", device)
    assert re.search(r"not processed after reactivation", device)
    assert re.search(r"Only a replay envelope .* temporary fence", device)
    (publishes,) = [b for b in bullets if b.startswith("**Device publishes.**")]
    for reason in IngressAdmissionDenied:
        if reason.value.endswith("_inactive"):
            assert f"`{reason.value}`" in publishes, reason


def _runbook() -> str:
    return " ".join(RUNBOOK.read_text(encoding="utf-8").split())


def test_runbook_least_privilege_matches_the_stream_grants() -> None:
    text = _section("Stream, archive and grants")
    assert "`telemetry_stream` IAM user" in text
    for action in KINESIS_CONSUMER_ACTIONS:
        assert f"`{action.removeprefix('kinesis:')}`" in text, action
    assert "writes dead letters" in text
    assert "`kinesis:PutRecord` for replay" in text
    assert "sqs:" not in text.lower()


def test_runbook_dead_letter_drill_states_what_list_and_replay_really_do() -> None:
    text = _section("Dead-letter drill")
    assert re.search(r"Every command is a dry run unless `--apply` is given", text)
    assert re.search(r"hash and category, never its body", text)
    assert re.search(r"deleted only after the put succeeded", text)
    assert re.search(r"Exit code 3 means some puts failed", text)


def test_runbook_partial_mark_and_rerun_exit_codes() -> None:
    text = _section("Quarantine reconciliation drill")
    assert "a conflict stopped the rest" not in text
    assert re.search(r"each row is marked on its own", text)
    assert re.search(r"`not_open`.{0,40}exits 3", text)


def test_runbook_deadlines_name_the_stream_the_archive_and_the_replay_tool() -> None:
    text = _section("Alarms and deadlines")
    assert re.search(r"The stream keeps records for 24 h", text)
    assert re.search(r"The archive keeps records for 365 days", text)
    assert re.search(r"Within 30 days the completion ledger makes any replay idempotent", text)
    assert "`telemetry_replay archive`" in text
    assert "python -m limnopulse_workers.admin.telemetry_replay" in _runbook()
    assert "scripts/admin/telemetry_" not in _runbook()


# --- Codex review on PR #122 ---------------------------------------------------------------------


def test_runbook_does_not_promise_replay_for_terminal_fences() -> None:
    integrations = (ROOT / "packages/core/src/limnopulse_core/domain/integrations.py").read_text(
        encoding="utf-8"
    )
    for terminal in (
        "DeviceIntegrationStatus.DECOMMISSIONED: frozenset",
        "IntegrationAccountStatus.REVOKED: frozenset",
    ):
        assert terminal not in integrations, terminal
    drill = _section("Quarantine reconciliation drill")
    assert "restore the DeviceIntegration, account or Device" not in drill
    assert re.search(r"Dismiss fenced rows", drill)
    assert re.search(r"fenced again", drill)
    assert "persisted as replayable" not in _section("Decommissioning")


# --- #116 follow-ups from the P3-11 audit ---------------------------------------------------------

README = ROOT / "README.md"


def _readme_paragraphs(start: str) -> list[str]:
    text = README.read_text(encoding="utf-8")
    return [" ".join(p.split()) for p in text.split("\n\n") if p.strip().startswith(start)]


def test_readme_rollbacks_scale_the_worker_down_instead_of_restarting() -> None:
    text = " ".join(README.read_text(encoding="utf-8").split())
    assert "INGEST_V2_ENABLED" not in text
    assert "restart the API" not in text
    (p3,) = _readme_paragraphs("**Rollback:**")
    assert re.search(r"set the `telemetry-stream` replicas to 0", p3)
    assert "](docs/runbooks/telemetry-ingest.md)" in p3
    architecture = " ".join((ROOT / "docs/architecture.md").read_text(encoding="utf-8").split())
    assert "INGEST_V2_ENABLED" not in architecture
    assert "restart the API" not in architecture
    assert "set the `telemetry-stream` replicas to 0" in architecture
    assert "defaults and restart." not in architecture
    assert re.search(r"^#+ Rollback\s*$", RUNBOOK.read_text(encoding="utf-8"), re.MULTILINE)


def test_the_compose_stream_service_leaves_the_retry_budget_at_its_defaults() -> None:
    services = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))["services"]
    worker = services["telemetry-stream"]
    assert "env_file" not in worker
    environment = worker.get("environment") or {}
    if isinstance(environment, list):
        environment = dict(entry.partition("=")[::2] for entry in environment)
    for name in (
        "TELEMETRY_INGEST_RETRY_ATTEMPTS",
        "TELEMETRY_INGEST_RETRY_BASE_SECONDS",
        "TELEMETRY_INGEST_RETRY_CAP_SECONDS",
    ):
        assert name not in environment, name


def test_runbook_says_a_rerun_after_a_partial_mark_gets_a_new_replay_id() -> None:
    text = _section("Quarantine reconciliation drill")
    assert re.search(r"After a partial mark.{0,300}new replay id", text)


PLAN = ROOT / "docs/superpowers/plans/2026-10-30-limnopulse-v4-p3-ingress-integration.md"


def test_plan_marks_d7_and_d21_superseded_by_adr_020_and_keeps_their_text() -> None:
    text = PLAN.read_text(encoding="utf-8")
    (d7,) = [line for line in text.splitlines() if line.startswith("| D7 |")]
    (d21,) = [line for line in text.splitlines() if line.startswith("| D21 |")]
    assert "a bounded `on-failure` restart in production" in d7
    assert "The default deploy does not start it." in d21
    # Each superseded row points at its amendment where a reader meets it (like D16's `(A48)`).
    assert "**Superseded by ADR-020 (A49).**" in d7
    assert "**Superseded by ADR-020 (A49):**" in d21
    raw = markdown_section(text, "Audit amendments (r2)")
    (a49,) = [line for line in raw.splitlines() if line.startswith("| A49 |")]
    for pattern in (
        r"Superseded by ADR-020",
        r"D7's bounded `on-failure` restart",
        r"D21's rule that the default deploy does not start the worker",
        r"`unless-stopped`",
        r"While it is off, the deploy removes the worker",
        r"exits 78",
        r"`127\.0\.0\.1:8086`",
        r"A47 shutdown budget .{0,40}unchanged",
    ):
        assert re.search(pattern, a49), pattern
