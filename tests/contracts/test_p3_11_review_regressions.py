"""P3-11 GREEN review regressions (new file, disclosed in the PR; the approved gate tests are
frozen). Each test pins one finding of the two diff reviews of the runbook and ADR paragraphs."""

import re
from pathlib import Path

import yaml

from tests.contracts.test_p2_acceptance_gate import markdown_section

ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "docs/p3-ingestion-rollout-runbook.md"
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
    """The observed marks come from `observed_at`; only a skewed clock is kept from pinning them."""
    text = _p3_paragraph(ADR_006)
    assert "never by a replay or a device clock" not in text
    assert re.search(r"skewed device clock never pins the observed mark", text)
    assert re.search(r"`received_at`", text)




def test_runbook_release_gate_lists_verify_influx() -> None:
    text = _section("Preconditions")
    for target in ("verify-python", "verify-go", "verify-influx", "verify-ingestion"):
        assert f"`make {target}`" in text, target


def test_runbook_suspended_device_is_its_own_bullet() -> None:
    raw = markdown_section(RUNBOOK.read_text(encoding="utf-8"), "Decommissioning")
    bullets = [" ".join(b.split()) for b in re.split(r"^- ", raw, flags=re.MULTILINE)[1:]]
    (account,) = [b for b in bullets if b.startswith("**IntegrationAccount.**")]
    assert "suspended" not in account
    (device,) = [b for b in bullets if b.startswith("**Suspended Device.**")]
    assert re.search(r"temporary fence", device) and re.search(r"DLQ", device)


def _runbook() -> str:
    return " ".join(RUNBOOK.read_text(encoding="utf-8").split())


def test_runbook_least_privilege_matches_the_worker_grants() -> None:
    """The worker's DynamoDB grant is table-wide, and it may read queue attributes."""
    tofu = (ROOT / "infra/opentofu/ingestion_queues.tf").read_text(encoding="utf-8")
    assert '"sqs:GetQueueAttributes"' in tofu
    text = _section("Preconditions")
    assert "its DynamoDB rows" not in text
    assert re.search(r"read the attributes of the source queue", text)
    assert re.search(r"without a leading-key condition", text)
    assert "`<project>-<env>-telemetry-ingress-operator`" in text




def test_runbook_dlq_drill_states_what_sample_and_redrive_really_do() -> None:
    text = _section("DLQ drill")
    assert "Both subcommands are a dry run" not in text
    assert re.search(r"`sample` only reads and releases", text)
    assert re.search(r"`sent_at`", text) and "receive count, age," not in text
    assert "leave them in the DLQ" not in text
    assert re.search(r"`redrive` has no filter", text)


def test_runbook_partial_mark_and_rerun_exit_codes() -> None:
    text = _section("Quarantine reconciliation drill")
    assert "a conflict stopped the rest" not in text
    assert re.search(r"each row is marked on its own", text)
    assert re.search(r"`not_open`.{0,40}exits 3", text)


def test_runbook_deadline_says_one_place_and_the_four_day_source_limit() -> None:
    text = _section("Alarms and deadlines")
    assert "kept in two places" not in text
    assert re.search(r"one of two places", text)
    assert re.search(r"4 days in the source queue", text)
    assert "python -m limnopulse_workers.admin.telemetry_dlq" in _runbook()
    assert "scripts/admin/telemetry_" not in _runbook()


# --- Codex review on PR #122 ---------------------------------------------------------------------




def test_runbook_does_not_promise_replay_for_terminal_fences() -> None:
    """Decommissioned and revoked states are terminal, and a replay keeps the original ids."""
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


def test_readme_rollbacks_scale_the_ingress_down_instead_of_restarting() -> None:
    text = " ".join(README.read_text(encoding="utf-8").split())
    assert "INGEST_V2_ENABLED" not in text
    assert "restart the API" not in text
    (p3,) = _readme_paragraphs("**Rollback:**")
    assert re.search(r"set the `ingress` replicas to 0", p3)
    assert "](docs/p3-ingestion-rollout-runbook.md#rollback)" in p3
    architecture = " ".join((ROOT / "docs/architecture.md").read_text(encoding="utf-8").split())
    assert "INGEST_V2_ENABLED" not in architecture
    assert "restart the API" not in architecture
    assert "set the `ingress` replicas to 0" in architecture
    assert "defaults and restart." not in architecture
    # GitHub's `#rollback` anchor needs a heading whose text is exactly "Rollback".
    assert re.search(r"^#+ Rollback\s*$", RUNBOOK.read_text(encoding="utf-8"), re.MULTILINE)


def test_the_compose_worker_leaves_drain_and_wait_at_their_defaults() -> None:
    services = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))["services"]
    worker = services["telemetry-ingest-worker"]
    assert "env_file" not in worker
    environment = worker.get("environment") or {}
    if isinstance(environment, list):
        environment = dict(entry.partition("=")[::2] for entry in environment)
    for name in ("TELEMETRY_INGEST_DRAIN_SECONDS", "TELEMETRY_INGEST_WORKER_WAIT_SECONDS"):
        assert name not in environment, name


def test_runbook_says_a_rerun_after_a_partial_mark_gets_a_new_replay_id() -> None:
    """#116 P3-09: already on main since P3-11; pinned so it cannot regress."""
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
