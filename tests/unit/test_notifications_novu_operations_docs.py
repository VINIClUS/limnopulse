import re
from pathlib import Path

import pytest

from scripts.dev import novu_workflows

ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "docs/runbooks/notifications-novu.md"
RETENTION = ROOT / "docs/backlog/notification-pii-retention.md"
ADR_024 = ROOT / "docs/adr/ADR-024-novu-cloud-delivers-notifications.md"
REPLACED_DOCUMENTS = (
    "docs/notifications-phase-3c-a.md",
    "docs/notifications-phase-3c-b.md",
    "docs/backlog/phase-3c-b-telegram.md",
)
RUNBOOK_SECTIONS = (
    "Secrets and access",
    "Workflows",
    "Email through SES",
    "Telegram",
    "Inbox",
    "Diagnosis by transactionId",
    "States `failed` and `unknown`",
    "Key rotation",
    "Kill switch",
    "Offboarding a member",
    "Rollback",
)


def _normalized(text: str) -> str:
    return " ".join(text.split())


def _section(heading: str) -> str:
    text = RUNBOOK.read_text(encoding="utf-8")
    return _normalized(text.split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0])


def _assert_ordered(text: str, steps: tuple[str, ...]) -> None:
    positions = [text.index(step) for step in steps]
    assert positions == sorted(positions)


def test_runbook_has_every_procedure() -> None:
    headings = re.findall(r"^## (.+)$", RUNBOOK.read_text(encoding="utf-8"), flags=re.MULTILINE)
    assert tuple(headings) == RUNBOOK_SECTIONS


def test_runbook_publishes_workflows_from_development_and_checks_production() -> None:
    section = _section("Workflows")
    _assert_ordered(
        section,
        (
            "novu_workflows.py apply",
            "novu_workflows.py check",
            "novu_workflows.py publish",
            "With the **Production** key, run `check` again",
        ),
    )
    for definition in novu_workflows.load_definitions():
        assert definition["workflowId"] in section


def test_runbook_deactivates_the_membership_before_deleting_the_subscriber() -> None:
    _assert_ordered(
        _section("Offboarding a member"),
        (
            "Deactivate the membership",
            "Wait for the relay run in progress to end",
            "Delete the subscriber",
            "Read it back",
        ),
    )


def test_runbook_moves_both_users_of_the_key_before_deleting_the_old_one() -> None:
    _assert_ordered(
        _section("Key rotation"),
        ("Generate new key", "Restart the API", "Verify both uses", "Delete the old key"),
    )


def test_runbook_records_the_safety_boundaries() -> None:
    assert "Suspend the `notification-relay` CronJob" in _section("Kill switch")
    assert "Do not deactivate a workflow" in _section("Kill switch")
    assert "Nothing discards old alerts" in _section("Kill switch")
    assert "Security HMAC encryption" in _section("Inbox")
    assert "`us-east-2`" in _section("Email through SES")
    assert "A trigger answer of `processed` proves nothing" in _section(
        "Diagnosis by transactionId"
    )
    assert "Do not edit a delivery row" in _section("States `failed` and `unknown`")
    assert "Never delete outbox or delivery rows" in _section("Rollback")


def test_retention_backlog_covers_the_external_processor() -> None:
    retention = _normalized(RETENTION.read_text(encoding="utf-8"))
    for phrase in ("Novu Cloud", "United States", "tenant offboarding", "retention periods"):
        assert phrase in retention


@pytest.mark.parametrize("document", (RUNBOOK, RETENTION, ADR_024), ids=lambda path: path.name)
def test_notification_documents_link_to_existing_files(document: Path) -> None:
    links = re.findall(r"\]\((?!https?://)([^)#]+)", document.read_text(encoding="utf-8"))
    assert links
    for link in links:
        assert (document.parent / link).is_file(), link


def test_replaced_documents_stay_removed() -> None:
    assert not [path for path in REPLACED_DOCUMENTS if (ROOT / path).exists()]


def test_the_historical_telegram_design_and_plan_are_kept() -> None:
    superpowers = ROOT / "docs/superpowers"
    assert (superpowers / "specs/2026-08-13-limnopulse-phase-3c-b-telegram-design.md").is_file()
    assert (superpowers / "plans/2026-08-13-limnopulse-phase-3c-b-telegram.md").is_file()
