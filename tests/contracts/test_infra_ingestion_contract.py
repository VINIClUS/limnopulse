import json
import re
from functools import cache
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
QUEUES = ROOT / "testdata" / "infra" / "queues.json"
RUNBOOK = ROOT / "docs" / "p3-ingestion-rollout-runbook.md"
TOFU_DIR = ROOT / "infra" / "opentofu"
INGESTION_QUEUES = TOFU_DIR / "ingestion_queues.tf"
DAY = 86_400


@cache
def _telemetry_ingress() -> dict[str, Any]:
    return json.loads(QUEUES.read_text(encoding="utf-8"))["telemetry_ingress"]


def _tofu() -> str:
    return INGESTION_QUEUES.read_text(encoding="utf-8")


def _section(heading: str) -> str:
    text = RUNBOOK.read_text(encoding="utf-8")
    match = re.search(rf"^## {re.escape(heading)}[ \t]*$", text, flags=re.MULTILINE)
    assert match is not None, f"missing heading ## {heading}"
    rest = text[match.end() :]
    following = re.search(r"^#{1,2} ", rest, flags=re.MULTILINE)
    return " ".join((rest[: following.start()] if following else rest).split())


def _retention() -> list[int]:
    return sorted(
        int(value) for value in re.findall(r"message_retention_seconds\s*=\s*(\d+)", _tofu())
    )


def _max_receive_counts() -> set[int]:
    return {int(value) for value in re.findall(r"maxReceiveCount\s*=\s*(\d+)", _tofu())}


def test_the_completion_ttl_outlives_queue_and_dead_letter_retention() -> None:
    retention = _retention()

    assert len(retention) == 2
    assert _telemetry_ingress()["completion_ttl_seconds"] > sum(retention)


def test_the_pending_bound_stays_below_the_queue_max_receive_count() -> None:
    counts = _max_receive_counts()

    assert counts
    assert _telemetry_ingress()["pending_max_receives"] < min(counts)


def test_the_module_keeps_the_two_tables() -> None:
    tofu = "\n".join(path.read_text(encoding="utf-8") for path in TOFU_DIR.glob("*.tf"))

    assert len(re.findall(r'resource "aws_dynamodb_table"', tofu)) == 2


def test_the_runbook_states_the_ingress_queue_properties() -> None:
    text = _section("Preconditions")
    retention = _retention()
    visibility = re.search(r"visibility_timeout_seconds\s*=\s*(\d+)", _tofu())
    long_poll = re.search(r"receive_wait_time_seconds\s*=\s*(\d+)", _tofu())
    assert visibility is not None and long_poll is not None

    assert retention == [4 * DAY, 14 * DAY]
    for seconds in retention:
        assert re.search(rf"\b{seconds // DAY} days", text, re.IGNORECASE), seconds
    for value in (visibility.group(1), long_poll.group(1)):
        assert re.search(rf"\b{value} ?s", text), value


def test_the_runbook_states_the_alarms_and_the_redrive_bound() -> None:
    text = _section("Alarms and deadlines")
    suffixes = re.findall(
        r'alarm_name\s*=\s*"\$\{var\.project_name\}-\$\{var\.environment\}-([a-z-]+)"', _tofu()
    )
    (max_receive_count,) = _max_receive_counts()

    assert suffixes
    for suffix in suffixes:
        assert suffix in text, suffix
    assert re.search(rf"`maxReceiveCount`.{{0,20}}\b{max_receive_count}\b", text, re.IGNORECASE)


def test_the_worker_may_read_the_queue_attributes_the_runbook_says_it_reads() -> None:
    assert re.search(r"read the attributes of the source queue", _section("Preconditions"))
    assert '"sqs:GetQueueAttributes"' in _tofu()
