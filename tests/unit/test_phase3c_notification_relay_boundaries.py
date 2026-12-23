import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _production_go_sources(directory: Path) -> str:
    return "\n".join(
        path.read_text(encoding="utf-8")
        for path in directory.rglob("*.go")
        if not path.name.endswith("_test.go")
    )


def test_notification_relay_is_query_only_bounded_and_one_shot() -> None:
    relay_sources = _production_go_sources(ROOT / "internal" / "notifications" / "relay")
    # ADR-020: the notification-relay executable and its composition stay one-shot too.
    entrypoint_source = _production_go_sources(ROOT / "cmd" / "notification-relay")
    client_sources = _production_go_sources(ROOT / "internal" / "notifications" / "novu")
    sources = "\n".join((relay_sources, client_sources, entrypoint_source))

    assert ".Scan(" not in sources
    assert "ScanInput" not in sources
    assert "time.Sleep" not in sources
    assert "for {" not in sources
    assert "ReceiveMessage" not in sources
    for retired in ("service/ses", "service/sqs", "service/secretsmanager"):
        assert retired not in sources
    assert "attribute_not_exists(#relay_work_kind)" in sources
    assert "TransactItems" in sources
    assert "Courier.Trigger(" in sources
    assert "Courier.LookupRun(" in sources
    assert "relaycompose.Run" in entrypoint_source


def _json_tags(source: str, struct: str) -> set[str]:
    body = source.split(f"type {struct} struct", 1)[1].split("\n}\n", 1)[0]
    return set(re.findall(r'json:"([^",]+)', body))


def test_provider_request_carries_only_the_pseudonymous_recipient_and_alert_facts() -> None:
    client_source = (ROOT / "internal" / "notifications" / "novu" / "client.go").read_text(
        encoding="utf-8"
    )

    assert _json_tags(client_source, "triggerRequest") == {
        "name",
        "to",
        "payload",
        "transactionId",
    }
    assert _json_tags(client_source, "triggerRecipient") == {"subscriberId"}
    assert _json_tags(client_source, "triggerPayload") == {
        "kind",
        "eventId",
        "ruleName",
        "assetId",
        "metricLabel",
        "condition",
        "windowStart",
        "windowEnd",
        "url",
        "componentId",
        "observedValue",
    }


def test_run_summary_fields_are_no_pii() -> None:
    runner_source = (
        ROOT / "internal" / "notifications" / "relay" / "runner.go"
    ).read_text(encoding="utf-8")
    summary = runner_source.split("type RunSummary struct", 1)[1].split(
        "type Runner struct", 1
    )[0]

    for forbidden in (
        "email_address",
        "normalized_email",
        "recipient_id",
        "subject",
        "html",
        "message_body",
        "content_hash",
    ):
        assert forbidden not in summary.lower()
