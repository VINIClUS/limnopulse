import json
import re
import sys

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from scripts.dev import export_notification_handoff_vectors as exporter
from scripts.dev import novu_workflows

DEFINITIONS = {item["workflowId"]: item for item in novu_workflows.load_definitions()}
VECTORS = json.loads(exporter.OUTPUT_PATH.read_text(encoding="utf-8"))["vectors"]
IDENTITY_FIELD = st.text(min_size=1).filter(lambda value: "\0" not in value)
ALERT_WORKFLOWS = sorted(
    workflow for workflow, item in DEFINITIONS.items() if "billing" not in item["tags"]
)
LIQUID = re.compile(r"\{\{.*?\}\}|\{%.*?%\}")


def test_committed_vectors_match_the_exporter(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["export_notification_handoff_vectors.py", "--check"])
    assert exporter.main() == 0


@pytest.mark.parametrize("vector", VECTORS, ids=lambda vector: vector["name"])
def test_every_trigger_matches_the_payload_schema_of_its_workflow(vector) -> None:
    schema = DEFINITIONS[vector["trigger"]["name"]]["payloadSchema"]
    payload = vector["trigger"]["payload"]
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) <= set(payload) <= set(schema["properties"])
    assert all(isinstance(value, str) for value in payload.values())
    assert payload["kind"] in schema["properties"]["kind"]["enum"]
    assert vector["trigger"]["transactionId"] == vector["delivery_id"]


def test_triggers_carry_no_raw_recipient_or_tenant_field() -> None:
    for vector in VECTORS:
        trigger = vector["trigger"]
        assert vector["input"]["recipient_id"] not in json.dumps(trigger)
        assert set(trigger) == {"name", "to", "payload", "transactionId"}
        assert set(trigger["to"]) == {"subscriberId"}


@pytest.mark.parametrize("workflow_id", sorted(DEFINITIONS))
def test_templates_use_declared_variables_and_single_quotes(workflow_id: str) -> None:
    definition = DEFINITIONS[workflow_id]
    declared = set(definition["payloadSchema"]["properties"])
    for step in definition["steps"]:
        source = json.dumps(step["controlValues"], ensure_ascii=False)
        for expression in LIQUID.findall(source):
            assert '"' not in expression
            assert set(re.findall(r"payload\.(\w+)", expression)) <= declared


def test_every_workflow_that_is_not_a_billing_one_is_an_alert() -> None:
    assert ALERT_WORKFLOWS == ["alert-critical", "alert-warning"]
    assert all(DEFINITIONS[workflow]["tags"] == ["alerts"] for workflow in ALERT_WORKFLOWS)


@pytest.mark.parametrize("workflow_id", ALERT_WORKFLOWS)
def test_email_bodies_escape_free_text(workflow_id: str) -> None:
    email = next(
        step for step in DEFINITIONS[workflow_id]["steps"] if step["type"] == "email"
    )
    body = email["controlValues"]["body"]
    for field in ("ruleName", "assetId", "componentId", "eventId"):
        assert f"{{{{payload.{field} | escape}}}}" in body
        assert f"{{{{payload.{field}}}}}" not in body


@given(IDENTITY_FIELD, IDENTITY_FIELD, IDENTITY_FIELD)
def test_subscriber_identity_is_deterministic_and_tenant_scoped(tenant, other, recipient) -> None:
    subscriber = notification_subscriber_id(tenant, recipient)
    assert subscriber == notification_subscriber_id(tenant, recipient)
    assert re.fullmatch(r"sub_[0-9a-f]{64}", subscriber)
    assert (subscriber == notification_subscriber_id(other, recipient)) == (tenant == other)


@pytest.mark.parametrize("fields", [("", "user"), ("tenant", ""), ("a\0b", "c"), ("a", "b\0c")])
def test_subscriber_identity_rejects_ambiguous_fields(fields: tuple[str, str]) -> None:
    with pytest.raises(ValueError):
        notification_subscriber_id(*fields)


def test_drift_reports_a_changed_step_and_ignores_server_fields() -> None:
    definition = DEFINITIONS["alert-critical"]
    remote = json.loads(json.dumps(definition)) | {"_id": "remote", "status": "ACTIVE"}
    assert novu_workflows.drift(definition, remote) == []
    remote["steps"][0]["controlValues"]["subject"] = "changed"
    assert novu_workflows.drift(definition, remote) == ["steps"]
    assert novu_workflows.drift(definition, None) == ["missing"]


def test_content_issues_fail_a_workflow_and_missing_integrations_do_not() -> None:
    broken = {"controls": {"subject": [{"message": "Content compilation error"}]}}
    unconnected = {"integration": {"chat": [{"message": "Missing active integration"}]}}
    remote = {
        "steps": [{"name": "Email", "issues": broken}, {"name": "Telegram", "issues": unconnected}]
    }
    assert novu_workflows.content_issues(remote) == ["Email.subject: Content compilation error"]


ENABLED = {"enabled": True}
SERVER_DEFAULT = {
    "all": {"enabled": True, "readOnly": False},
    "channels": {"email": ENABLED, "in_app": ENABLED, "chat": ENABLED, "push": ENABLED},
}
MUTED = {"enabled": False}


@pytest.mark.parametrize(
    "preferences",
    [
        {"user": {"all": MUTED, "channels": {}}, "default": SERVER_DEFAULT},
        {"user": None, "default": {"all": MUTED, "channels": {}}},
        {"user": None, "default": SERVER_DEFAULT | {"channels": {"email": MUTED}}},
        {"user": None, "default": {"all": {"enabled": True, "readOnly": True}, "channels": {}}},
    ],
    ids=["muted-in-dashboard", "muted-by-default", "channel-muted", "read-only"],
)
def test_drift_reports_preferences_that_would_silence_an_alert(preferences) -> None:
    definition = DEFINITIONS["alert-critical"]
    unchanged = definition | {"preferences": {"user": None, "default": SERVER_DEFAULT}}
    assert novu_workflows.drift(definition, unchanged) == []
    assert novu_workflows.drift(definition, definition | {"preferences": preferences}) == [
        "preferences"
    ]
