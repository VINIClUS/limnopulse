import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from limnopulse_core.domain.billing_notices import NoticeStep
from limnopulse_core.domain.notification_handoff import relay_index_key
from limnopulse_workers.billing_notice_outbox import intent_from_item, intent_to_item
from scripts.dev import export_billing_notice_vectors as exporter
from scripts.dev import novu_workflows

TESTDATA = Path(__file__).resolve().parents[2] / "testdata"
VECTORS = json.loads(exporter.OUTPUT_PATH.read_text(encoding="utf-8"))["vectors"]
DEFINITION = next(
    item for item in novu_workflows.load_definitions() if item["workflowId"] == exporter.WORKFLOW
)
ALERT_VECTORS = {
    "notification_handoff_vectors.json": (
        "aaf42db810042a8c2167b79551f9f085ea5bcf4800099f1bddb4f243af9dbfb8"
    ),
    "notification_identity_vectors.json": (
        "57cb29abbbb17c6ae814d724f1b7584a6d8ba57ce547ad31d16268ad626ac13f"
    ),
}
RECORD_FIELDS = {
    "PK",
    "SK",
    "entity_type",
    "outbox_id",
    "tenant_id",
    "kind",
    "status",
    "billing_step",
    "billing_caused_at",
    "billing_round",
    "billing_effective_at",
    "billing_send_until",
    "created_at",
    "relay_schema_version",
    "expansion_status",
    "available_at",
    "relay_work_kind",
    "relay_gsi_pk",
    "relay_gsi_sk",
}


@pytest.mark.parametrize(("name", "digest"), ALERT_VECTORS.items())
def test_billing_changes_no_alert_vector(name: str, digest: str) -> None:
    assert hashlib.sha256((TESTDATA / name).read_bytes()).hexdigest() == digest


def test_committed_vectors_match_the_exporter(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["export_billing_notice_vectors.py", "--check"])
    assert exporter.main() == 0


def test_the_relay_key_uses_the_bucket_and_the_encoding_of_the_alert_vectors() -> None:
    vectors = json.loads((TESTDATA / "notification_identity_vectors.json").read_text())
    at = datetime(2027, 1, 1, tzinfo=UTC)
    for vector in vectors["relay_vectors"]:
        key = relay_index_key(vector["work_kind"], vector["tenant_id"], vector["item_id"], at)
        kind, _, tenant, item = vector["gsi_sk"].split("#")
        assert key.partition_key == vector["gsi_pk"]
        assert key.sort_key == f"{kind}#2027-01-01T00:00:00.000000000Z#{tenant}#{item}"


@pytest.mark.parametrize("vector", VECTORS, ids=lambda vector: vector["name"])
def test_a_record_holds_the_listed_fields_and_round_trips(vector) -> None:
    record = vector["record"]

    assert set(record) == RECORD_FIELDS
    assert intent_to_item(intent_from_item(record)) == record
    assert record["SK"] == f"NOTIFICATION_OUTBOX#{vector['outbox_id']}"


@pytest.mark.parametrize("vector", VECTORS, ids=lambda vector: vector["name"])
def test_a_trigger_matches_the_schema_and_names_no_recipient(vector) -> None:
    trigger, schema = vector["trigger"], DEFINITION["payloadSchema"]
    payload = trigger["payload"]

    assert schema["additionalProperties"] is False
    assert set(payload) == set(schema["required"]) == set(schema["properties"])
    assert payload["kind"] in schema["properties"]["kind"]["enum"]
    assert payload["step"] in schema["properties"]["step"]["enum"]
    assert vector["input"]["recipient_id"] not in json.dumps(trigger)
    assert trigger["transactionId"] == vector["delivery_id"]


def test_every_step_has_a_vector_and_a_text() -> None:
    steps = {step.value for step in NoticeStep}

    assert {vector["input"]["step"] for vector in VECTORS} == steps
    assert set(DEFINITION["payloadSchema"]["properties"]["step"]["enum"]) == steps


def test_a_member_cannot_mute_the_workflow() -> None:
    preferences = novu_workflows.effective_preferences(DEFINITION["preferences"])

    assert DEFINITION["tags"] == ["billing"]
    assert preferences == {"all": {"enabled": True, "readOnly": True}, "exceptions": {}}


def test_every_text_covers_the_steps_without_a_price() -> None:
    branches = {step.value for step in NoticeStep} - {NoticeStep.STOPPED.value}
    for step in DEFINITION["steps"]:
        controls = step["controlValues"]
        body = controls["body"]
        assert "Se o pagamento já foi feito, nenhuma ação é necessária." in body
        assert set(re.findall(r"payload\.step == '(\w+)'", body)) == branches
        for text in (body, controls.get("subject", "")):
            assert re.search(r"R\$|US\$|BRL|USD|stripe|fatura|valor", text, re.IGNORECASE) is None
        assert "nunca antes de três dias após este aviso" in body


def test_every_message_outside_the_inbox_names_the_organization() -> None:
    for step in DEFINITION["steps"]:
        if step["type"] != "in_app":
            assert "payload.tenantId" in step["controlValues"]["body"], step["name"]


@pytest.mark.parametrize("step", DEFINITION["steps"], ids=lambda step: step["name"])
def test_every_sentence_keeps_the_date(step) -> None:
    chains = re.findall(r"\{% if .*?\{% endif %\}", step["controlValues"]["body"])
    (sentences,) = [chain for chain in chains if "período de teste termina" in chain]
    texts = re.split(r"\{%.*?%\}", sentences)[1:-1]

    assert len(texts) == len(NoticeStep)
    for text in texts:
        assert "{{payload.date}}" in text
