import hashlib
import json
import re
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
TOFU_ROOT = ROOT / "infra" / "opentofu"


def _read(relative_path: str) -> str:
    return (TOFU_ROOT / relative_path).read_text(encoding="utf-8")


def _opentofu_text_files() -> list[Path]:
    return [
        path for path in TOFU_ROOT.rglob("*") if path.is_file() and ".terraform" not in path.parts
    ]


def _eventbridge_transformers(ses: str) -> dict[str, tuple[dict[str, str], str]]:
    transformers: dict[str, tuple[dict[str, str], str]] = {}
    target_pattern = re.compile(
        r'resource "aws_cloudwatch_event_target" "(?P<name>[^"]+)"\s*\{'
        r"(?P<body>.*?)(?=\nresource |\Z)",
        re.DOTALL,
    )
    for target in target_pattern.finditer(ses):
        body = target.group("body")
        paths_match = re.search(r"input_paths\s*=\s*\{(?P<paths>.*?)\n\s*\}", body, re.DOTALL)
        template_match = re.search(
            r"input_template\s*=\s*<<-JSON\n(?P<template>.*?)\n\s*JSON",
            body,
            re.DOTALL,
        )
        if paths_match is None or template_match is None:
            continue
        paths = dict(re.findall(r'(\w+)\s*=\s*"([^"]+)"', paths_match.group("paths")))
        transformers[target.group("name")] = (paths, template_match.group("template").strip())
    return transformers


def _render_eventbridge_template(
    paths: dict[str, str], template: str, event: dict[str, Any]
) -> dict[str, Any]:
    def read_path(path: str) -> Any:
        value: Any = event
        for component in path.removeprefix("$.").split("."):
            match = re.fullmatch(r"([^[]+)(?:\[(\d+)\])?", component)
            assert match is not None
            value = value[match.group(1)]
            if match.group(2) is not None:
                value = value[int(match.group(2))]
        return value

    rendered = template
    for variable, path in paths.items():
        rendered = rendered.replace(f"<{variable}>", json.dumps(read_path(path)))
    assert not re.search(r"<\w+>", rendered)
    return json.loads(rendered)


def test_opentofu_layout_documents_cloud_boundary() -> None:
    expected_files = {
        "README.md",
        "backend.example.hcl",
        "cognito.tf",
        "dynamodb.tf",
        "env/cloud.tfvars.example",
        "outputs.tf",
        "providers.tf",
        "queues.tf",
        "ses.tf",
        "variables.tf",
        "versions.tf",
    }

    assert {
        str(path.relative_to(TOFU_ROOT)).replace("\\", "/")
        for path in TOFU_ROOT.rglob("*")
        if path.is_file()
    } >= expected_files

    readme = _read("README.md")
    root_readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "Docker Compose" in readme
    assert "development" in readme
    assert "OpenTofu" in readme
    assert "cloud" in readme
    assert "tofu apply" not in readme.lower()
    assert "tofu init -backend=false" in readme
    assert "tofu init -backend=false" in root_readme
    assert "tofu init -backend-config=backend.example.hcl" not in readme
    assert "tofu init -backend-config=backend.example.hcl" not in root_readme


def test_versions_pin_opentofu_and_aws_provider_with_backend_placeholder() -> None:
    versions = _read("versions.tf")
    backend = _read("backend.example.hcl")

    assert 'required_version = ">= 1.10.0"' in versions
    assert 'source  = "hashicorp/aws"' in versions
    assert re.search(r'version\s+=\s+"~>\s*6\.33"', versions)
    assert 'backend "s3" {}' in versions
    assert re.search(r'bucket\s+=\s+"replace-with-remote-state-bucket"', backend)
    assert re.search(r'key\s+=\s+"limnopulse/cloud/terraform.tfstate"', backend)
    assert re.search(r'region\s+=\s+"us-east-2"', backend)
    assert re.search(r"^use_lockfile\s*=\s*true$", backend, re.MULTILINE)
    assert "dynamodb_table" not in backend


def test_cloud_dynamodb_tables_use_the_aws_owned_key() -> None:
    dynamodb = _read("dynamodb.tf")
    tables = dict(
        re.findall(
            r'resource "aws_dynamodb_table" "(\w+)"\s*\{(.*?)(?=\nresource |\Z)',
            dynamodb,
            re.DOTALL,
        )
    )

    assert set(tables) == {"domain", "audit"}
    for body in tables.values():
        assert re.search(r"server_side_encryption\s*\{\s*enabled\s*=\s*false\s*\}", body)
        assert "kms_key_arn" not in body


def test_cloud_dynamodb_tables_match_domain_contract() -> None:
    dynamodb = _read("dynamodb.tf")

    assert 'resource "aws_dynamodb_table" "domain"' in dynamodb
    assert 'resource "aws_dynamodb_table" "audit"' in dynamodb
    assert 'billing_mode = "PAY_PER_REQUEST"' in dynamodb
    assert re.search(r'hash_key\s+=\s+"PK"', dynamodb)
    assert re.search(r'range_key\s+=\s+"SK"', dynamodb)
    assert dynamodb.count('name = "PK"') >= 2
    assert dynamodb.count('name = "SK"') >= 2
    assert dynamodb.count('type = "S"') >= 4
    assert "point_in_time_recovery" in dynamodb
    assert "server_side_encryption" in dynamodb
    assert dynamodb.count('attribute_name = "expires_at"') == 2
    assert len(re.findall(r"ttl\s*\{", dynamodb)) == 2
    assert len(re.findall(r"ttl\s*\{[^}]*enabled\s+=\s+true", dynamodb, re.DOTALL)) == 2
    assert re.search(r'name\s+=\s+"AlertEvaluationByDue"', dynamodb)
    assert re.search(r'name\s+=\s+"AlertEventsByTenantTime"', dynamodb)
    assert re.search(r'name\s+=\s+"NotificationRelayByAvailableAt"', dynamodb)
    assert 'hash_key        = "GSI1PK"' in dynamodb
    assert 'range_key       = "GSI1SK"' in dynamodb
    assert 'hash_key        = "GSI2PK"' in dynamodb
    assert 'range_key       = "GSI2SK"' in dynamodb
    assert re.search(r'hash_key\s+=\s+"relay_gsi_pk"', dynamodb)
    assert re.search(r'range_key\s+=\s+"relay_gsi_sk"', dynamodb)
    assert re.search(r'projection_type\s+=\s+"INCLUDE"', dynamodb)
    assert re.search(r'non_key_attributes\s+=\s+\["relay_work_kind"\]', dynamodb)
    assert 'projection_type = "KEYS_ONLY"' in dynamodb
    assert 'projection_type = "ALL"' in dynamodb


def test_cognito_resources_export_application_environment_contract() -> None:
    cognito = _read("cognito.tf")
    outputs = _read("outputs.tf")

    assert 'resource "aws_cognito_user_pool" "main"' in cognito
    assert 'resource "aws_cognito_user_pool_client" "api"' in cognito
    assert 'auto_verified_attributes = ["email"]' in cognito
    assert "generate_secret = false" in cognito
    assert '"ALLOW_USER_SRP_AUTH"' in cognito
    assert 'output "cognito_user_pool_id"' in outputs
    assert 'output "cognito_client_id"' in outputs
    assert 'output "cognito_issuer"' in outputs
    assert (
        "https://cognito-idp.${var.aws_region}.amazonaws.com/${aws_cognito_user_pool.main.id}"
        in outputs
    )
    assert "Cloud Redis endpoint placeholder only" in outputs
    assert "Cloud InfluxDB endpoint placeholder only" in outputs


def test_notification_queues_and_ses_eventbridge_boundary_are_safe_by_default() -> None:
    queues = _read("queues.tf")
    ses = _read("ses.tf")
    variables = _read("variables.tf")
    tfvars = _read("env/cloud.tfvars.example")

    for resource in (
        "notification_jobs",
        "notification_jobs_dlq",
        "telegram_notification_jobs",
        "telegram_notification_jobs_dlq",
        "ses_events",
        "ses_events_dlq",
        "ses_events_routing_dlq",
    ):
        assert f'resource "aws_sqs_queue" "{resource}"' in queues
    assert len(re.findall(r"sqs_managed_sse_enabled\s+=\s+true", queues)) == 7
    assert len(re.findall(r"maxReceiveCount\s+=\s+8", queues)) == 3
    assert 'resource "aws_sqs_queue_redrive_allow_policy" "notification_jobs_dlq"' in queues
    assert (
        'resource "aws_sqs_queue_redrive_allow_policy" "telegram_notification_jobs_dlq"' in queues
    )
    assert 'resource "aws_sqs_queue_redrive_allow_policy" "ses_events_dlq"' in queues
    assert 'resource "aws_sqs_queue_policy" "ses_events"' in queues
    assert 'resource "aws_sqs_queue_policy" "ses_events_routing_dlq"' in queues

    assert 'resource "aws_sesv2_configuration_set" "notifications"' in ses
    assert 'resource "aws_sesv2_configuration_set_event_destination" "eventbridge"' in ses
    assert 'resource "aws_cloudwatch_event_rule" "ses_notifications"' in ses
    assert 'resource "aws_cloudwatch_event_target" "ses_events"' in ses
    for event_type in ("SEND", "DELIVERY", "DELIVERY_DELAY", "BOUNCE", "COMPLAINT", "REJECT"):
        assert f'"{event_type}"' in ses
    assert "dead_letter_config" in ses
    assert "retry_policy" in ses
    assert "aws_ses_email_identity" not in ses
    assert "aws_iam_role" not in ses
    assert "aws_scheduler" not in ses

    for variable in (
        "notification_jobs_queue_name",
        "notification_jobs_dlq_name",
        "ses_events_queue_name",
        "ses_events_dlq_name",
        "ses_events_routing_dlq_name",
        "ses_configuration_set_name",
    ):
        assert f'variable "{variable}"' in variables
        assert re.search(rf"^{variable}\s+=", tfvars, re.MULTILINE)
    assert re.search(
        r'^notification_jobs_queue_name\s+=\s+"limnopulse-notification-jobs"$',
        tfvars,
        re.MULTILINE,
    )
    assert re.search(r'^ses_events_queue_name\s+=\s+"limnopulse-ses-events"$', tfvars, re.MULTILINE)


def test_ses_eventbridge_rules_match_only_the_notifications_configuration_set() -> None:
    ses = _read("ses.tf")
    for rule in ("ses_notifications", "ses_notifications_bounce", "ses_notifications_reject"):
        match = re.search(
            rf'resource "aws_cloudwatch_event_rule" "{rule}"\s*\{{(?P<body>.*?)(?=\nresource |\Z)',
            ses,
            re.DOTALL,
        )
        assert match is not None
        assert '"ses:configuration-set" = [var.ses_configuration_set_name]' in match.group("body")


def test_email_worker_policy_scopes_send_email_to_configured_sender() -> None:
    ses = _read("ses.tf")

    policy_match = re.search(
        r'data "aws_iam_policy_document" "email_worker"\s*\{(?P<body>.*?)(?=\ndata |\nresource '
        r"|\Z)",
        ses,
        re.DOTALL,
    )
    assert policy_match is not None
    body = policy_match.group("body")
    assert "count = var.email_delivery ? 1 : 0" in body

    statement_match = re.search(
        r'sid\s*=\s*"SesSendEmail".*?\}(?=\n\s*\}\s*\n\s*statement|\Z)',
        body,
        re.DOTALL,
    )
    assert statement_match is not None
    statement = statement_match.group(0)
    assert '"ses:SendEmail"' in statement
    assert '"sesv2:SendEmail"' not in statement
    assert 'variable = "ses:FromAddress"' in statement
    assert "values   = [var.ses_from_address]" in statement
    assert "precondition" not in body


def test_ses_eventbridge_targets_emit_only_parseable_non_pii_feedback() -> None:
    ses = _read("ses.tf")
    transformers = _eventbridge_transformers(ses)
    assert set(transformers) == {"ses_events", "ses_events_bounce", "ses_events_reject"}

    base_event = {
        "version": "0",
        "id": "evt_transformer_contract",
        "detail-type": "Simple Email Service Email Sending Event",
        "source": "aws.ses",
        "detail": {
            "eventType": "Send",
            "mail": {
                "messageId": "provider_message_1",
                "source": "sender@example.test",
                "destination": ["recipient@example.test"],
                "headers": [{"name": "Subject", "value": "secret subject"}],
                "commonHeaders": {"subject": "secret subject"},
                "tags": {"delivery_id": ["del_1"], "attempt_id": ["att_1"]},
            },
            "bounce": {
                "bounceType": "Permanent",
                "bouncedRecipients": [{"emailAddress": "recipient@example.test"}],
            },
            "complaint": {"complainedRecipients": [{"emailAddress": "recipient@example.test"}]},
            "deliveryDelay": {"delayedRecipients": [{"emailAddress": "recipient@example.test"}]},
            "reject": {"reason": "Bad content"},
        },
    }
    routes = {
        "Send": "ses_events",
        "Delivery": "ses_events",
        "DeliveryDelay": "ses_events",
        "Complaint": "ses_events",
        "Bounce": "ses_events_bounce",
        "Reject": "ses_events_reject",
    }
    forbidden_paths = {
        "$.detail",
        "$.detail.mail.source",
        "$.detail.mail.destination",
        "$.detail.mail.headers",
        "$.detail.mail.commonHeaders",
        "$.detail.bounce.bouncedRecipients",
        "$.detail.complaint.complainedRecipients",
        "$.detail.deliveryDelay.delayedRecipients",
    }
    forbidden_keys = {
        "sourceIp",
        "destination",
        "headers",
        "commonHeaders",
        "subject",
        "bouncedRecipients",
        "complainedRecipients",
        "delayedRecipients",
        "recipients",
        "emailAddress",
    }

    for event_type, route in routes.items():
        paths, template = transformers[route]
        assert forbidden_paths.isdisjoint(paths.values())
        event = json.loads(json.dumps(base_event))
        event["detail"]["eventType"] = event_type
        emitted = _render_eventbridge_template(paths, template, event)
        assert emitted["version"] == "0"
        assert emitted["id"] == "evt_transformer_contract"
        assert emitted["detail-type"] == "Simple Email Service Email Sending Event"
        assert emitted["source"] == "aws.ses"
        detail = emitted["detail"]
        assert detail["eventType"] == event_type
        assert detail["mail"] == {
            "messageId": "provider_message_1",
            "tags": {"delivery_id": ["del_1"], "attempt_id": ["att_1"]},
        }
        serialized = json.dumps(emitted)
        assert "sender@example.test" not in serialized
        assert "recipient@example.test" not in serialized
        assert "secret subject" not in serialized
        assert forbidden_keys.isdisjoint(re.findall(r'"([^"]+)"\s*:', serialized))
        if event_type == "Bounce":
            assert detail["bounce"] == {"bounceType": "Permanent"}
        elif event_type == "Reject":
            assert detail["reject"] == {"reason": "Bad content"}
        elif event_type == "DeliveryDelay":
            assert detail["deliveryDelay"] == {}
        elif event_type == "Complaint":
            assert detail["complaint"] == {}


def test_notification_outputs_expose_runtime_queue_contract() -> None:
    outputs = _read("outputs.tf")

    for output in (
        "notification_jobs_queue_url",
        "notification_jobs_queue_arn",
        "notification_jobs_dlq_url",
        "ses_events_queue_url",
        "ses_events_queue_arn",
        "ses_events_dlq_url",
        "ses_events_routing_dlq_url",
        "ses_configuration_set_name",
    ):
        assert f'output "{output}"' in outputs
    assert 'description = "SQS_NOTIFICATION_JOBS_URL"' in outputs
    assert 'description = "SQS_SES_EVENTS_URL"' in outputs
    assert 'description = "SES_CONFIGURATION_SET_NAME"' in outputs


def test_opentofu_examples_and_gitignore_do_not_commit_state_or_secrets() -> None:
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    files = _opentofu_text_files()
    secret_patterns = [
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
        re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
        re.compile(r"\bghp_[A-Za-z0-9_]{20,}\b"),
        re.compile(r"\bsk-[A-Za-z0-9]{20,}\b"),
        re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\b"),
    ]

    assert ".terraform/" in gitignore
    assert "*.tfstate" in gitignore
    assert "*.tfvars" in gitignore
    assert "!*.tfvars.example" in gitignore
    assert "*.tfplan" in gitignore
    assert "*.tfbackend" in gitignore
    assert "!backend.example.hcl" in gitignore

    offenders: list[str] = []
    for path in files:
        text = path.read_text(encoding="utf-8")
        if any(pattern.search(text) for pattern in secret_patterns):
            offenders.append(str(path.relative_to(ROOT)))

    assert offenders == []


def test_opentofu_scaffold_avoids_local_only_and_disallowed_storage_stack() -> None:
    files = _opentofu_text_files()
    forbidden_terms = [
        "post" + "gres",
        "post" + "gresql",
        "psy" + "copg",
        "sql" + "alchemy",
        "fire" + "store",
        "fire" + "base",
        "dynamodb-local",
        "mqtt-broker",
        "telegraf",
        "mosquitto",
    ]
    forbidden = re.compile("|".join(forbidden_terms), re.IGNORECASE)

    offenders: list[str] = []
    for path in files:
        if forbidden.search(path.read_text(encoding="utf-8")):
            offenders.append(str(path.relative_to(ROOT)))

    assert offenders == []


# --- P3-02 telemetry ingress queues (ingestion_queues.tf) -----------------------------
#
# A minimal HCL reader: enough to resolve top-level blocks, their attributes and nested
# blocks without a new dependency. Attribute values stay raw expression text.

INGESTION_GATE = "var.telemetry_ingress ? 1 : 0"
# The on-call email subscription is the only block with a stricter gate: no mailbox, no
# subscription.
ALARM_EMAIL_GATE = 'var.telemetry_ingress && var.telemetry_ingress_alarm_email != "" ? 1 : 0'
ALARM_TOPIC = "aws_sns_topic.telemetry_ingress_alarms[0]"
UNCHANGED_FILE_SHA256 = {
    # ADR-020 S6 and S7 changed only comments: the shared workers user is marked
    # deprecated, and the header names the per-role principals instead of cmd/notifications.
    "iam_runtime.tf": "e8d838e394ffef3d0e04e4ccd21f2e6e98b441a694c9a3ac803b6661ac32e0ab",
    "queues.tf": "d85972d656c951d6a728fecfe4f762f0e96dc1e4687ee39d068edbea74ad9425",
}
# Digest of every pre-P3 block in variables.tf and outputs.tf (see _pre_p3_digest): P3-02
# may only append telemetry_ingress* / telemetry_ingest* blocks to those files, and ADR-020
# S6 only the ADR020_VARIABLES and ADR020_OUTPUTS blocks.
INGRESS_OUTPUTS = frozenset({"ingress_iam_user_name"})
DELIVERY_OUTPUTS = frozenset(
    {
        "external_secrets_runtime_iam_user_name",
        "external_secrets_delivery_iam_user_name",
        "image_signing_kms_key_arn",
        "image_signing_kms_alias_name",
        "image_signer_iam_user_name",
    }
)
PRE_P3_BLOCKS_SHA256 = {
    "variables.tf": "065e3ab3c03a0c7ca7383974d56d2893ef8a2f7c85a6d3d46cbded158b9b6fd6",
    "outputs.tf": "67f70e1569ba6bb1fc765025f92b8358101f8b90fc453272e8d46fd960aadda4",
}
MODULE_TF_FILES = {
    "cognito.tf",
    "delivery.tf",
    "dynamodb.tf",
    "iam_runtime.tf",
    "ingestion_queues.tf",
    "iot.tf",
    "outputs.tf",
    "providers.tf",
    "queues.tf",
    "ses.tf",
    "telegram.tf",
    "variables.tf",
    "versions.tf",
    "worker_alarms.tf",
    "workers.tf",
}
ADR020_VARIABLES = {
    "alert_evaluator_enabled",
    "notification_relay_enabled",
    "email_worker_enabled",
    "ses_feedback_worker_enabled",
    "telegram_worker_enabled",
    "worker_monitor_enabled",
    "worker_queue_age_alarm_threshold_seconds",
    "worker_queue_depth_alarm_threshold",
    "worker_alarm_actions",
    "worker_alarm_email",
    "limnopulse_admin_trusted_principal_arns",
}
ADR020_OUTPUTS = {
    "alert_evaluator_iam_user_name",
    "notification_relay_iam_user_name",
    "email_worker_iam_user_name",
    "ses_feedback_worker_iam_user_name",
    "telegram_worker_iam_user_name",
    "worker_monitor_iam_user_name",
    "limnopulse_admin_role_arn",
    "worker_alarm_topic_arn",
}
INGRESS_QUEUE = "aws_sqs_queue.telemetry_ingress[0]"
DLQ_QUEUE = "aws_sqs_queue.telemetry_ingress_dlq[0]"
TELEMETRY_VARIABLES = {
    "telemetry_ingress": ("bool", "false"),
    "telemetry_ingress_queue_name": ("string", '"limnopulse-telemetry-ingress"'),
    "telemetry_ingress_dlq_name": ("string", '"limnopulse-telemetry-ingress-dlq"'),
    "telemetry_ingress_age_alarm_threshold_seconds": ("number", "300"),
    "telemetry_ingress_depth_alarm_threshold": ("number", None),
    "telemetry_ingress_alarm_actions": ("list(string)", "[]"),
    "telemetry_ingress_alarm_email": ("string", '""'),
}


class _HclBlock:
    def __init__(self, kind: str, labels: tuple[str, ...], body: str) -> None:
        self.kind = kind
        self.labels = labels
        self.attrs, self.blocks = _parse_hcl_body(body)

    def nested(self, kind: str) -> list["_HclBlock"]:
        return [block for block in self.blocks if block.kind == kind]


def _skip_string(text: str, index: int) -> int:
    index += 1
    while text[index] != '"':
        index += 2 if text[index] == "\\" else 1
    return index + 1


def _skip_heredoc(text: str, index: int) -> int:
    match = re.compile(r"<<-?(\w+)\n").match(text, index)
    assert match is not None
    end = re.compile(rf"^\s*{match.group(1)}\s*$", re.MULTILINE).search(text, match.end())
    assert end is not None
    return end.end()


def _read_expression(text: str, index: int) -> tuple[str, int]:
    start, depth = index, 0
    while index < len(text):
        char = text[index]
        if char == '"':
            index = _skip_string(text, index)
            continue
        if text.startswith("<<", index):
            index = _skip_heredoc(text, index)
            continue
        if text.startswith("/*", index):
            index = text.index("*/", index) + 2
            continue
        if char == "#" or text.startswith("//", index):
            if depth == 0:
                break
            index = text.find("\n", index)
            continue
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == "\n" and depth == 0:
            break
        index += 1
    return text[start:index].strip(), index


def _matching_brace(text: str, index: int) -> int:
    depth = 0
    while index < len(text):
        char = text[index]
        if char == '"':
            index = _skip_string(text, index)
            continue
        if text.startswith("<<", index):
            index = _skip_heredoc(text, index)
            continue
        if text.startswith("/*", index):
            index = text.index("*/", index) + 2
            continue
        if char == "#" or text.startswith("//", index):
            index = text.find("\n", index)
            continue
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    raise AssertionError("unbalanced braces")


def _parse_hcl_body(text: str) -> tuple[dict[str, str], list[_HclBlock]]:
    attrs: dict[str, str] = {}
    blocks: list[_HclBlock] = []
    head = re.compile(
        r'\s*(?:(?:(?:#|//)[^\n]*\n|/\*.*?\*/)\s*)*([A-Za-z_][\w-]*)\s*((?:"[^"]*"\s*)*)(=|\{)',
        re.DOTALL,
    )
    index = 0
    while True:
        match = head.match(text, index)
        if match is None:
            assert re.fullmatch(r"(\s*((#|//)[^\n]*|/\*.*?\*/))*\s*", text[index:], re.DOTALL), (
                text[index : index + 80]
            )
            return attrs, blocks
        name = match.group(1)
        if match.group(3) == "=":
            value, index = _read_expression(text, match.end())
            assert name not in attrs, name
            attrs[name] = value
            continue
        close = _matching_brace(text, match.end() - 1)
        labels = tuple(re.findall(r'"([^"]*)"', match.group(2)))
        blocks.append(_HclBlock(name, labels, text[match.end() : close]))
        index = close + 1


def _tofu_blocks(relative_path: str) -> list[_HclBlock]:
    return _parse_hcl_body(_read(relative_path))[1]


def _block_signature(block: _HclBlock) -> list[object]:
    attrs = sorted((name, re.sub(r"\s+", " ", value)) for name, value in block.attrs.items())
    return [block.kind, list(block.labels), attrs, [_block_signature(b) for b in block.blocks]]


def _pre_p3_digest(relative_path: str) -> str:
    signatures = [
        _block_signature(block)
        for block in _tofu_blocks(relative_path)
        if not (
            block.labels
            and (
                block.labels[0].startswith(("telemetry_ingress", "telemetry_ingest"))
                or block.labels[0]
                in ADR020_VARIABLES | ADR020_OUTPUTS | INGRESS_OUTPUTS | DELIVERY_OUTPUTS
                or block.labels[0] in IOT_VARIABLES | set(IOT_OUTPUTS)
            )
        )
    ]
    return hashlib.sha256(json.dumps(signatures).encode()).hexdigest()


def _strip_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    return re.sub(r"(?m)^\s*(#|//).*$", "", text)


def _ingestion_blocks() -> list[_HclBlock]:
    return _tofu_blocks("ingestion_queues.tf")


def _resources(blocks: list[_HclBlock], resource_type: str) -> dict[str, _HclBlock]:
    return {
        block.labels[1]: block
        for block in blocks
        if block.kind == "resource" and block.labels[0] == resource_type
    }


def _policy_documents(blocks: list[_HclBlock]) -> dict[str, _HclBlock]:
    return {
        block.labels[1]: block
        for block in blocks
        if block.kind == "data" and block.labels[0] == "aws_iam_policy_document"
    }


def _strip_expression_comments(expression: str) -> str:
    """Drop #, // and /* */ comments that sit outside string literals."""
    kept, index = [], 0
    while index < len(expression):
        if expression[index] == '"':
            end = _skip_string(expression, index)
            kept.append(expression[index:end])
            index = end
        elif expression.startswith("/*", index):
            index = expression.index("*/", index) + 2
        elif expression[index] == "#" or expression.startswith("//", index):
            newline = expression.find("\n", index)
            index = len(expression) if newline == -1 else newline
        else:
            kept.append(expression[index])
            index += 1
    return "".join(kept).strip()


def _list_items(expression: str) -> list[str]:
    expression = _strip_expression_comments(expression)
    assert expression.startswith("[") and expression.endswith("]"), expression
    items: list[str] = []
    depth, current = 0, ""
    for char in expression[1:-1]:
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        if char == "," and depth == 0:
            items.append(current.strip())
            current = ""
        else:
            current += char
    if current.strip():
        items.append(current.strip())
    return items


def _unquote(expression: str) -> str:
    assert expression.startswith('"') and expression.endswith('"'), expression
    return expression[1:-1]


def _jsonencode_fields(expression: str) -> dict[str, str]:
    match = re.fullmatch(r"jsonencode\(\{(?P<body>.*)\}\)", expression, re.DOTALL)
    assert match is not None, expression
    attrs, blocks = _parse_hcl_body(match.group("body"))
    assert blocks == []
    return attrs


_RESOURCE_KINDS = {
    f"{INGRESS_QUEUE}.arn": "ingress",
    f"{DLQ_QUEUE}.arn": "dlq",
    "aws_dynamodb_table.domain.arn": "domain",
    "aws_dynamodb_table.audit.arn": "audit",
}


def _assert_plain_document(document: _HclBlock) -> None:
    # No dynamic statements and no source/override documents: every grant must be a literal
    # statement this reader can see.
    assert "count" in document.attrs, document.labels
    assert set(document.attrs) <= {"count", "version", "policy_id"}, document.labels
    assert {block.kind for block in document.blocks} == {"statement"}, document.labels


def _grants(document: _HclBlock) -> set[tuple[str, str, str]]:
    _assert_plain_document(document)
    grants: set[tuple[str, str, str]] = set()
    for statement in document.nested("statement"):
        assert set(statement.attrs) <= {"sid", "effect", "actions", "resources"}, statement.attrs
        assert statement.blocks == []
        assert statement.attrs.get("effect", '"Allow"') == '"Allow"'
        actions = [_unquote(item) for item in _list_items(statement.attrs["actions"])]
        for resource in _list_items(statement.attrs["resources"]):
            assert resource in _RESOURCE_KINDS, f"unexpected resource {resource}"
            for action in actions:
                assert "*" not in action
                grants.add((action, _RESOURCE_KINDS[resource], "Allow"))
    return grants


def _policy_grants(policy: _HclBlock, documents: dict[str, _HclBlock]) -> set[tuple[str, str, str]]:
    match = re.fullmatch(r"data\.aws_iam_policy_document\.(\w+)\[0\]\.json", policy.attrs["policy"])
    assert match is not None, policy.attrs["policy"]
    return _grants(documents[match.group(1)])


def _principal_grants() -> tuple[dict[str, set[tuple[str, str, str]]], set[str]]:
    blocks = _ingestion_blocks()
    documents = _policy_documents(blocks)
    policies = _resources(blocks, "aws_iam_policy")
    by_user: dict[str, set[tuple[str, str, str]]] = {}
    attached: set[str] = set()
    for path in sorted(TOFU_ROOT.glob("*.tf")):
        for block in _parse_hcl_body(path.read_text(encoding="utf-8"))[1]:
            references = " ".join(block.attrs.values())
            if block.kind != "resource" or not any(
                f"aws_iam_policy.{name}" in references for name in policies
            ):
                continue
            assert path.name == "ingestion_queues.tf", path
            assert block.labels[0] == "aws_iam_user_policy_attachment", block.labels
    for attachment in _resources(blocks, "aws_iam_user_policy_attachment").values():
        user = re.fullmatch(r"aws_iam_user\.(\w+)(?:\[0\])?\.name", attachment.attrs["user"])
        policy = re.fullmatch(r"aws_iam_policy\.(\w+)\[0\]\.arn", attachment.attrs["policy_arn"])
        assert user is not None and policy is not None
        attached.add(policy.group(1))
        by_user.setdefault(user.group(1), set()).update(
            _policy_grants(policies[policy.group(1)], documents)
        )
    unattached = set(policies) - attached
    return by_user, unattached


def test_ingestion_queues_tf_count_gate_covers_every_block() -> None:
    blocks = _ingestion_blocks()
    allowed = {
        ("resource", "aws_sqs_queue"),
        ("resource", "aws_sqs_queue_redrive_allow_policy"),
        ("resource", "aws_sqs_queue_policy"),
        ("resource", "aws_iam_user"),
        ("resource", "aws_iam_policy"),
        ("resource", "aws_iam_user_policy_attachment"),
        ("resource", "aws_cloudwatch_metric_alarm"),
        ("resource", "aws_kms_key"),
        ("resource", "aws_sns_topic"),
        ("resource", "aws_sns_topic_policy"),
        ("resource", "aws_sns_topic_subscription"),
        ("data", "aws_iam_policy_document"),
        ("data", "aws_caller_identity"),
    }

    assert blocks
    for block in blocks:
        assert (block.kind, block.labels[0]) in allowed, block.labels
        expected_gate = (
            ALARM_EMAIL_GATE if block.labels[0] == "aws_sns_topic_subscription" else INGESTION_GATE
        )
        assert block.attrs.get("count") == expected_gate, block.labels

    text = _strip_comments(_read("ingestion_queues.tf"))
    gated = {(block.labels[0], block.labels[1]) for block in blocks}
    references = list(re.finditer(r"\b(aws_[a-z0-9_]+)\.(\w+)(\[0\])?", text))
    assert references
    for reference in references:
        if (reference.group(1), reference.group(2)) in gated:
            assert reference.group(3) == "[0]", reference.group(0)

    variables = {
        block.labels[0]: block for block in _tofu_blocks("variables.tf") if block.kind == "variable"
    }
    flag = variables["telemetry_ingress"]
    assert flag.attrs["type"] == "bool"
    assert flag.attrs["default"] == "false"


def test_ingestion_queues_tf_queues_use_sse_and_max_message_size() -> None:
    queues = _resources(_ingestion_blocks(), "aws_sqs_queue")

    assert set(queues) == {"telemetry_ingress", "telemetry_ingress_dlq"}
    for queue in queues.values():
        assert queue.attrs["sqs_managed_sse_enabled"] == "true"
        assert queue.attrs["max_message_size"] == "262144"
        assert "kms_master_key_id" not in queue.attrs


def test_ingestion_queues_tf_retention_visibility_wait_and_redrive_values() -> None:
    queues = _resources(_ingestion_blocks(), "aws_sqs_queue")
    dlq = queues["telemetry_ingress_dlq"]
    ingress = queues["telemetry_ingress"]

    assert dlq.attrs == {
        "count": INGESTION_GATE,
        "name": "var.telemetry_ingress_dlq_name",
        "message_retention_seconds": "1209600",
        "sqs_managed_sse_enabled": "true",
        "max_message_size": "262144",
    }
    redrive = _jsonencode_fields(ingress.attrs.pop("redrive_policy"))
    assert ingress.attrs == {
        "count": INGESTION_GATE,
        "name": "var.telemetry_ingress_queue_name",
        "visibility_timeout_seconds": "60",
        "message_retention_seconds": "345600",
        "receive_wait_time_seconds": "20",
        "sqs_managed_sse_enabled": "true",
        "max_message_size": "262144",
    }
    assert redrive == {
        "deadLetterTargetArn": f"{DLQ_QUEUE}.arn",
        "maxReceiveCount": "8",
    }
    assert int(dlq.attrs["message_retention_seconds"]) > int(
        ingress.attrs["message_retention_seconds"]
    )


def test_ingestion_queues_tf_redrive_allow_policy_is_by_queue() -> None:
    policies = _resources(_ingestion_blocks(), "aws_sqs_queue_redrive_allow_policy")

    assert len(policies) == 1
    (policy,) = policies.values()
    assert policy.attrs["queue_url"] == f"{DLQ_QUEUE}.id"
    fields = _jsonencode_fields(policy.attrs["redrive_allow_policy"])
    assert set(fields) == {"redrivePermission", "sourceQueueArns"}
    assert fields["redrivePermission"] == '"byQueue"'
    assert _list_items(fields["sourceQueueArns"]) == [f"{INGRESS_QUEUE}.arn"]


def test_ingestion_queues_tf_queue_policies_deny_insecure_transport() -> None:
    blocks = _ingestion_blocks()
    documents = _policy_documents(blocks)
    queue_policies = _resources(blocks, "aws_sqs_queue_policy")

    covered: set[str] = set()
    for queue_policy in queue_policies.values():
        queue = re.fullmatch(r"(aws_sqs_queue\.\w+\[0\])\.id", queue_policy.attrs["queue_url"])
        document = re.fullmatch(
            r"data\.aws_iam_policy_document\.(\w+)\[0\]\.json", queue_policy.attrs["policy"]
        )
        assert queue is not None and document is not None
        policy_document = documents[document.group(1)]
        _assert_plain_document(policy_document)
        statements = policy_document.nested("statement")
        assert len(statements) == 1
        (statement,) = statements
        assert set(statement.attrs) <= {"sid", "effect", "actions", "resources"}
        assert {block.kind for block in statement.blocks} == {"principals", "condition"}
        assert statement.attrs["effect"] == '"Deny"'
        assert _list_items(statement.attrs["actions"]) == ['"sqs:*"']
        assert _list_items(statement.attrs["resources"]) == [f"{queue.group(1)}.arn"]
        (principals,) = statement.nested("principals")
        assert principals.attrs["type"] in {'"*"', '"AWS"'}
        assert _list_items(principals.attrs["identifiers"]) == ['"*"']
        (condition,) = statement.nested("condition")
        assert condition.attrs["test"] == '"Bool"'
        assert condition.attrs["variable"] == '"aws:SecureTransport"'
        assert _list_items(condition.attrs["values"]) == ['"false"']
        covered.add(queue.group(1))

    assert covered == {INGRESS_QUEUE, DLQ_QUEUE}
    assert len(queue_policies) == 2


def test_ingestion_queues_tf_iam_actions_per_principal_are_exact() -> None:
    by_user, unattached = _principal_grants()
    users = _resources(_ingestion_blocks(), "aws_iam_user")

    assert set(users) == {"ingress", "telemetry_ingest"}
    for label, name in (("telemetry_ingest", "telemetry-ingest"), ("ingress", "ingress")):
        user = users[label]
        assert user.attrs["name"] == f'"${{var.project_name}}-${{var.environment}}-{name}"'
        assert user.attrs["force_destroy"] == "true"
        assert user.attrs["tags"] == "local.common_tags"

    assert set(by_user) == {"ingress", "telemetry_ingest"}
    assert by_user["ingress"] == {
        ("sqs:SendMessage", "ingress", "Allow"),
        ("dynamodb:GetItem", "domain", "Allow"),
        ("dynamodb:PutItem", "domain", "Allow"),
        ("dynamodb:UpdateItem", "domain", "Allow"),
    }
    assert by_user["telemetry_ingest"] == {
        ("sqs:ReceiveMessage", "ingress", "Allow"),
        ("sqs:DeleteMessage", "ingress", "Allow"),
        ("sqs:ChangeMessageVisibility", "ingress", "Allow"),
        ("sqs:GetQueueAttributes", "ingress", "Allow"),
        ("dynamodb:ConditionCheckItem", "domain", "Allow"),
        ("dynamodb:GetItem", "domain", "Allow"),
        ("dynamodb:Query", "domain", "Allow"),
        ("dynamodb:PutItem", "domain", "Allow"),
        ("dynamodb:UpdateItem", "domain", "Allow"),
    }

    blocks = _ingestion_blocks()
    policies = _resources(blocks, "aws_iam_policy")
    assert len(unattached) == 1
    (operator,) = unattached
    assert _policy_grants(policies[operator], _policy_documents(blocks)) == {
        ("sqs:ReceiveMessage", "dlq", "Allow"),
        ("sqs:DeleteMessage", "dlq", "Allow"),
        ("sqs:ChangeMessageVisibility", "dlq", "Allow"),
        ("sqs:GetQueueAttributes", "dlq", "Allow"),
        ("sqs:SendMessage", "ingress", "Allow"),
        ("dynamodb:Query", "domain", "Allow"),
        ("dynamodb:GetItem", "domain", "Allow"),
        ("dynamodb:UpdateItem", "domain", "Allow"),
    }


def test_ingestion_queues_tf_operator_policy_is_unattached_and_workers_not_widened() -> None:
    _, unattached = _principal_grants()
    (operator,) = unattached

    assert {path.name for path in TOFU_ROOT.glob("*.tf")} == MODULE_TF_FILES
    api_references: list[str] = []
    for path in sorted(TOFU_ROOT.glob("*.tf")):
        if path.name in {"iam_runtime.tf", "outputs.tf"}:
            continue
        for block in _parse_hcl_body(path.read_text(encoding="utf-8"))[1]:
            references = " ".join(block.attrs.values())
            assert f"aws_iam_policy.{operator}" not in references, path
            assert "aws_iam_user.workers" not in references, (path, block.labels)
            if "aws_iam_user.api" in references:
                api_references.append(f"{path.name}:{block.labels[0]}")
    assert api_references == []

    # Nothing telemetry-related may live outside the P3-02 files: no grant to the new user,
    # no inline policy and no ungated alarm smuggled into another module file.
    for path in sorted(TOFU_ROOT.glob("*.tf")):
        if path.name in {
            "ingestion_queues.tf",
            "iot.tf",
            "variables.tf",
            "outputs.tf",
            "delivery.tf",
        }:
            continue
        text = _strip_comments(path.read_text(encoding="utf-8"))
        assert re.search(r"telemetry[_-]ingest|telemetry[_-]ingress", text) is None, path

    ingestion = _strip_comments(_read("ingestion_queues.tf"))
    assert "aws_iam_user.workers" not in ingestion
    for forbidden in (
        '"aws_iam_user_policy"',
        '"aws_iam_group',
        '"aws_iam_role',
        '"aws_iam_access_key"',
        '"aws_iam_user_group_membership"',
        "attachments_exclusive",
    ):
        assert forbidden not in ingestion
    for name, digest in UNCHANGED_FILE_SHA256.items():
        assert hashlib.sha256((TOFU_ROOT / name).read_bytes()).hexdigest() == digest, name
    for name, digest in PRE_P3_BLOCKS_SHA256.items():
        assert _pre_p3_digest(name) == digest, name


def test_ingestion_queues_tf_alarms_cover_age_dlq_and_depth() -> None:
    alarms = _resources(_ingestion_blocks(), "aws_cloudwatch_metric_alarm")

    observed: dict[tuple[str, str], tuple[str, str]] = {}
    for alarm in alarms.values():
        assert alarm.attrs["namespace"] == '"AWS/SQS"'
        assert alarm.attrs["statistic"] in {'"Maximum"', '"Average"'}
        assert alarm.attrs.get("treat_missing_data") != '"breaching"'
        assert re.fullmatch(r"[1-9][0-9]*", alarm.attrs["period"]), alarm.attrs["period"]
        assert int(alarm.attrs["evaluation_periods"]) >= 1
        assert alarm.attrs["alarm_actions"] == (
            f"concat(var.telemetry_ingress_alarm_actions, [{ALARM_TOPIC}.arn])"
        )
        assert (
            alarm.attrs.get("ok_actions", alarm.attrs["alarm_actions"])
            == (alarm.attrs["alarm_actions"])
        )
        assert "insufficient_data_actions" not in alarm.attrs
        assert "extended_statistic" not in alarm.attrs
        assert alarm.blocks == []
        dimensions = re.fullmatch(r"\{\s*QueueName\s*=\s*(\S+)\s*\}", alarm.attrs["dimensions"])
        assert dimensions is not None, alarm.attrs["dimensions"]
        key = (_unquote(alarm.attrs["metric_name"]), dimensions.group(1))
        assert key not in observed
        operator = _unquote(alarm.attrs["comparison_operator"])
        threshold = alarm.attrs["threshold"]
        # Age/depth may fire at or above the threshold; the DLQ alarm must fire on any message,
        # so ">= 1" is the same alarm as "> 0" but ">= 0" (always firing) is not.
        if operator == "GreaterThanOrEqualToThreshold" and threshold == "1":
            operator, threshold = "GreaterThanThreshold", "0"
        elif operator == "GreaterThanOrEqualToThreshold" and threshold != "0":
            operator = "GreaterThanThreshold"
        observed[key] = (operator, threshold)

    assert observed == {
        ("ApproximateAgeOfOldestMessage", f"{INGRESS_QUEUE}.name"): (
            "GreaterThanThreshold",
            "var.telemetry_ingress_age_alarm_threshold_seconds",
        ),
        ("ApproximateNumberOfMessagesVisible", f"{DLQ_QUEUE}.name"): (
            "GreaterThanThreshold",
            "0",
        ),
        ("ApproximateNumberOfMessagesVisible", f"{INGRESS_QUEUE}.name"): (
            "GreaterThanThreshold",
            "var.telemetry_ingress_depth_alarm_threshold",
        ),
    }


def test_ingestion_queues_tf_outputs_and_descriptions() -> None:
    outputs = {
        block.labels[0]: block for block in _tofu_blocks("outputs.tf") if block.kind == "output"
    }

    def null_safe(reference: str, attribute: str) -> set[str]:
        bare = reference.removesuffix("[0]")
        return {
            f"try({reference}.{attribute}, null)",
            f"one({bare}[*].{attribute})",
            f"var.telemetry_ingress ? {reference}.{attribute} : null",
        }

    for name, description, queue in (
        ("telemetry_ingress_queue_url", '"SQS_TELEMETRY_INGRESS_QUEUE_URL"', INGRESS_QUEUE),
        ("telemetry_ingress_dlq_url", '"SQS_TELEMETRY_INGRESS_DLQ_URL"', DLQ_QUEUE),
    ):
        assert set(outputs[name].attrs) == {"description", "value"}, name
        assert outputs[name].attrs["description"] == description, name
        assert outputs[name].attrs["value"] in null_safe(queue, "id"), name
    # Like api_iam_user_name / workers_iam_user_name: access keys are created out of band.
    assert outputs["telemetry_ingest_iam_user_name"].attrs["value"] in null_safe(
        "aws_iam_user.telemetry_ingest[0]", "name"
    )
    assert outputs["ingress_iam_user_name"].attrs["value"] in null_safe(
        "aws_iam_user.ingress[0]", "name"
    )
    assert outputs["telemetry_ingress_alarm_topic_arn"].attrs["value"] in null_safe(
        ALARM_TOPIC, "arn"
    )
    new_outputs = {
        name for name in outputs if name.startswith(("telemetry_ingress", "telemetry_ingest"))
    }
    assert new_outputs == {
        "telemetry_ingress_queue_url",
        "telemetry_ingress_dlq_url",
        "telemetry_ingest_iam_user_name",
        "telemetry_ingress_alarm_topic_arn",
    }


def _statement_principal(statement: _HclBlock) -> tuple[str, list[str]]:
    (principals,) = statement.nested("principals")
    return principals.attrs["type"], _list_items(principals.attrs["identifiers"])


def _source_account_condition(statement: _HclBlock) -> None:
    (condition,) = statement.nested("condition")
    assert condition.attrs["test"] == '"StringEquals"'
    assert condition.attrs["variable"] == '"aws:SourceAccount"'
    assert _list_items(condition.attrs["values"]) == [
        "data.aws_caller_identity.telemetry_ingress_alarms[0].account_id"
    ]


def test_ingestion_queues_tf_alarm_topic_is_encrypted_and_only_cloudwatch_publishes() -> None:
    blocks = _ingestion_blocks()
    documents = _policy_documents(blocks)

    # CloudWatch cannot use the AWS-managed aws/sns key, so the topic has its own rotated key.
    (key,) = _resources(blocks, "aws_kms_key").values()
    assert key.attrs["enable_key_rotation"] == "true"
    assert key.attrs["policy"] == (
        "data.aws_iam_policy_document.telemetry_ingress_alarms_key[0].json"
    )
    (topic,) = _resources(blocks, "aws_sns_topic").values()
    assert topic.attrs["kms_master_key_id"] == "aws_kms_key.telemetry_ingress_alarms[0].arn"
    assert topic.attrs["name"] == (
        '"${var.project_name}-${var.environment}-telemetry-ingress-alarms"'
    )

    key_statements = {
        _unquote(s.attrs["sid"]): s
        for s in documents["telemetry_ingress_alarms_key"].nested("statement")
    }
    assert set(key_statements) == {"AccountAdministration", "CloudWatchAlarmPublish"}
    assert _statement_principal(key_statements["AccountAdministration"]) == (
        '"AWS"',
        ['"arn:aws:iam::${data.aws_caller_identity.telemetry_ingress_alarms[0].account_id}:root"'],
    )
    cloudwatch_key = key_statements["CloudWatchAlarmPublish"]
    assert _statement_principal(cloudwatch_key) == ('"Service"', ['"cloudwatch.amazonaws.com"'])
    assert [_unquote(a) for a in _list_items(cloudwatch_key.attrs["actions"])] == [
        "kms:Decrypt",
        "kms:GenerateDataKey*",
    ]
    _source_account_condition(cloudwatch_key)

    (topic_policy,) = _resources(blocks, "aws_sns_topic_policy").values()
    assert topic_policy.attrs["arn"] == f"{ALARM_TOPIC}.arn"
    assert topic_policy.attrs["policy"] == (
        "data.aws_iam_policy_document.telemetry_ingress_alarms_topic[0].json"
    )
    (publish,) = documents["telemetry_ingress_alarms_topic"].nested("statement")
    assert publish.attrs.get("effect", '"Allow"') == '"Allow"'
    assert _list_items(publish.attrs["actions"]) == ['"sns:Publish"']
    assert _list_items(publish.attrs["resources"]) == [f"{ALARM_TOPIC}.arn"]
    assert _statement_principal(publish) == ('"Service"', ['"cloudwatch.amazonaws.com"'])
    _source_account_condition(publish)

    (subscription,) = _resources(blocks, "aws_sns_topic_subscription").values()
    assert subscription.attrs == {
        "count": ALARM_EMAIL_GATE,
        "topic_arn": f"{ALARM_TOPIC}.arn",
        "protocol": '"email"',
        "endpoint": "var.telemetry_ingress_alarm_email",
    }
    # The real mailbox lives only in the untracked tfvars.
    tfvars = _read("env/cloud.tfvars.example")
    assert re.search(r'^telemetry_ingress_alarm_email\s+=\s+""$', tfvars, re.MULTILINE)


def test_ingestion_queues_tf_variables_declared_and_in_tfvars_example() -> None:
    variables = {
        block.labels[0]: block for block in _tofu_blocks("variables.tf") if block.kind == "variable"
    }
    tfvars = _read("env/cloud.tfvars.example")
    readme = _read("README.md")

    for name, (expected_type, expected_default) in TELEMETRY_VARIABLES.items():
        variable = variables[name]
        assert variable.attrs["type"] == expected_type, name
        assert "description" in variable.attrs, name
        assert "default" in variable.attrs, name
        if expected_default is not None:
            assert variable.attrs["default"] == expected_default, name
        assert re.search(rf"^{name}\s+=\s+\S", tfvars, re.MULTILINE), name
    assert re.search(r"^telemetry_ingress\s+=\s+false$", tfvars, re.MULTILINE)
    assert re.search(r"^telemetry_ingress_alarm_actions\s+=\s+\[\]$", tfvars, re.MULTILINE)
    assert re.search(
        r'^telemetry_ingress_queue_name\s+=\s+"limnopulse-telemetry-ingress"$',
        tfvars,
        re.MULTILINE,
    )
    assert "telemetry_ingress" in readme
    assert "telemetry_ingest" in readme


def test_ingestion_queues_tf_has_no_forbidden_words_or_secrets() -> None:
    ingestion = _read("ingestion_queues.tf")
    forbidden = re.compile("telegraf|mosquitto|mqtt-broker|dynamodb-local", re.IGNORECASE)
    secret = re.compile(
        r"AKIA[0-9A-Z]{16}|aws_secret_access_key|secret_access_key|PRIVATE KEY|"
        r"aws_iam_access_key|aws_secretsmanager_secret_version",
        re.IGNORECASE,
    )

    assert forbidden.search(ingestion) is None
    assert secret.search(ingestion) is None
    assert "telemetry_ingress" not in _read("queues.tf")
    assert "telemetry_ingress" not in _read("iam_runtime.tf")
    assert set(_resources(_tofu_blocks("queues.tf"), "aws_sqs_queue")) == {
        "notification_jobs",
        "notification_jobs_dlq",
        "telegram_notification_jobs",
        "telegram_notification_jobs_dlq",
        "ses_events",
        "ses_events_dlq",
        "ses_events_routing_dlq",
    }


def test_ingestion_queues_tf_hcl_reader_accepts_inline_comments() -> None:
    attrs, blocks = _parse_hcl_body(
        """
        statement { # trailing
          actions = [
            "dynamodb:GetItem", # resolve
            "dynamodb:Query",   // page
            /* block */ "dynamodb:UpdateItem",
          ]
          resources = [aws_dynamodb_table.domain.arn] // table only
          sid = "A#B" # hash inside a string stays
        }
        """
    )

    assert attrs == {}
    (statement,) = blocks
    assert [_unquote(item) for item in _list_items(statement.attrs["actions"])] == [
        "dynamodb:GetItem",
        "dynamodb:Query",
        "dynamodb:UpdateItem",
    ]
    assert _list_items(statement.attrs["resources"]) == ["aws_dynamodb_table.domain.arn"]
    assert statement.attrs["sid"] == '"A#B"'


# --- ADR-020 S6: per-role worker principals, enable variables and alarms -------------------
#
# ops/workers/roles.yaml is the source: every role's iam_principal, enable_variable and alarms,
# and the table's unit_health and standalone_alarms, must be what workers.tf and
# worker_alarms.tf declare. test_iam_runtime_transactions.py checks the principals' grants.

WORKER_ALARM_ACTIONS = "concat(var.worker_alarm_actions, [aws_sns_topic.worker_alarms.arn])"
WORKER_ALARM_TOPIC = "aws_sns_topic.worker_alarms"
# A role's principal (and so its alarms) exists only with the delivery flag it serves.
WORKER_PRINCIPAL_GATES = {
    "email_worker": "var.email_delivery ? 1 : 0",
    "ses_feedback_worker": "var.email_delivery ? 1 : 0",
    "telegram_worker": "var.telegram_delivery ? 1 : 0",
}
WORKER_TOPIC_EMAIL_GATE = 'var.worker_alarm_email != "" ? 1 : 0'


def _worker_roles() -> list[dict[str, Any]]:
    from tests.support.worker_roles import load_roles

    return load_roles()["roles"]


def _worker_principals() -> dict[str, _HclBlock]:
    return {
        block.labels[1]: block
        for block in _tofu_blocks("workers.tf")
        if block.kind == "resource" and block.labels[0] in {"aws_iam_user", "aws_iam_role"}
    }


def _all_blocks() -> list[_HclBlock]:
    return [
        block
        for path in sorted(TOFU_ROOT.glob("*.tf"))
        for block in _parse_hcl_body(path.read_text(encoding="utf-8"))[1]
    ]


def test_worker_enable_variables_are_false_bools_for_every_unit_role() -> None:
    variables = {
        block.labels[0]: block for block in _tofu_blocks("variables.tf") if block.kind == "variable"
    }
    tfvars = _read("env/cloud.tfvars.example")
    units = [role for role in _worker_roles() if role["lifecycle"] in {"continuous", "oneshot"}]

    enable = {role["enable_variable"] for role in units}
    assert enable == {name for name in ADR020_VARIABLES if name.endswith("_enabled")}
    for name in enable:
        assert variables[name].attrs["type"] == "bool", name
        assert variables[name].attrs["default"] == "false", name
        assert "description" in variables[name].attrs, name
        assert re.search(rf"^{name}\s+=\s+false$", tfvars, re.MULTILINE), name
    for name in ADR020_VARIABLES:
        assert name in variables, name
        assert re.search(rf"^{name}\s+=\s+\S", tfvars, re.MULTILINE), name
    assert variables["worker_alarm_actions"].attrs["default"] == "[]"
    assert re.search(r'^worker_alarm_email\s+=\s+""$', tfvars, re.MULTILINE)
    assert variables["limnopulse_admin_trusted_principal_arns"].attrs["default"] == "[]"
    assert re.search(r"^limnopulse_admin_trusted_principal_arns\s+=\s+\[\]$", tfvars, re.MULTILINE)


def test_worker_principals_are_one_per_go_role_and_gated_with_their_channel() -> None:
    principals = _worker_principals()
    go_roles = [role for role in _worker_roles() if role["entrypoint"].startswith("cmd/")]

    assert set(principals) == {role["iam_principal"] for role in go_roles}
    for role in go_roles:
        principal = principals[role["iam_principal"]]
        # The operator CLI has a role it assumes for one run; every unit has a user.
        kind = "aws_iam_role" if role["lifecycle"] == "cli" else "aws_iam_user"
        assert principal.labels[0] == kind, role["name"]
        assert (
            principal.attrs["name"]
            == f'"${{var.project_name}}-${{var.environment}}-{role["name"]}"'
        )
        assert principal.attrs["tags"] == "local.common_tags"
        assert principal.attrs.get("count") == WORKER_PRINCIPAL_GATES.get(role["iam_principal"])
        assert "permissions_boundary" not in principal.attrs
        if kind == "aws_iam_user":
            assert principal.attrs["force_destroy"] == "true", role["name"]


def test_the_admin_role_trusts_only_this_account() -> None:
    blocks = _tofu_blocks("workers.tf")
    (admin,) = _resources(blocks, "aws_iam_role").values()
    assert admin.attrs["assume_role_policy"] == (
        "data.aws_iam_policy_document.limnopulse_admin_trust.json"
    )
    assert int(admin.attrs["max_session_duration"]) <= 3600
    (statement,) = _policy_documents(blocks)["limnopulse_admin_trust"].nested("statement")
    assert set(statement.attrs) == {"sid", "effect", "actions"}
    assert statement.attrs["effect"] == '"Allow"'
    assert _list_items(statement.attrs["actions"]) == ['"sts:AssumeRole"']
    assert [block.kind for block in statement.blocks] == ["principals", "condition"]
    assert _statement_principal(statement) == (
        '"AWS"',
        ['"arn:aws:iam::${data.aws_caller_identity.workers.account_id}:root"'],
    )
    # aws:PrincipalArn narrows the account to the operators' list; unset, it allows exactly
    # what the root trust allows.
    (condition,) = statement.nested("condition")
    assert condition.attrs == {
        "test": '"ArnLike"',
        "variable": '"aws:PrincipalArn"',
        "values": "local.limnopulse_admin_trusted_principal_arns",
    }
    (local,) = [block for block in blocks if block.kind == "locals"]
    assert re.sub(r"\s+", " ", local.attrs["limnopulse_admin_trusted_principal_arns"]) == (
        "( length(var.limnopulse_admin_trusted_principal_arns) > 0"
        " ? var.limnopulse_admin_trusted_principal_arns"
        ' : ["arn:aws:iam::${data.aws_caller_identity.workers.account_id}:*"] )'
    )


def test_no_access_key_is_managed_and_the_shared_workers_user_is_deprecated() -> None:
    # Keys are created out of band (README.md, "Worker roles"); none ever reaches the state.
    for block in _all_blocks():
        assert block.labels[:1] != ("aws_iam_access_key",), block.labels
        assert not any(re.search(r"aws_iam_access_key|\.secret\b", v) for v in block.attrs.values())
    iam_runtime = _read("iam_runtime.tf")
    assert re.search(
        r'^# DEPRECATED \(ADR-020\)\..*\n(?:#.*\n)*resource "aws_iam_user" "workers" \{',
        iam_runtime,
        re.MULTILINE,
    )
    readme = _read("README.md")
    assert "aws_iam_user.workers" in readme


def _unit_health_attrs(alarm: _HclBlock, role: dict[str, Any], health: dict[str, Any]) -> None:
    attrs = alarm.attrs
    assert attrs["namespace"] == f'"{health["namespace"]}"'
    assert attrs["metric_name"] == f'"{health["metric"]}"'
    assert re.fullmatch(
        rf'\{{\s*{health["dimension"]}\s*=\s*"{role["name"]}"\s*\}}', attrs["dimensions"]
    )
    assert attrs["treat_missing_data"] == f'"{health["treat_missing_data"]}"' == '"breaching"'
    # The monitor publishes UnitHealthy with no unit; an alarm unit would match no datapoint.
    assert "unit" not in attrs
    assert attrs["statistic"] == '"Maximum"'
    assert (attrs["comparison_operator"], attrs["threshold"]) == ('"LessThanThreshold"', "1")
    period = int(attrs["period"])
    evaluations = int(attrs["evaluation_periods"])
    datapoints = int(attrs["datapoints_to_alarm"])
    # M of N: one bad period never fires (the monitor publishes 0 for short spells by design),
    # and one missing period inside the window is tolerated (timer jitter).
    assert period >= 60 and period % 60 == 0
    assert 2 <= datapoints < evaluations


def _queue_alarm_attrs(
    alarm: _HclBlock, kind: str, queue: str, queues: dict[str, _HclBlock]
) -> None:
    attrs = alarm.attrs
    reference = f"aws_sqs_queue.{queue}{'[0]' if 'count' in queues[queue].attrs else ''}"
    if kind == "queue-dlq":
        redrive = _jsonencode_fields(queues[queue].attrs["redrive_policy"])
        dlq = re.fullmatch(r"aws_sqs_queue\.(\w+)(\[0\])?\.arn", redrive["deadLetterTargetArn"])
        assert dlq is not None
        reference = f"aws_sqs_queue.{dlq.group(1)}{dlq.group(2) or ''}"
    metric, threshold = {
        "queue-age": (
            "ApproximateAgeOfOldestMessage",
            "var.worker_queue_age_alarm_threshold_seconds",
        ),
        "queue-depth": (
            "ApproximateNumberOfMessagesVisible",
            "var.worker_queue_depth_alarm_threshold",
        ),
        "queue-dlq": ("ApproximateNumberOfMessagesVisible", "0"),
    }[kind]
    assert attrs["namespace"] == '"AWS/SQS"'
    assert attrs["metric_name"] == f'"{metric}"'
    assert re.fullmatch(
        rf"\{{\s*QueueName\s*=\s*{re.escape(reference)}\.name\s*\}}", attrs["dimensions"]
    )
    assert (attrs["comparison_operator"], attrs["threshold"]) == (
        '"GreaterThanThreshold"',
        threshold,
    )
    assert attrs["statistic"] == '"Maximum"'
    assert attrs["treat_missing_data"] == '"notBreaching"'
    assert int(attrs["evaluation_periods"]) >= 1


def test_worker_alarms_are_exactly_the_role_table_alarms() -> None:
    from tests.support.worker_roles import load_roles

    table = load_roles()
    alarms = _resources(_tofu_blocks("worker_alarms.tf"), "aws_cloudwatch_metric_alarm")
    principals = _worker_principals()
    queues = _resources(_all_blocks(), "aws_sqs_queue")

    expected: set[str] = set()
    for role in table["roles"]:
        if role["lifecycle"] == "python":
            continue  # the ingest worker's queue alarms live in ingestion_queues.tf
        gate = principals[role["iam_principal"]].attrs.get("count")
        consumed = [queue["queue"] for queue in role["queues"] if queue["access"] == "consume"]
        for kind in role["alarms"]:
            label = f"{role['iam_principal']}_{kind.replace('-', '_')}"
            expected.add(label)
            alarm = alarms[label]
            assert alarm.attrs.get("count") == gate, label
            assert alarm.attrs["alarm_name"] == (
                f'"${{var.project_name}}-${{var.environment}}-{role["name"]}-{kind}"'
            )
            assert alarm.attrs["actions_enabled"] == f"var.{role['enable_variable']}", label
            assert alarm.attrs["alarm_actions"] == WORKER_ALARM_ACTIONS, label
            assert alarm.attrs["ok_actions"] == WORKER_ALARM_ACTIONS, label
            assert "insufficient_data_actions" not in alarm.attrs, label
            assert "extended_statistic" not in alarm.attrs, label
            assert alarm.blocks == [], label
            if kind == "unit-health":
                _unit_health_attrs(alarm, role, table["unit_health"])
            else:
                (queue,) = consumed
                assert queues[queue].attrs.get("count") in {None, gate}, label
                _queue_alarm_attrs(alarm, kind, queue, queues)
    for standalone in table["standalone_alarms"]:
        label = standalone["name"].replace("-", "_")
        expected.add(label)
        alarm = alarms[label]
        # It belongs to no role: its gate is the routing's, and it always acts.
        assert alarm.attrs.get("count") == f"var.{standalone['gate_variable']} ? 1 : 0"
        assert "actions_enabled" not in alarm.attrs
        assert alarm.attrs["alarm_actions"] == WORKER_ALARM_ACTIONS
        queue = standalone["queue"]
        assert re.fullmatch(
            rf"\{{\s*QueueName\s*=\s*aws_sqs_queue\.{queue}\[0\]\.name\s*\}}",
            alarm.attrs["dimensions"],
        )
        assert alarm.attrs["metric_name"] == '"ApproximateNumberOfMessagesVisible"'
        assert (alarm.attrs["comparison_operator"], alarm.attrs["threshold"]) == (
            '"GreaterThanThreshold"',
            "0",
        )
    assert set(alarms) == expected


def test_worker_alarm_topic_is_encrypted_and_only_cloudwatch_publishes() -> None:
    blocks = _tofu_blocks("worker_alarms.tf")
    documents = _policy_documents(blocks)
    account = "data.aws_caller_identity.workers.account_id"

    (key,) = _resources(blocks, "aws_kms_key").values()
    assert key.attrs["enable_key_rotation"] == "true"
    assert key.attrs["policy"] == "data.aws_iam_policy_document.worker_alarms_key.json"
    (topic,) = _resources(blocks, "aws_sns_topic").values()
    assert topic.attrs["kms_master_key_id"] == "aws_kms_key.worker_alarms.arn"
    assert topic.attrs["name"] == '"${var.project_name}-${var.environment}-worker-alarms"'

    statements = {
        _unquote(s.attrs["sid"]): s for s in documents["worker_alarms_key"].nested("statement")
    }
    assert set(statements) == {"AccountAdministration", "CloudWatchAlarmPublish"}
    assert _statement_principal(statements["AccountAdministration"]) == (
        '"AWS"',
        [f'"arn:aws:iam::${{{account}}}:root"'],
    )
    publish_key = statements["CloudWatchAlarmPublish"]
    assert _statement_principal(publish_key) == ('"Service"', ['"cloudwatch.amazonaws.com"'])
    assert [_unquote(a) for a in _list_items(publish_key.attrs["actions"])] == [
        "kms:Decrypt",
        "kms:GenerateDataKey*",
    ]
    for statement in (publish_key, *documents["worker_alarms_topic"].nested("statement")):
        (condition,) = statement.nested("condition")
        assert (condition.attrs["test"], condition.attrs["variable"]) == (
            '"StringEquals"',
            '"aws:SourceAccount"',
        )
        assert _list_items(condition.attrs["values"]) == [account]

    (topic_policy,) = _resources(blocks, "aws_sns_topic_policy").values()
    assert topic_policy.attrs["arn"] == f"{WORKER_ALARM_TOPIC}.arn"
    (publish,) = documents["worker_alarms_topic"].nested("statement")
    assert _list_items(publish.attrs["actions"]) == ['"sns:Publish"']
    assert _list_items(publish.attrs["resources"]) == [f"{WORKER_ALARM_TOPIC}.arn"]
    assert _statement_principal(publish) == ('"Service"', ['"cloudwatch.amazonaws.com"'])

    (subscription,) = _resources(blocks, "aws_sns_topic_subscription").values()
    assert subscription.attrs == {
        "count": WORKER_TOPIC_EMAIL_GATE,
        "topic_arn": f"{WORKER_ALARM_TOPIC}.arn",
        "protocol": '"email"',
        "endpoint": "var.worker_alarm_email",
    }


def test_an_enabled_role_needs_its_delivery_flag() -> None:
    # A gated role's alarms do not exist without its flag, so the check sits on the topic.
    (topic,) = _resources(_tofu_blocks("worker_alarms.tf"), "aws_sns_topic").values()
    (lifecycle,) = topic.nested("lifecycle")
    conditions = {block.attrs["condition"] for block in lifecycle.nested("precondition")}
    expected = set()
    for role in _worker_roles():
        gate = WORKER_PRINCIPAL_GATES.get(role["iam_principal"])
        if gate is not None:
            flag = re.fullmatch(r"(var\.\w+) \? 1 : 0", gate).group(1)
            expected.add(f"!var.{role['enable_variable']} || {flag}")
    assert conditions == expected


def test_worker_outputs_name_principals_and_never_a_secret() -> None:
    outputs = {
        block.labels[0]: block for block in _tofu_blocks("outputs.tf") if block.kind == "output"
    }
    for role in _worker_roles():
        principal = role["iam_principal"]
        if not role["entrypoint"].startswith("cmd/"):
            continue
        if role["lifecycle"] == "cli":
            assert (
                outputs[f"{principal}_role_arn"].attrs["value"] == f"aws_iam_role.{principal}.arn"
            )
            continue
        value = outputs[f"{principal}_iam_user_name"].attrs["value"]
        if principal in WORKER_PRINCIPAL_GATES:
            assert value == f"try(aws_iam_user.{principal}[0].name, null)", principal
        else:
            assert value == f"aws_iam_user.{principal}.name", principal
    assert outputs["worker_alarm_topic_arn"].attrs["value"] == f"{WORKER_ALARM_TOPIC}.arn"
    assert {name for name in outputs if name in ADR020_OUTPUTS} == ADR020_OUTPUTS


IOT_GATE = "var.aws_iot ? 1 : 0"
IOT_VARIABLES = frozenset({"aws_iot"})
IOT_ACCOUNT = "local.iot_account_id"
IOT_RULE_ROLE = "aws_iam_role.iot_rules[0].arn"
IOT_WORK_QUEUES = ("provisioning_commands", "device_connection_events")
IOT_QUEUE_SENDERS = {
    "provisioning_commands": "aws_iam_user.api.arn",
    "device_connection_events": IOT_RULE_ROLE,
    "iot_rule_errors": IOT_RULE_ROLE,
}
IOT_OUTPUTS = {
    "provisioning_commands_queue_url": (
        '"PROVISIONING_COMMANDS_QUEUE_URL"',
        "try(aws_sqs_queue.provisioning_commands[0].url, null)",
    ),
    "provisioning_commands_dlq_url": (
        None,
        "try(aws_sqs_queue.provisioning_commands_dlq[0].url, null)",
    ),
    "device_connection_events_queue_url": (
        '"DEVICE_CONNECTION_EVENTS_QUEUE_URL"',
        "try(aws_sqs_queue.device_connection_events[0].url, null)",
    ),
    "device_connection_events_dlq_url": (
        None,
        "try(aws_sqs_queue.device_connection_events_dlq[0].url, null)",
    ),
    "iot_rule_errors_queue_url": (None, "try(aws_sqs_queue.iot_rule_errors[0].url, null)"),
    "aws_iot_provisioning_iam_user_name": (
        None,
        "try(aws_iam_user.aws_iot_provisioning[0].name, null)",
    ),
    "aws_iot_device_policy_name": (None, "try(aws_iot_policy.device[0].name, null)"),
    "aws_account_id": ('"AWS_ACCOUNT_ID"', "try(data.aws_caller_identity.iot[0].account_id, null)"),
}
IOT_LOCALS = {
    "iot_account_id": 'try(data.aws_caller_identity.iot[0].account_id, "")',
    "iot_arn_prefix": '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}"',
    "iot_telemetry_rule_name": '"lp_${var.environment}_telemetry"',
    "iot_presence_rule_name": '"lp_${var.environment}_presence"',
    "iot_thing_arn": '"${local.iot_arn_prefix}:thing/lp-${var.environment}-di_*"',
    "iot_certificate_arn": '"${local.iot_arn_prefix}:cert/*"',
}
IOT_WORKER_ALLOW = {
    "ManageTheEnvironmentThings": (
        ["iot:CreateThing", "iot:DeleteThing", "iot:ListThingPrincipals"],
        ["local.iot_thing_arn"],
        None,
    ),
    "CallsWithoutAResourceType": (
        ["iot:CreateCertificateFromCsr", "iot:ListAttachedPolicies", "iot:ListThings"],
        ['"*"'],
        None,
    ),
    "ManageTheDeviceCertificates": (
        [
            "iot:AttachPolicy",
            "iot:DeleteCertificate",
            "iot:DetachPolicy",
            "iot:ListPrincipalThings",
            "iot:UpdateCertificate",
        ],
        ["local.iot_certificate_arn"],
        None,
    ),
    "BindCertificatesToEnvironmentThings": (
        ["iot:AttachThingPrincipal", "iot:DetachThingPrincipal"],
        ["local.iot_certificate_arn"],
        ('"ArnLike"', '"iot:thingArn"', ["local.iot_thing_arn"]),
    ),
    "ConsumeTheProvisioningQueues": (
        [
            "sqs:ChangeMessageVisibility",
            "sqs:DeleteMessage",
            "sqs:ReceiveMessage",
        ],
        [
            "aws_sqs_queue.provisioning_commands[0].arn",
            "aws_sqs_queue.device_connection_events[0].arn",
        ],
        None,
    ),
    "DomainTableItems": (
        [
            "dynamodb:ConditionCheckItem",
            "dynamodb:DeleteItem",
            "dynamodb:GetItem",
            "dynamodb:PutItem",
            "dynamodb:Query",
            "dynamodb:UpdateItem",
        ],
        ["aws_dynamodb_table.domain.arn"],
        None,
    ),
    "AuditTablePutOnly": (["dynamodb:PutItem"], ["aws_dynamodb_table.audit.arn"], None),
}
IOT_WORKER_DENY = {
    "NeverMintKeysPoliciesOrThingUpdates": (
        [
            "iot:AttachPrincipalPolicy",
            "iot:CreateKeysAndCertificate",
            "iot:CreatePolicy",
            "iot:CreatePolicyVersion",
            "iot:SetDefaultPolicyVersion",
            "iot:UpdateThing",
        ],
        ['"*"'],
        None,
    ),
    "NeverAttachPoliciesToThingGroups": (
        ["iot:AttachPolicy"],
        ['"${local.iot_arn_prefix}:thinggroup/*"'],
        None,
    ),
}
AUDIT_ITEM_MUTATIONS = [
    "dynamodb:BatchWriteItem",
    "dynamodb:DeleteItem",
    "dynamodb:PartiQLDelete",
    "dynamodb:PartiQLUpdate",
    "dynamodb:UpdateItem",
]
IOT_QUEUE_ALARMS = {
    "age": "queue-age",
    "depth": "queue-depth",
    "dlq": "queue-dlq",
}


def _iot_blocks() -> list[_HclBlock]:
    return _tofu_blocks("iot.tf")


def _statement_shape(
    statement: _HclBlock,
) -> tuple[list[str], list[str], tuple[str, str, list[str]] | None]:
    assert set(statement.attrs) <= {"sid", "effect", "actions", "resources"}, statement.attrs
    actions = [_unquote(item) for item in _list_items(statement.attrs["actions"])]
    resources = _list_items(statement.attrs["resources"])
    conditions = statement.nested("condition")
    assert [block.kind for block in statement.blocks] == ["condition"] * len(conditions)
    if not conditions:
        return actions, resources, None
    (condition,) = conditions
    return (
        actions,
        resources,
        (
            condition.attrs["test"],
            condition.attrs["variable"],
            _list_items(condition.attrs["values"]),
        ),
    )


def _document_statements(
    document: _HclBlock, effect: str
) -> dict[str, tuple[list[str], list[str], tuple[str, str, list[str]] | None]]:
    assert document.attrs == {"count": IOT_GATE}, document.labels
    statements = {}
    for statement in document.nested("statement"):
        assert statement.attrs["effect"] == f'"{effect}"', document.labels
        statements[_unquote(statement.attrs["sid"])] = _statement_shape(statement)
    return statements


def _attached_document(
    blocks: list[_HclBlock], attachment: _HclBlock, key: str, principal: str
) -> _HclBlock:
    assert attachment.attrs["count"] == IOT_GATE
    assert attachment.attrs[key] == principal, attachment.labels
    policy = re.fullmatch(r"aws_iam_policy\.(\w+)\[0\]\.arn", attachment.attrs["policy_arn"])
    assert policy is not None, attachment.labels
    policy_block = _resources(blocks, "aws_iam_policy")[policy.group(1)]
    assert policy_block.attrs["count"] == IOT_GATE
    assert policy_block.attrs["tags"] == "local.common_tags"
    document = re.fullmatch(
        r"data\.aws_iam_policy_document\.(\w+)\[0\]\.json", policy_block.attrs["policy"]
    )
    assert document is not None, policy.group(1)
    return _policy_documents(blocks)[document.group(1)]


def _role_documents(role: str) -> tuple[_HclBlock, list[_HclBlock]]:
    blocks = _iot_blocks()
    role_block = _resources(blocks, "aws_iam_role")[role]
    trust = re.fullmatch(
        r"data\.aws_iam_policy_document\.(\w+)\[0\]\.json", role_block.attrs["assume_role_policy"]
    )
    assert trust is not None
    attachments = [
        attachment
        for attachment in _resources(blocks, "aws_iam_role_policy_attachment").values()
        if attachment.attrs["role"] == f"aws_iam_role.{role}[0].name"
    ]
    assert attachments, role
    documents = [
        _attached_document(blocks, attachment, "role", f"aws_iam_role.{role}[0].name")
        for attachment in attachments
    ]
    return _policy_documents(blocks)[trust.group(1)], documents


def _iot_trust(document: _HclBlock, source_arns: list[str]) -> None:
    assert document.attrs == {"count": IOT_GATE}
    (statement,) = document.nested("statement")
    assert statement.attrs["effect"] == '"Allow"'
    assert _list_items(statement.attrs["actions"]) == ['"sts:AssumeRole"']
    assert _statement_principal(statement) == ('"Service"', ['"iot.amazonaws.com"'])
    conditions = {
        _unquote(block.attrs["variable"]): (block.attrs["test"], _list_items(block.attrs["values"]))
        for block in statement.nested("condition")
    }
    assert conditions == {
        "aws:SourceAccount": ('"StringEquals"', [IOT_ACCOUNT]),
        "aws:SourceArn": ('"ArnLike"', source_arns),
    }


def test_iot_tf_gates_every_block_on_aws_iot() -> None:
    blocks = _iot_blocks()
    kinds = {block.kind for block in blocks}
    assert kinds == {"data", "locals", "resource"}
    for block in blocks:
        if block.kind == "locals":
            continue
        assert block.attrs.get("count") == IOT_GATE, block.labels
        assert "for_each" not in block.attrs, block.labels
    variables = {
        block.labels[0]: block for block in _tofu_blocks("variables.tf") if block.kind == "variable"
    }
    assert variables["aws_iot"].attrs["type"] == "bool"
    assert variables["aws_iot"].attrs["default"] == "false"
    assert "description" in variables["aws_iot"].attrs
    assert re.search(r"^aws_iot\s+=\s+false$", _read("env/cloud.tfvars.example"), re.MULTILINE)


def test_every_aws_iot_dependent_block_outside_iot_tf_is_gated_too() -> None:
    gated = {
        ("iam_runtime.tf", "aws_iam_user_policy_attachment", "api_provisioning_commands"),
        ("worker_alarms.tf", "aws_cloudwatch_metric_alarm", "iot_rule_errors"),
    }
    seen = set()
    for path in sorted(TOFU_ROOT.glob("*.tf")):
        if path.name in {"iot.tf", "outputs.tf", "variables.tf"}:
            continue
        for block in _parse_hcl_body(path.read_text(encoding="utf-8"))[1]:
            if "var.aws_iot" in " ".join(block.attrs.values()):
                assert block.attrs.get("count") == IOT_GATE, (path.name, block.labels)
                seen.add((path.name, *block.labels))
    assert seen == gated


def test_iot_locals_name_the_rules_things_and_certificates_of_this_environment() -> None:
    (local,) = [block for block in _iot_blocks() if block.kind == "locals"]
    assert local.attrs == IOT_LOCALS


def test_the_environment_name_is_validated_with_the_provider_identity_pattern() -> None:
    from limnopulse_core.services.provider_identity_naming import ENVIRONMENT_NAME_PATTERN

    (environment,) = [
        block
        for block in _tofu_blocks("variables.tf")
        if block.kind == "variable" and block.labels == ("environment",)
    ]
    (validation,) = environment.nested("validation")
    assert validation.attrs["condition"] == (
        f'can(regex("{ENVIRONMENT_NAME_PATTERN}", var.environment))'
    )
    assert "error_message" in validation.attrs


def test_the_telemetry_rule_sends_the_provider_ingress_envelope_to_the_ingress_queue() -> None:
    from limnopulse_core.adapters.aws_iot_naming import TELEMETRY_RULE_SQL

    rule = _resources(_iot_blocks(), "aws_iot_topic_rule")["telemetry"]
    assert rule.attrs["name"] == "local.iot_telemetry_rule_name"
    assert _unquote(rule.attrs["sql"]) == TELEMETRY_RULE_SQL
    assert rule.attrs["sql_version"] == '"2016-03-23"'
    assert rule.attrs["enabled"] == "true"
    assert rule.attrs["tags"] == "local.common_tags"
    assert [block.kind for block in rule.blocks] == ["sqs", "error_action", "lifecycle"]
    (action,) = rule.nested("sqs")
    assert action.attrs == {
        "queue_url": "aws_sqs_queue.telemetry_ingress[0].url",
        "role_arn": IOT_RULE_ROLE,
        "use_base64": "false",
    }
    (lifecycle,) = rule.nested("lifecycle")
    (precondition,) = lifecycle.nested("precondition")
    assert precondition.attrs["condition"] == "var.telemetry_ingress"


def test_the_presence_rule_sends_connection_events_of_this_environment_only() -> None:
    from limnopulse_core.adapters.aws_iot_naming import presence_rule_sql

    rule = _resources(_iot_blocks(), "aws_iot_topic_rule")["presence"]
    assert rule.attrs["name"] == "local.iot_presence_rule_name"
    sql = _unquote(rule.attrs["sql"])
    assert sql.count("${var.environment}") == 1
    assert sql.replace("${var.environment}", "cloud") == presence_rule_sql("cloud")
    assert rule.attrs["sql_version"] == '"2016-03-23"'
    assert rule.attrs["enabled"] == "true"
    assert [block.kind for block in rule.blocks] == ["sqs", "error_action"]
    (action,) = rule.nested("sqs")
    assert action.attrs == {
        "queue_url": "aws_sqs_queue.device_connection_events[0].url",
        "role_arn": IOT_RULE_ROLE,
        "use_base64": "false",
    }


def test_both_rules_send_failures_to_the_dedicated_rule_errors_queue() -> None:
    rules = _resources(_iot_blocks(), "aws_iot_topic_rule")
    assert set(rules) == {"telemetry", "presence"}
    for rule in rules.values():
        assert rule.attrs["count"] == IOT_GATE
        (error,) = rule.nested("error_action")
        assert [block.kind for block in error.blocks] == ["sqs"]
        assert error.attrs == {}
        (action,) = error.nested("sqs")
        assert action.attrs == {
            "queue_url": "aws_sqs_queue.iot_rule_errors[0].url",
            "role_arn": IOT_RULE_ROLE,
            "use_base64": "false",
        }


def test_the_rule_role_trusts_only_these_rules_and_only_sends_to_their_queues() -> None:
    trust, documents = _role_documents("iot_rules")
    _iot_trust(
        trust,
        [
            '"${local.iot_arn_prefix}:rule/${local.iot_telemetry_rule_name}"',
            '"${local.iot_arn_prefix}:rule/${local.iot_presence_rule_name}"',
        ],
    )
    (document,) = documents
    assert _document_statements(document, "Allow") == {
        "SendToTheRuleQueues": (
            ["sqs:SendMessage"],
            [
                "aws_sqs_queue.telemetry_ingress[0].arn",
                "aws_sqs_queue.device_connection_events[0].arn",
                "aws_sqs_queue.iot_rule_errors[0].arn",
            ],
            None,
        )
    }
    role = _resources(_iot_blocks(), "aws_iam_role")["iot_rules"]
    assert role.attrs["name"] == '"${var.project_name}-${var.environment}-iot-rules"'
    assert "kms:" not in _strip_comments(_read("iot.tf"))


def test_iot_logging_writes_warnings_through_its_own_role() -> None:
    blocks = _iot_blocks()
    (options,) = _resources(blocks, "aws_iot_logging_options").values()
    assert options.attrs["default_log_level"] == '"WARN"'
    assert options.attrs["role_arn"] == "aws_iam_role.iot_logging[0].arn"
    assert options.attrs["disable_all_logs"] == "false"
    assert _list_items(options.attrs["depends_on"]) == [
        "aws_iam_role_policy_attachment.iot_logging"
    ]
    trust, documents = _role_documents("iot_logging")
    _iot_trust(trust, ['"${local.iot_arn_prefix}:*"'])
    (document,) = documents
    group = '"arn:aws:logs:${var.aws_region}:${local.iot_account_id}:log-group:AWSIotLogsV2'
    assert _document_statements(document, "Allow") == {
        "ManageTheIotLogGroup": (
            ["logs:CreateLogGroup", "logs:PutMetricFilter", "logs:PutRetentionPolicy"],
            [f'{group}"'],
            None,
        ),
        "WriteTheIotLogStreams": (
            ["logs:CreateLogStream", "logs:PutLogEvents"],
            [f'{group}:log-stream:*"'],
            None,
        ),
    }
    roles = _resources(blocks, "aws_iam_role")
    assert set(roles) == {"iot_rules", "iot_logging"}
    for role in roles.values():
        assert role.attrs["tags"] == "local.common_tags"
        assert "permissions_boundary" not in role.attrs


def test_iot_work_queues_use_sse_bounded_retention_and_a_dead_letter_queue() -> None:
    blocks = _iot_blocks()
    queues = _resources(blocks, "aws_sqs_queue")
    allow = _resources(blocks, "aws_sqs_queue_redrive_allow_policy")
    assert set(queues) == {
        "provisioning_commands",
        "provisioning_commands_dlq",
        "device_connection_events",
        "device_connection_events_dlq",
        "iot_rule_errors",
    }
    assert set(allow) == {f"{queue}_dlq" for queue in IOT_WORK_QUEUES}
    for queue in IOT_WORK_QUEUES:
        dashed = queue.replace("_", "-")
        main, dlq = queues[queue], queues[f"{queue}_dlq"]
        assert main.attrs["name"] == f'"${{var.project_name}}-${{var.environment}}-{dashed}"'
        assert dlq.attrs["name"] == f'"${{var.project_name}}-${{var.environment}}-{dashed}-dlq"'
        assert main.attrs["visibility_timeout_seconds"] == "120"
        assert main.attrs["message_retention_seconds"] == "345600"
        assert main.attrs["receive_wait_time_seconds"] == "20"
        assert main.attrs["max_message_size"] == "262144"
        assert dlq.attrs["message_retention_seconds"] == "1209600"
        for block in (main, dlq):
            assert block.attrs["sqs_managed_sse_enabled"] == "true"
            assert "kms_master_key_id" not in block.attrs
            assert block.attrs["tags"] == "local.common_tags"
        assert _jsonencode_fields(main.attrs["redrive_policy"]) == {
            "deadLetterTargetArn": f"aws_sqs_queue.{queue}_dlq[0].arn",
            "maxReceiveCount": "8",
        }
        assert allow[f"{queue}_dlq"].attrs["queue_url"] == f"aws_sqs_queue.{queue}_dlq[0].id"
        assert _jsonencode_fields(allow[f"{queue}_dlq"].attrs["redrive_allow_policy"]) == {
            "redrivePermission": '"byQueue"',
            "sourceQueueArns": f"[aws_sqs_queue.{queue}[0].arn]",
        }


def test_the_rule_errors_queue_is_never_a_dead_letter_queue_or_redriven() -> None:
    errors = _resources(_iot_blocks(), "aws_sqs_queue")["iot_rule_errors"]
    assert errors.attrs["name"] == '"${var.project_name}-${var.environment}-iot-rule-errors"'
    assert errors.attrs["message_retention_seconds"] == "1209600"
    assert errors.attrs["sqs_managed_sse_enabled"] == "true"
    assert "redrive_policy" not in errors.attrs
    assert _jsonencode_fields(errors.attrs["redrive_allow_policy"]) == {
        "redrivePermission": '"denyAll"'
    }
    for block in _all_blocks():
        if "redrive_policy" in block.attrs:
            assert "iot_rule_errors" not in block.attrs["redrive_policy"], block.labels
        assert "sqs:StartMessageMoveTask" not in " ".join(block.attrs.values()), block.labels


def test_iot_queue_policies_deny_insecure_transport_and_every_other_sender() -> None:
    blocks = _iot_blocks()
    documents = _policy_documents(blocks)
    queue_policies = _resources(blocks, "aws_sqs_queue_policy")
    expected_queues = {*IOT_QUEUE_SENDERS, *(f"{queue}_dlq" for queue in IOT_WORK_QUEUES)}
    assert set(queue_policies) == expected_queues
    for queue, queue_policy in queue_policies.items():
        assert queue_policy.attrs["count"] == IOT_GATE
        assert queue_policy.attrs["queue_url"] == f"aws_sqs_queue.{queue}[0].id"
        document = re.fullmatch(
            r"data\.aws_iam_policy_document\.(\w+)\[0\]\.json", queue_policy.attrs["policy"]
        )
        assert document is not None
        policy_document = documents[document.group(1)]
        assert policy_document.attrs == {"count": IOT_GATE}
        statements = {
            _unquote(statement.attrs["sid"]): statement
            for statement in policy_document.nested("statement")
        }
        expected_sids = {"DenyInsecureTransport"}
        if queue in IOT_QUEUE_SENDERS:
            expected_sids.add("DenyEveryOtherSender")
        assert set(statements) == expected_sids, queue
        arn = [f"aws_sqs_queue.{queue}[0].arn"]
        transport = statements["DenyInsecureTransport"]
        assert transport.attrs["effect"] == '"Deny"'
        assert _list_items(transport.attrs["actions"]) == ['"sqs:*"']
        assert _list_items(transport.attrs["resources"]) == arn
        assert _statement_principal(transport) == ('"*"', ['"*"'])
        (condition,) = transport.nested("condition")
        assert (condition.attrs["test"], condition.attrs["variable"]) == (
            '"Bool"',
            '"aws:SecureTransport"',
        )
        assert _list_items(condition.attrs["values"]) == ['"false"']
        if queue not in IOT_QUEUE_SENDERS:
            continue
        sender = statements["DenyEveryOtherSender"]
        assert sender.attrs["effect"] == '"Deny"'
        assert _list_items(sender.attrs["actions"]) == ['"sqs:SendMessage"']
        assert _list_items(sender.attrs["resources"]) == arn
        assert _statement_principal(sender) == ('"*"', ['"*"'])
        (condition,) = sender.nested("condition")
        assert (condition.attrs["test"], condition.attrs["variable"]) == (
            '"ArnNotEquals"',
            '"aws:PrincipalArn"',
        )
        assert _list_items(condition.attrs["values"]) == [IOT_QUEUE_SENDERS[queue]]


def test_the_device_policy_comes_from_the_proven_file_with_its_placeholders_replaced() -> None:
    (policy,) = _resources(_iot_blocks(), "aws_iot_policy").values()
    assert policy.attrs["name"] == '"${var.project_name}-${var.environment}-device"'
    assert policy.attrs["policy"] == (
        'replace(replace(file("${path.module}/policies/device-policy.json"), '
        '"REGION", var.aws_region), "ACCOUNT", local.iot_account_id)'
    )
    assert policy.attrs["tags"] == "local.common_tags"
    (identity,) = [
        block
        for block in _iot_blocks()
        if block.kind == "data" and block.labels[0] == "aws_caller_identity"
    ]
    assert identity.labels[1] == "iot"


def test_the_provisioning_worker_holds_only_its_iot_actions_and_denies_minting() -> None:
    blocks = _iot_blocks()
    (user,) = _resources(blocks, "aws_iam_user").values()
    assert user.labels[1] == "aws_iot_provisioning"
    assert user.attrs == {
        "count": IOT_GATE,
        "name": '"${var.project_name}-${var.environment}-aws-iot-provisioning"',
        "force_destroy": "true",
        "tags": "local.common_tags",
    }
    principal = "aws_iam_user.aws_iot_provisioning[0].name"
    attachments = [
        attachment
        for attachment in _resources(blocks, "aws_iam_user_policy_attachment").values()
        if attachment.attrs["user"] == principal
    ]
    documents = {
        document.labels[1]: document
        for document in (
            _attached_document(blocks, attachment, "user", principal) for attachment in attachments
        )
    }
    assert set(documents) == {"aws_iot_provisioning", "aws_iot_provisioning_guardrails"}
    assert _document_statements(documents["aws_iot_provisioning"], "Allow") == IOT_WORKER_ALLOW
    assert (
        _document_statements(documents["aws_iot_provisioning_guardrails"], "Deny")
        == IOT_WORKER_DENY
    )


def _module_documents() -> list[tuple[str, _HclBlock]]:
    return [
        (path.name, document)
        for path in sorted(TOFU_ROOT.glob("*.tf"))
        for document in _policy_documents(_tofu_blocks(path.name)).values()
    ]


def test_only_the_provisioning_worker_holds_an_iot_grant() -> None:
    holders = set()
    for name, document in _module_documents():
        for statement in document.nested("statement"):
            actions = statement.attrs.get("actions", "[]")
            if '"iot:' in actions and statement.attrs.get("effect") == '"Allow"':
                holders.add((name, document.labels[1]))
            assert '"iot:*"' not in actions and '"*"' not in _list_items(actions), (
                name,
                document.labels,
            )
    assert holders == {("iot.tf", "aws_iot_provisioning")}


def test_the_api_may_only_send_provisioning_commands() -> None:
    blocks = _iot_blocks()
    policies = _resources(blocks, "aws_iam_policy")
    policy = policies["api_provisioning_commands"]
    assert policy.attrs["count"] == IOT_GATE
    document = _policy_documents(blocks)["api_provisioning_commands"]
    assert _document_statements(document, "Allow") == {
        "SendProvisioningCommands": (
            ["sqs:SendMessage"],
            ["aws_sqs_queue.provisioning_commands[0].arn"],
            None,
        )
    }
    (attachment,) = [
        block
        for block in _tofu_blocks("iam_runtime.tf")
        if block.labels[:2] == ("aws_iam_user_policy_attachment", "api_provisioning_commands")
    ]
    assert attachment.attrs == {
        "count": IOT_GATE,
        "user": "aws_iam_user.api.name",
        "policy_arn": "aws_iam_policy.api_provisioning_commands[0].arn",
    }
    naming_the_api = sorted(
        block.labels[1]
        for block in blocks
        if any("aws_iam_user.api" in " ".join(b.attrs.values()) for b in _nested_all(block))
    )
    assert naming_the_api == ["provisioning_commands_queue"]


def _nested_all(block: _HclBlock) -> list[_HclBlock]:
    return [block, *(inner for child in block.blocks for inner in _nested_all(child))]


def test_the_iot_telemetry_coupling_is_only_the_ingress_queue_and_its_flag() -> None:
    text = _strip_comments(_read("iot.tf"))
    mentions = set(re.findall(r"[\w.\[\]]*telemetry[_-]ingress[\w.\[\]]*", text))
    assert mentions == {
        "aws_sqs_queue.telemetry_ingress[0].url",
        "aws_sqs_queue.telemetry_ingress[0].arn",
        "var.telemetry_ingress",
    }
    assert re.search(r"telemetry[_-]ingest\b", text) is None


def test_no_principal_can_update_or_delete_an_audit_item() -> None:
    blocks = _tofu_blocks("dynamodb.tf")
    audit = _resources(blocks, "aws_dynamodb_table")["audit"]
    assert audit.attrs["deletion_protection_enabled"] == "true"
    (resource_policy,) = _resources(blocks, "aws_dynamodb_resource_policy").values()
    assert resource_policy.labels[1] == "audit"
    assert resource_policy.attrs == {
        "resource_arn": "aws_dynamodb_table.audit.arn",
        "policy": "data.aws_iam_policy_document.audit_table_immutability.json",
    }
    document = _policy_documents(blocks)["audit_table_immutability"]
    assert document.attrs == {}
    (statement,) = document.nested("statement")
    assert statement.attrs["sid"] == '"NoPrincipalUpdatesOrDeletesAuditItems"'
    assert statement.attrs["effect"] == '"Deny"'
    assert [_unquote(item) for item in _list_items(statement.attrs["actions"])] == (
        AUDIT_ITEM_MUTATIONS
    )
    assert _list_items(statement.attrs["resources"]) == ["aws_dynamodb_table.audit.arn"]
    assert [block.kind for block in statement.blocks] == ["principals"]
    assert _statement_principal(statement) == ('"*"', ['"*"'])
    mutations = {action.lower() for action in AUDIT_ITEM_MUTATIONS} | {"dynamodb:*", "*"}
    for name, granted in _module_documents():
        for grant in granted.nested("statement"):
            if grant.attrs.get("effect", '"Allow"') != '"Allow"':
                continue
            if "aws_dynamodb_table.audit" not in grant.attrs.get("resources", ""):
                continue
            actions = {_unquote(item).lower() for item in _list_items(grant.attrs["actions"])}
            assert actions.isdisjoint(mutations), (name, granted.labels)


def test_iot_outputs_are_null_safe_and_name_their_settings() -> None:
    outputs = {
        block.labels[0]: block for block in _tofu_blocks("outputs.tf") if block.kind == "output"
    }
    for name, (description, value) in IOT_OUTPUTS.items():
        output = outputs[name]
        assert set(output.attrs) == {"description", "value"}, name
        assert output.attrs["value"] == value, name
        if description is not None:
            assert output.attrs["description"] == description, name
        else:
            assert not re.fullmatch(r'"[A-Z][A-Z0-9_]+"', output.attrs["description"]), name


def test_iot_queue_alarms_watch_age_depth_and_dead_letters_on_the_worker_topic() -> None:
    from tests.support.worker_roles import load_roles

    blocks = _iot_blocks()
    alarms = _resources(blocks, "aws_cloudwatch_metric_alarm")
    queues = _resources(_all_blocks(), "aws_sqs_queue")
    (role,) = [role for role in load_roles()["roles"] if role["name"] == "aws-iot-provisioning"]
    assert role["alarms"] == list(IOT_QUEUE_ALARMS.values())
    consumed = [queue["queue"] for queue in role["queues"] if queue["access"] == "consume"]
    assert consumed == list(IOT_WORK_QUEUES)
    expected = set()
    for queue in consumed:
        for suffix, kind in IOT_QUEUE_ALARMS.items():
            label = f"{queue}_{suffix}"
            expected.add(label)
            alarm = alarms[label]
            assert alarm.attrs["count"] == IOT_GATE, label
            assert alarm.attrs["alarm_name"] == (
                f'"${{var.project_name}}-${{var.environment}}-{queue.replace("_", "-")}-{suffix}"'
            )
            assert "alarm_description" in alarm.attrs, label
            assert alarm.attrs["alarm_actions"] == WORKER_ALARM_ACTIONS, label
            assert alarm.attrs["ok_actions"] == WORKER_ALARM_ACTIONS, label
            assert "actions_enabled" not in alarm.attrs, label
            assert alarm.attrs["tags"] == "local.common_tags", label
            assert alarm.blocks == [], label
            _queue_alarm_attrs(alarm, kind, queue, queues)
    assert set(alarms) == expected


def _delivery_blocks() -> list[_HclBlock]:
    return _tofu_blocks("delivery.tf")


def _delivery_statements(document_name: str) -> dict[str, _HclBlock]:
    document = _policy_documents(_delivery_blocks())[document_name]
    return {block.attrs["sid"].strip('"'): block for block in document.nested("statement")}


SSM_PREFIX = "parameter/${var.project_name}/${var.environment}"
SSM_READ_ACTIONS = {
    "ssm:GetParameter",
    "ssm:GetParameters",
    "ssm:GetParametersByPath",
    "ssm:DescribeParameters",
}


@pytest.mark.parametrize("suffix", ["runtime", "delivery"])
def test_delivery_tf_external_secrets_users_are_separate_and_tagged(suffix: str) -> None:
    users = _resources(_delivery_blocks(), "aws_iam_user")
    policies = _resources(_delivery_blocks(), "aws_iam_user_policy")
    attachments = _resources(_delivery_blocks(), "aws_iam_user_policy_attachment")

    assert set(users) >= {"external_secrets_runtime", "external_secrets_delivery"}
    assert "external_secrets" not in users
    user = users[f"external_secrets_{suffix}"]
    assert user.attrs["name"] == (
        f'"${{var.project_name}}-${{var.environment}}-external-secrets-{suffix}"'
    )
    assert user.attrs["tags"] == "local.common_tags"
    name = f"external_secrets_{suffix}"
    binding = policies.get(name) or attachments[name]
    assert binding.attrs["user"] == f"aws_iam_user.external_secrets_{suffix}.name"


def _runtime_workloads() -> list[str]:
    match = re.search(
        r"runtime_workloads = \[(.*?)\]", _strip_comments(_read("delivery.tf")), re.DOTALL
    )
    assert match is not None
    return re.findall(r'"([a-z-]+)"', match.group(1))


def test_delivery_tf_runtime_workloads_are_the_non_cli_roles_plus_the_platform_services() -> None:
    from tests.support.worker_roles import load_roles

    roles = {role["name"] for role in load_roles()["roles"] if role["lifecycle"] != "cli"}
    assert sorted(_runtime_workloads()) == sorted(roles | {"api", "ingress", "influxdb"})


def test_delivery_tf_runtime_reader_allows_only_explicit_workload_prefixes() -> None:
    statements = _delivery_statements("external_secrets_runtime")
    read = statements["ReadWorkloadParameters"]
    resources = read.attrs["resources"]

    assert set(re.findall(r'"(ssm:\w+)"', read.attrs["actions"])) == SSM_READ_ACTIONS
    assert "local.runtime_workloads" in resources
    assert "${local.ssm_parameter_prefix}/${workload}" in resources
    assert "${local.ssm_parameter_prefix}/${workload}/*" in resources
    assert not re.search(r"ssm_parameter_prefix\}/\*", resources)
    assert "/*" not in resources.replace("${workload}/*", "")
    assert not {"build", "bootstrap"} & set(_runtime_workloads())


def test_delivery_tf_runtime_reader_denies_parent_build_and_bootstrap_parameters() -> None:
    deny = _delivery_statements("external_secrets_runtime")[
        "DenyDeliveryBootstrapAndParentParameters"
    ]

    assert deny.attrs["effect"] == '"Deny"'
    assert set(re.findall(r'"(ssm:\w+)"', deny.attrs["actions"])) == {
        "ssm:GetParameter",
        "ssm:GetParameters",
        "ssm:GetParametersByPath",
    }
    listed = deny.attrs["resources"]
    for entry in (
        "local.ssm_parameter_prefix,",
        '"${local.ssm_parameter_prefix}/",',
        '"${local.ssm_parameter_prefix}/build",',
        '"${local.ssm_parameter_prefix}/build/*",',
        '"${local.ssm_parameter_prefix}/bootstrap",',
        '"${local.ssm_parameter_prefix}/bootstrap/*",',
    ):
        assert entry in listed.replace("\n", "").replace(" ", "") or entry in listed, entry


def test_delivery_tf_delivery_reader_reads_only_build_parameters() -> None:
    statements = _delivery_statements("external_secrets_delivery")
    read = statements["ReadBuildParameters"]

    assert set(re.findall(r'"(ssm:\w+)"', read.attrs["actions"])) == SSM_READ_ACTIONS
    assert read.attrs["resources"].count("ssm_parameter_prefix") == 2
    assert '"${local.ssm_parameter_prefix}/build"' in read.attrs["resources"]
    assert '"${local.ssm_parameter_prefix}/build/*"' in read.attrs["resources"]
    assert "bootstrap" not in read.attrs["resources"]
    assert set(statements) == {"ReadBuildParameters", "DecryptParametersWithTheSsmDefaultKey"}


@pytest.mark.parametrize("document", ["external_secrets_runtime", "external_secrets_delivery"])
def test_delivery_tf_readers_decrypt_only_through_ssm_and_never_write(document: str) -> None:
    statements = _delivery_statements(document)
    text = _strip_comments(_read("delivery.tf"))

    decrypt = statements["DecryptParametersWithTheSsmDefaultKey"]
    assert decrypt.attrs["actions"].strip("[] \n") == '"kms:Decrypt"'
    (condition,) = decrypt.nested("condition")
    assert condition.attrs["variable"] == '"kms:ViaService"'
    assert condition.attrs["values"] == '["ssm.${var.aws_region}.amazonaws.com"]'
    assert "ssm:PutParameter" not in text
    assert "parameter/${var.project_name}/${var.environment}/bootstrap" not in "".join(
        block.attrs["resources"]
        for name, block in statements.items()
        if block.attrs.get("effect") != '"Deny"' and "resources" in block.attrs
    )


def test_delivery_tf_signing_key_is_asymmetric_and_only_the_signer_uses_it() -> None:
    blocks = _delivery_blocks()
    (key,) = _resources(blocks, "aws_kms_key").values()
    (alias,) = _resources(blocks, "aws_kms_alias").values()
    users = _resources(blocks, "aws_iam_user")
    document = _policy_documents(blocks)["image_signer"]
    (statement,) = document.nested("statement")

    assert key.attrs["key_usage"] == '"SIGN_VERIFY"'
    assert key.attrs["customer_master_key_spec"] == '"ECC_NIST_P256"'
    assert alias.attrs["name"] == '"alias/${var.project_name}-${var.environment}-image-signing"'
    assert alias.attrs["target_key_id"] == "aws_kms_key.image_signing.key_id"
    assert users["image_signer"].attrs["name"] == (
        '"${var.project_name}-${var.environment}-image-signer"'
    )
    assert set(re.findall(r'"(kms:\w+)"', statement.attrs["actions"])) == {
        "kms:Sign",
        "kms:GetPublicKey",
        "kms:DescribeKey",
    }
    assert statement.attrs["resources"] == "[aws_kms_key.image_signing.arn]"


def test_delivery_tf_creates_no_access_keys_and_exposes_outputs() -> None:
    text = _strip_comments(_read("delivery.tf"))
    outputs = _read("outputs.tf")

    assert "aws_iam_access_key" not in text
    for name in sorted(DELIVERY_OUTPUTS):
        assert f'output "{name}"' in outputs
