import argparse
import importlib
import json
import sys
from pathlib import Path

from limnopulse_core.adapters.aws_iot import DEVICE_INTEGRATION_ATTRIBUTE
from limnopulse_core.adapters.aws_iot_naming import (
    DEVICE_PUBLISH_STREAMS,
    DEVICE_TOPIC_ROOT,
    TELEMETRY_RULE_SQL,
    presence_rule_sql,
)
from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    INGRESS_RETRY_ATTEMPTS,
    PROVIDER_PENDING_MAX_ATTEMPTS,
)
from limnopulse_core.services.provider_identity_naming import ENVIRONMENT_NAME_PATTERN
from limnopulse_workers.settings import WorkerSettings
from tests.support import iam_scan

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIRECTORY = REPOSITORY_ROOT / "testdata/infra"
PRESENCE_ENVIRONMENT = "cloud"
IOT_ARN = "arn:aws:iot:REGION:ACCOUNT"
TELEMETRY_PARTITION_KEY = "${topic(3)}"
STREAM_SHARD_COUNT = 1
STREAM_RETENTION_HOURS = 24
ARCHIVE_COMPRESSION = "GZIP"
ARCHIVE_DELIMITER = "\n"
ARCHIVE_BUFFER_INTERVAL_SECONDS = 900
ARCHIVE_BUFFER_SIZE_MB = 128
ARCHIVE_EXPIRATION_DAYS = 365
ARCHIVE_HOUR_PATH = "!{timestamp:yyyy/MM/dd/HH}/"
THING_IS_ATTACHED = {"Bool": {"iot:Connection.Thing.IsAttached": "true"}}
SES_EVENT_PATHS = {
    "version": "$.version",
    "id": "$.id",
    "detail_type": "$.detail-type",
    "source": "$.source",
    "event_type": "$.detail.eventType",
    "message_id": "$.detail.mail.messageId",
    "delivery_id": "$.detail.mail.tags.delivery_id[0]",
    "attempt_id": "$.detail.mail.tags.attempt_id[0]",
}
SES_EVENT_TEMPLATE_HEAD = (
    '{"version":<version>,"id":<id>,"detail-type":<detail_type>,"source":<source>,'
    '"detail":{"eventType":<event_type>,"mail":{"messageId":<message_id>,'
    '"tags":{"delivery_id":[<delivery_id>],"attempt_id":[<attempt_id>]}},'
)
SES_EVENT_TARGETS = {
    "ses_events": ({}, '"deliveryDelay":{},"complaint":{}}}'),
    "ses_events_bounce": (
        {"bounce_type": "$.detail.bounce.bounceType"},
        '"bounce":{"bounceType":<bounce_type>}}}',
    ),
    "ses_events_reject": (
        {"reject_reason": "$.detail.reject.reason"},
        '"reject":{"reason":<reject_reason>}}}',
    ),
}


def _json(document: object) -> str:
    return json.dumps(document, indent=2, ensure_ascii=False) + "\n"


def _device_policy() -> dict[str, object]:
    device_integration = f"${{iot:Connection.Thing.Attributes[{DEVICE_INTEGRATION_ATTRIBUTE}]}}"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ConnectAsTheAttachedThing",
                "Effect": "Allow",
                "Action": "iot:Connect",
                "Resource": f"{IOT_ARN}:client/${{iot:Connection.Thing.ThingName}}",
                "Condition": THING_IS_ATTACHED,
            },
            {
                "Sid": "PublishOnTheDeviceIntegrationTopics",
                "Effect": "Allow",
                "Action": "iot:Publish",
                "Resource": [
                    f"{IOT_ARN}:topic/{DEVICE_TOPIC_ROOT}/{device_integration}/{stream}"
                    for stream in DEVICE_PUBLISH_STREAMS
                ],
                "Condition": THING_IS_ATTACHED,
            },
        ],
    }


def _ses_feedback_templates() -> dict[str, dict[str, object]]:
    return {
        target: {
            "input_paths": SES_EVENT_PATHS | extra_paths,
            "input_template": SES_EVENT_TEMPLATE_HEAD + tail,
        }
        for target, (extra_paths, tail) in SES_EVENT_TARGETS.items()
    }


def _aws_iot() -> dict[str, object]:
    return {
        "environment_name_pattern": ENVIRONMENT_NAME_PATTERN,
        "telemetry_rule_sql": TELEMETRY_RULE_SQL,
        "telemetry_rule_action": {"kind": "kinesis", "partition_key": TELEMETRY_PARTITION_KEY},
        "presence_rule_sql": {
            "environment": PRESENCE_ENVIRONMENT,
            "sql": presence_rule_sql(PRESENCE_ENVIRONMENT),
        },
    }


def _field_default(settings: type[WorkerSettings], name: str) -> object:
    return settings.model_fields[name].default


def _streams() -> dict[str, object]:
    return {
        "telemetry": {
            "shard_count": STREAM_SHARD_COUNT,
            "retention_hours": STREAM_RETENTION_HOURS,
            "partition_key": TELEMETRY_PARTITION_KEY,
            "completion_ttl_seconds": int(INGRESS_COMPLETION_TTL.total_seconds()),
            "retry_attempts": INGRESS_RETRY_ATTEMPTS,
            "pending_max_attempts": PROVIDER_PENDING_MAX_ATTEMPTS,
            "archive": {
                "prefix": _field_default(WorkerSettings, "telemetry_archive_prefix"),
                "hour_path": ARCHIVE_HOUR_PATH,
                "dead_letter_prefix": _field_default(
                    WorkerSettings, "telemetry_dead_letter_prefix"
                ),
                "compression": ARCHIVE_COMPRESSION,
                "buffer_interval_seconds": ARCHIVE_BUFFER_INTERVAL_SECONDS,
                "buffer_size_mb": ARCHIVE_BUFFER_SIZE_MB,
                "delimiter": ARCHIVE_DELIMITER,
                "expiration_days": ARCHIVE_EXPIRATION_DAYS,
            },
            "consumer": {
                "empty_fetch_interval_ms_min": _empty_fetch_minimum(),
            },
        }
    }


def _empty_fetch_minimum() -> int:
    source = str(REPOSITORY_ROOT / "packages/stream/src")
    if source not in sys.path:
        sys.path.append(source)
    settings = importlib.import_module("limnopulse_stream.settings").StreamSettings
    for metadata in settings.model_fields["telemetry_stream_empty_fetch_interval_ms"].metadata:
        if hasattr(metadata, "ge"):
            return int(metadata.ge)
    raise AssertionError("the empty fetch interval has no lower bound")


def render() -> dict[str, str]:
    return {
        "aws_iot.json": _json(_aws_iot()),
        "device_policy.json": _json(_device_policy()),
        "iam_required.json": _json(iam_scan.contract()),
        "streams.json": _json(_streams()),
        "ses_feedback_templates.json": _json(_ses_feedback_templates()),
    }


def _drifted(rendered: dict[str, str]) -> bool:
    present = (
        sorted(path.name for path in OUTPUT_DIRECTORY.glob("*"))
        if OUTPUT_DIRECTORY.is_dir()
        else []
    )
    if present != sorted(rendered):
        return True
    return any(
        (OUTPUT_DIRECTORY / name).read_text(encoding="utf-8") != text
        for name, text in rendered.items()
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rendered = render()
    if args.check:
        return int(_drifted(rendered))
    OUTPUT_DIRECTORY.mkdir(parents=True, exist_ok=True)
    for name, text in rendered.items():
        (OUTPUT_DIRECTORY / name).write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
