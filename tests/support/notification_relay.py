import base64
import hashlib
import json
import os
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from boto3.dynamodb.conditions import Attr

from tests.support.novu_fake import SECRET_KEY

ROOT = Path(__file__).resolve().parents[2]
ROLES = ("alert-evaluator", "notification-relay", "limnopulse-admin")
RELAY_SCHEMA_VERSION = 3
WEB_URL = "https://app.example.test"
SUPERVISOR_ENVIRONMENT = ("CREDENTIALS_DIRECTORY", "LIMNOPULSE_SUPERVISOR")
_SCHEDULES = {
    "available_at",
    "first_attempt_at",
    "last_attempt_at",
    "accepted_at",
    "created_at",
    "intent_created_at",
    "relay_lease_expires_at",
}


def _identity(prefix: str, *fields: str) -> str:
    return prefix + hashlib.sha256("\0".join(fields).encode()).hexdigest()


def outbox_id(event_id: str, kind: str) -> str:
    return _identity("outbox_", "limnopulse:outbox:v2", event_id, kind)


def delivery_id(event_id: str, kind: str, recipient_id: str) -> str:
    return _identity("del_", "limnopulse:delivery:v2", event_id, kind, recipient_id)


def build_roles(directory: Path) -> Path:
    subprocess.run(
        [
            "go",
            "build",
            "-trimpath",
            "-o",
            f"{directory}{os.sep}",
            *(f"./cmd/{name}" for name in ROLES),
        ],
        cwd=ROOT,
        check=True,
        timeout=300,
    )
    return directory


def fixed(value: datetime) -> str:
    utc = value.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond:06d}000Z"


def parse_fixed(value: str) -> datetime:
    return datetime.strptime(value[:26], "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=UTC)


def relay_index(kind: str, tenant_id: str, item_id: str, at: datetime) -> dict[str, str]:
    digest = hashlib.sha256(f"{kind}\0{tenant_id}\0{item_id}".encode()).digest()
    bucket = int.from_bytes(digest[:8], "big") % 64
    tenant, item = (
        base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")
        for value in (tenant_id, item_id)
    )
    return {
        "available_at": fixed(at),
        "relay_work_kind": kind,
        "relay_gsi_pk": f"NOTIFICATION_RELAY#V1#BUCKET#{bucket:02d}",
        "relay_gsi_sk": f"{kind}#{fixed(at)}#{tenant}#{item}",
    }


def clean_environment(extra: dict[str, str]) -> dict[str, str]:
    environment = {k: v for k, v in os.environ.items() if k not in SUPERVISOR_ENVIRONMENT}
    return environment | {
        "APP_ENV": "local",
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "local",
        "AWS_SECRET_ACCESS_KEY": "local",
        "AWS_EC2_METADATA_DISABLED": "true",
        **extra,
    }


@dataclass(frozen=True)
class RelayWorld:
    binaries: Path
    table: Any
    dynamodb_url: str
    novu_url: str

    def start(self, name: str, *arguments: str, **environment: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [str(self.binaries / name), *arguments],
            cwd=ROOT,
            env=clean_environment(
                {
                    "DYNAMODB_DOMAIN_TABLE": self.table.name,
                    "DYNAMODB_ENDPOINT_URL": self.dynamodb_url,
                    "LIMNOPULSE_WEB_URL": WEB_URL,
                    "NOVU_BASE_URL": self.novu_url,
                    "NOVU_SECRET_KEY": SECRET_KEY,
                    **environment,
                }
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def run(
        self, name: str, *arguments: str, exit_code: int = 0, **environment: str
    ) -> dict[str, Any]:
        process = self.start(name, *arguments, **environment)
        output, _ = process.communicate(timeout=60)
        assert process.returncode == exit_code, output
        summary: dict[str, Any] = json.loads(output)
        return summary

    def relay(self, *arguments: str, exit_code: int = 0, **environment: str) -> dict[str, Any]:
        return self.run(
            "notification-relay",
            "--query-parallelism=16",
            *arguments,
            exit_code=exit_code,
            **environment,
        )

    def items(self, entity_type: str) -> list[dict[str, Any]]:
        response = self.table.scan(
            FilterExpression=Attr("entity_type").eq(entity_type), ConsistentRead=True
        )
        return list(response["Items"])

    def delivery(self, event_id: str, kind: str, recipient: str) -> dict[str, Any]:
        key = {
            "PK": f"NOTIFICATION_OUTBOX#{outbox_id(event_id, kind)}",
            "SK": f"DELIVERY#{delivery_id(event_id, kind, recipient)}",
        }
        item: dict[str, Any] = self.table.get_item(Key=key, ConsistentRead=True)["Item"]
        return item

    def pass_time(self, elapsed: timedelta) -> None:
        for item in self.items("notification_delivery") + self.items("notification_outbox"):
            for name in _SCHEDULES & item.keys():
                item[name] = fixed(parse_fixed(item[name]) - elapsed)
            if "relay_gsi_pk" in item:
                identity = item.get("delivery_id") or item["outbox_id"]
                item |= relay_index(
                    item["relay_work_kind"],
                    item["tenant_id"],
                    identity,
                    parse_fixed(item["available_at"]),
                )
            self.table.put_item(Item=item)

    def add_member(self, tenant_id: str, recipient_id: str, *, status: str = "active") -> None:
        self.table.put_item(
            Item={
                "PK": f"TENANT#{tenant_id}",
                "SK": f"MEMBER#{recipient_id}",
                "entity_type": "tenant_member",
                "tenant_id": tenant_id,
                "cognito_sub": recipient_id,
                "role": "owner",
                "status": status,
                "version": 1,
                "created_at": fixed(datetime.now(UTC) - timedelta(days=30)),
            }
        )
