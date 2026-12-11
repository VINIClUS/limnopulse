import json
import logging
import threading
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from limnopulse_core.adapters.dynamodb_v2 import device_ingest_state_from_item
from limnopulse_workers.adapters.dynamodb_ingest_state import DynamoIngestStateRepository
from limnopulse_workers.adapters.dynamodb_quarantine import DynamoQuarantineRepository
from tests.support.influx_harness import influx_clients, influx_settings
from tests.support.ingestion_contract_kits import ACCOUNT, COMPONENT, DEVICE, TENANT
from tests.support.ingestion_harness import IngestionTables, dynamodb_client, sqs_client
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject

TIME_MIN = "1970-01-01T00:00:00Z"
TIME_MAX = "2262-01-01T00:00:00Z"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ns(value: datetime) -> int:
    return (value - EPOCH) // timedelta(microseconds=1) * 1000


def iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def recent() -> datetime:
    return datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=10)


class MetricLines(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        with self._lock:
            self.records.append(json.loads(record.getMessage()))

    def total(self, metric: str, **labels: str) -> int:
        with self._lock:
            return sum(
                int(r["value"])
                for r in self.records
                if r["metric"] == metric and all(r["labels"].get(k) == v for k, v in labels.items())
            )

    def labels(self, metric: str) -> list[dict[str, str]]:
        with self._lock:
            return [dict(r["labels"]) for r in self.records if r["metric"] == metric]


def queue_counts(url: str) -> tuple[int, int]:
    attributes = sqs_client().get_queue_attributes(
        QueueUrl=url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return (
        int(attributes["ApproximateNumberOfMessages"]),
        int(attributes["ApproximateNumberOfMessagesNotVisible"]),
    )


def drain_bodies(url: str, *, expected: int, attempts: int = 20) -> list[str]:
    sqs = sqs_client()
    bodies: list[str] = []
    for _ in range(attempts):
        if expected and len(bodies) >= expected:
            break
        response = sqs.receive_message(
            QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1, VisibilityTimeout=30
        )
        for message in response.get("Messages") or []:
            bodies.append(message["Body"])
            sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
    return bodies


def peek_dlq(url: str, *, expected: int) -> list[str]:
    sqs = sqs_client()
    seen: dict[str, str] = {}
    for _ in range(20):
        if len(seen) >= expected:
            break
        response = sqs.receive_message(
            QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1, VisibilityTimeout=0
        )
        for message in response.get("Messages") or []:
            seen[message["MessageId"]] = message["Body"]
    return list(seen.values())


def resend(url: str, bodies: Sequence[str]) -> None:
    sqs = sqs_client()
    for body in bodies:
        sqs.send_message(QueueUrl=url, MessageBody=body)


async def quarantine_rows(tables: IngestionTables, tenant: str = TENANT) -> list[Any]:
    repository = DynamoQuarantineRepository(tables.domain, dynamodb_client())
    page = await repository.list_quarantine_entries(tenant, after_sk=None, limit=100)
    return list(page.entries)


async def state_rows(
    tables: IngestionTables,
    *,
    tenant: str = TENANT,
    component_id: str = COMPONENT,
    device_id: str = DEVICE,
    account: str = ACCOUNT,
) -> dict[str, Any]:
    client = dynamodb_client()
    repository = DynamoIngestStateRepository(tables.domain, client)
    subject = DynamoIngestionSubject(client, domain_table=tables.domain, audit_table=tables.audit)
    components = await repository.get_component_states(tenant, [component_id])
    device_item = subject.item(subject.integrations.keys.device_ingest_state(device_id))
    health = await repository.get_connector_health(tenant, account)
    return {
        "component": None
        if component_id not in components
        else components[component_id].model_dump(exclude={"last_ingested_at"}),
        "device": None
        if device_item is None
        else device_ingest_state_from_item(device_item).model_dump(exclude={"last_ingested_at"}),
        "connector": None if health is None else health.model_dump(),
    }


def points(bucket: str) -> dict[tuple[Any, ...], dict[str, Any]]:
    flux = f'from(bucket: "{bucket}") |> range(start: {TIME_MIN}, stop: {TIME_MAX})'
    with influx_clients(bucket) as (query_api, _write_api):
        tables = query_api.query(flux, org=influx_settings().org)
    found: dict[tuple[Any, ...], dict[str, Any]] = {}
    for table in tables:
        for record in table.records:
            values = dict(record.values)
            tags = tuple(
                sorted(
                    (key, value)
                    for key, value in values.items()
                    if not key.startswith("_") and key not in {"result", "table"}
                )
            )
            key = (values["_measurement"], tags, values["_time"])
            if values["_field"] != "ingested_at_ns":
                found.setdefault(key, {})[values["_field"]] = values["_value"]
    return found


def measurements(found: dict[tuple[Any, ...], dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for measurement, *_rest in found:
        counts[measurement] = counts.get(measurement, 0) + 1
    return counts


def raw_items(tables: IngestionTables, pk: str) -> list[dict[str, Any]]:
    response = dynamodb_client().query(
        TableName=tables.domain,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": pk}},
        ConsistentRead=True,
    )
    return list(response.get("Items") or [])
