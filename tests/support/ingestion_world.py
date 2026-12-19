from __future__ import annotations

import asyncio
import base64
import json
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple

from limnopulse_core.adapters.dynamodb_deployments import deployment_to_item
from limnopulse_core.adapters.dynamodb_device_provisioning import certificate_binding_to_item
from limnopulse_core.adapters.dynamodb_devices_v2 import component_to_item, device_v2_to_item
from limnopulse_core.adapters.dynamodb_integrations import (
    device_integration_to_item,
    external_identity_lookup_to_item,
    integration_account_to_item,
)
from limnopulse_core.adapters.s3_telemetry_archive import S3TelemetryArchive
from limnopulse_core.domain.deployments import Deployment
from limnopulse_core.domain.ingestion import MQTT_DIRECT_PROVIDER_KEY, DeadLetter
from limnopulse_core.domain.integrations import DeviceIntegration
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id
from limnopulse_workers.services.keyed_retry import KeyedRetryQueue, PendingRecord, record_key
from tests.support.ingestion_contract_kits import (
    COMPONENT,
    CREATED,
    DEVICE,
    OTHER_COMPONENT,
    OTHER_DEVICE,
    OTHER_INTEGRATION,
    TENANT,
    component,
    device,
)
from tests.support.provider_ingress_world import (
    OTHER_CREDENTIAL_ID,
    OTHER_FINGERPRINT,
    OTHER_MQTT_IDENTITY_HASH,
    binding,
    mqtt_account,
    mqtt_integration,
)

SITE = "site_" + "a" * 32
ASSET = "ast_" + "b" * 32
IDLE_SLEEP_SECONDS = 0.02
SHARD_POLL_SECONDS = 0.2


def ingress_of(body: str) -> str:
    wire = json.loads(body)
    return provider_ingress_id(
        MQTT_DIRECT_PROVIDER_KEY,
        wire["device_integration_id"],
        ProviderStream(wire["stream"]),
        base64.b64decode(wire["payload_b64"]),
    )


def deployment(deployment_id: str, component_id: str) -> Deployment:
    return Deployment(
        tenant_id=TENANT,
        deployment_id=deployment_id,
        component_id=component_id,
        site_id=SITE,
        asset_id=ASSET,
        started_at=CREATED,
        created_at=CREATED,
        updated_at=CREATED,
        version=1,
    )


DEPLOYMENT = deployment("dep_" + "c" * 32, COMPONENT)
OTHER_DEPLOYMENT = deployment("dep_" + "d" * 32, OTHER_COMPONENT)
OTHER_MQTT_INTEGRATION = mqtt_integration(
    device_integration_id=OTHER_INTEGRATION,
    device_id=OTHER_DEVICE,
    external_identity_hash=OTHER_MQTT_IDENTITY_HASH,
)


def seed_integration(subject: Any, integration: DeviceIntegration) -> None:
    keys = subject.integrations.keys
    subject.put(device_integration_to_item(integration, keys))
    subject.put(external_identity_lookup_to_item(integration, keys))


def seed_provider_world(subject: Any) -> None:
    keys = subject.integrations.keys
    subject.put(integration_account_to_item(mqtt_account(), keys))
    for integration in (mqtt_integration(), OTHER_MQTT_INTEGRATION):
        seed_integration(subject, integration)
    for device_id in (DEVICE, OTHER_DEVICE):
        subject.put(device_v2_to_item(device(device_id=device_id)))
    subject.put(component_to_item(component()))
    subject.put(component_to_item(component(OTHER_COMPONENT, device_id=OTHER_DEVICE)))
    for item in (DEPLOYMENT, OTHER_DEPLOYMENT):
        for form in ("mirror", "history", "current"):
            subject.put(deployment_to_item(item, form=form))
    subject.put(certificate_binding_to_item(binding(), keys))
    subject.put(
        certificate_binding_to_item(
            binding(
                certificate_fingerprint=OTHER_FINGERPRINT,
                device_integration_id=OTHER_INTEGRATION,
                credential_id=OTHER_CREDENTIAL_ID,
            ),
            keys,
        )
    )


@dataclass
class KeyedState:
    inbox: deque[str] = field(default_factory=deque)
    pending: dict[str, tuple[PendingRecord, ...]] = field(default_factory=dict)
    timers: dict[str, datetime] = field(default_factory=dict)

    @property
    def idle(self) -> bool:
        return not self.inbox and not self.pending

    def send(self, *bodies: str) -> None:
        self.inbox.extend(bodies)


async def run_keyed(queue: KeyedRetryQueue, state: KeyedState, stop: asyncio.Event) -> None:
    while not stop.is_set():
        if state.inbox:
            body = state.inbox.popleft()
            key = record_key(body)
            step = await queue.on_record(state.pending.get(key, ()), body)
        elif (due := _due_key(queue, state)) is not None:
            key = due
            step = await queue.on_timer(state.pending.get(key, ()))
        else:
            await asyncio.sleep(IDLE_SLEEP_SECONDS)
            continue
        if step.pending:
            state.pending[key] = step.pending
        else:
            state.pending.pop(key, None)
        if step.timer_at is not None:
            state.timers[key] = step.timer_at
        else:
            state.timers.pop(key, None)


def _due_key(queue: KeyedRetryQueue, state: KeyedState) -> str | None:
    now = queue.clock()
    for key, due_at in state.timers.items():
        if due_at <= now:
            return key
    return None


class StreamRecord(NamedTuple):
    partition_key: str
    body: str


def stream_records(
    kinesis: Any, stream_name: str, *, expected: int = 0, wait: float = 10
) -> list[StreamRecord]:
    shards = kinesis.list_shards(StreamName=stream_name)["Shards"]
    deadline = time.monotonic() + wait
    found: list[StreamRecord] = []
    for shard in shards:
        iterator = kinesis.get_shard_iterator(
            StreamName=stream_name, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        while iterator:
            response = kinesis.get_records(ShardIterator=iterator, Limit=1000)
            found.extend(
                StreamRecord(item["PartitionKey"], item["Data"].decode("utf-8"))
                for item in response["Records"]
            )
            iterator = response.get("NextShardIterator")
            if response["Records"]:
                continue
            if len(found) >= expected or time.monotonic() >= deadline:
                break
            time.sleep(SHARD_POLL_SECONDS)
    return found


def archive_of(
    s3: Any, bucket: str, *, archive_prefix: str = "raw/", dead_letter_prefix: str = "deadletter/"
) -> S3TelemetryArchive:
    return S3TelemetryArchive(
        client=s3,
        bucket=bucket,
        archive_prefix=archive_prefix,
        dead_letter_prefix=dead_letter_prefix,
    )


def dead_letters(s3: Any, bucket: str, prefix: str = "deadletter/") -> list[DeadLetter]:
    keys: list[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(item["Key"] for item in page.get("Contents") or [])
    return sorted(
        (
            DeadLetter.model_validate_json(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            for key in sorted(keys)
        ),
        key=lambda letter: letter.key,
    )
