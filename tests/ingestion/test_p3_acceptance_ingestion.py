from __future__ import annotations

import asyncio
import io
import json
import logging
import random
import signal
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlparse

import pytest
from botocore.exceptions import ClientError
from influxdb_client import InfluxDBClient

from limnopulse_core.adapters.dynamodb_deployments import deployment_to_item
from limnopulse_core.adapters.dynamodb_device_provisioning import certificate_binding_to_item
from limnopulse_core.adapters.dynamodb_devices_v2 import device_v2_to_item
from limnopulse_core.adapters.dynamodb_v2 import component_ingest_state_to_item
from limnopulse_core.domain.deployments import DeploymentStatus
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.devices_v2 import DeviceStatus
from limnopulse_core.domain.ingestion import (
    INGEST_METRICS,
    IngressEnvelope,
    QuarantineEntryKind,
    QuarantineEntryStatus,
)
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.telemetry_v2 import SourceObservation, observation_event_id
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT
from limnopulse_workers import telemetry_composition
from limnopulse_workers.adapters.dynamodb_quarantine import DynamoQuarantineRepository
from limnopulse_workers.admin import telemetry_quarantine, telemetry_replay
from tests.ingestion import test_provider_ingress_local as provider_local
from tests.ingestion.test_provider_ingress_local import ProviderLocal
from tests.support.influx_harness import influx_settings
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    AUDIT,
    COMPONENT,
    DEVICE,
    EXTERNAL_DEVICE,
    INTEGRATION,
    OTHER_COMPONENT,
    OTHER_INTEGRATION,
    OTHER_TENANT,
    TENANT,
    device,
    envelope,
    source_observation,
)
from tests.support.ingestion_harness import (
    IngestionStream,
    ToggleableTcpProxy,
    dynamodb_client,
    kinesis_client,
    s3_client,
)
from tests.support.ingestion_probes import (
    iso,
    measurements,
    ns,
    points,
    quarantine_rows,
    raw_items,
    recent,
    state_rows,
)
from tests.support.ingestion_world import DEPLOYMENT, ingress_of, stream_records
from tests.support.provider_ingress_world import (
    FINGERPRINT,
    MQTT_IDENTITY_HASH,
    OTHER_FINGERPRINT,
    THING,
    binding,
    provider_body,
)
from tests.unit.test_ingestion_sequence_vectors import T0 as VECTOR_T0
from tests.unit.test_ingestion_sequence_vectors import TRUTH_TABLE

pytestmark = pytest.mark.asyncio

local = provider_local.local
provider_metrics = provider_local.provider_metrics

GUARD_SECONDS = 90
RECEIVE_DELAY = timedelta(seconds=2)
UNKNOWN_FINGERPRINT = "ee" * 32
LEGACY_FIELDS = (
    ("temp_c", "water.temperature", "degC"),
    ("ph", "water.ph", "pH"),
    ("do_mg_l", "water.dissolved_oxygen", "mg/L"),
    ("turbidity_ntu", "water.turbidity", "NTU"),
    ("salinity_ppt", "water.salinity", "ppt"),
    ("battery_v", "device.battery_voltage", "V"),
    ("rssi", "device.rssi", "dBm"),
)


@pytest.fixture(autouse=True)
def _hard_deadline() -> Iterator[None]:
    def expire(signum: int, frame: Any) -> None:
        raise TimeoutError("test exceeded its hard deadline")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, 6 * GUARD_SECONDS)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@pytest.fixture
def control_bucket(influx_bucket: str) -> Iterator[str]:
    settings = influx_settings()
    client = InfluxDBClient(url=settings.url, token=settings.token, org=settings.org)
    try:
        bucket = client.buckets_api().create_bucket(bucket_name=f"{influx_bucket}_control")
        try:
            yield bucket.name
        finally:
            client.buckets_api().delete_bucket(bucket)
    finally:
        client.close()


def reading(at: datetime, value: float, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "component_id": COMPONENT,
        "metric_key": "water.temperature",
        "value": value,
        "source_unit": "degC",
        "observed_at": iso(at),
    }
    payload.update(overrides)
    return {key: item for key, item in payload.items() if item is not None}


def received_ms(at: datetime) -> int:
    return int(at.timestamp() * 1000)


def publish(
    observations: Sequence[dict[str, Any]],
    *,
    received_at: datetime,
    device_integration_id: str = INTEGRATION,
    principal_id: str = FINGERPRINT,
    stream: str = "telemetry",
    extra: dict[str, Any] | None = None,
) -> str:
    return provider_body(
        {"observations": list(observations), **(extra or {})},
        device_integration_id=device_integration_id,
        principal_id=principal_id,
        stream=stream,
        received_at_ms=received_ms(received_at),
    )


def replay_envelope(
    observations: Sequence[SourceObservation],
    *,
    original: str,
    received_at: datetime,
    **overrides: Any,
) -> IngressEnvelope:
    fields: dict[str, Any] = {
        "ingress_id": "ing_" + "5" * 32,
        "external_identity_hash": MQTT_IDENTITY_HASH,
        "replay": True,
        "replay_of": original,
        "received_at": received_at,
        "observations": list(observations),
    }
    fields.update(overrides)
    return envelope(**fields)


def observation_of(at: datetime, value: float, **overrides: Any) -> SourceObservation:
    return source_observation(
        metric_key="water.temperature",
        source_unit="degC",
        value=value,
        observed_at=at,
        **overrides,
    )


def v2_received_at_ns(bucket: str) -> dict[str, int]:
    return {
        fields["event_id"]: fields["received_at_ns"]
        for (measurement, _tags, _time), fields in points(bucket).items()
        if measurement == OBSERVATION_MEASUREMENT
    }


def forget_completions(local_: ProviderLocal, bodies: Sequence[str]) -> None:
    client = dynamodb_client()
    for body in bodies:
        key = local_.subject.integrations.keys.ingress_completion(ingress_of(body))
        client.delete_item(
            TableName=local_.tables.domain,
            Key=local_.subject.integrations.serialize_item(key),
        )


def remove_deployments(local_: ProviderLocal) -> None:
    client = dynamodb_client()
    for form in ("mirror", "history", "current"):
        item = deployment_to_item(DEPLOYMENT, form=form)
        client.delete_item(
            TableName=local_.tables.domain,
            Key=local_.subject.integrations.serialize_item({"PK": item["PK"], "SK": item["SK"]}),
        )


async def wait_for(condition: Callable[[], bool], what: str) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + GUARD_SECONDS
    while not condition():
        assert loop.time() < deadline, f"timed out waiting for {what}"
        await asyncio.sleep(0.05)


def in_dlq(local_: ProviderLocal, count: int) -> bool:
    return len(local_.dead_letters()) == count


class _NullMetrics:
    def increment(self, name: str, value: int = 1, **labels: str) -> None:
        return None

    def observe(self, name: str, value: float, **labels: str) -> None:
        return None


class _FailFirstPut(DynamoQuarantineRepository):
    failures = 0

    async def put_quarantine_entries(self, entries: Any) -> None:
        if _FailFirstPut.failures > 0:
            _FailFirstPut.failures -= 1
            raise ClientError(
                {"Error": {"Code": "InternalServerError", "Message": "injected"}}, "PutItem"
            )
        await super().put_quarantine_entries(entries)


def provider_observations(
    index: int, at: datetime, values: dict[str, float], sequence: int
) -> list[dict[str, Any]]:
    return [
        reading(
            at,
            int(values[field_]) if field_ == "rssi" else values[field_],
            metric_key=metric,
            source_unit=unit,
            sequence=sequence,
        )
        for field_, metric, unit in LEGACY_FIELDS
    ]


def legacy_values(index: int) -> dict[str, float]:
    return {
        "temp_c": 24.0 + 0.1 * index,
        "ph": 7.0 + 0.01 * index,
        "do_mg_l": 6.0 + 0.05 * index,
        "turbidity_ntu": 3.0 + index,
        "salinity_ppt": 11.5 + 0.1 * index,
        "battery_v": 3.8 - 0.01 * index,
        "rssi": float(-60 - index),
    }


def readings_bodies(start: datetime, count: int) -> list[str]:
    return [
        publish(
            provider_observations(
                index,
                start + timedelta(milliseconds=250 * (index + 1)),
                legacy_values(index),
                100 + index,
            ),
            received_at=start + timedelta(milliseconds=250 * (index + 1)) + RECEIVE_DELAY,
        )
        for index in range(count)
    ]


# --- G2 ------------------------------------------------------------------------------------------


async def test_gate2_a_principal_that_is_not_an_enabled_credential_is_rejected_and_never_written(
    local: ProviderLocal,
) -> None:
    at = recent()
    unknown = publish(
        [reading(at, 20.0, sequence=1)],
        received_at=at + RECEIVE_DELAY,
        principal_id=UNKNOWN_FINGERPRINT,
    )
    iam_principal = publish(
        [reading(at, 21.0, sequence=2)],
        received_at=at + RECEIVE_DELAY,
        principal_id="AIDAJQABLZS4A3QDU576Q",
    )
    enabled = publish([reading(at, 22.0, sequence=3)], received_at=at + RECEIVE_DELAY)
    after_revoke = publish(
        [reading(at + timedelta(seconds=1), 23.0, sequence=4)],
        received_at=at + timedelta(seconds=1) + RECEIVE_DELAY,
    )
    local.send(unknown)
    local.send(iam_principal)
    local.send(enabled)

    async with local.worker() as wait_handled:
        await wait_handled(2, category="rejected")
        await wait_handled(1, category="processed")
        local.subject.put(
            certificate_binding_to_item(
                binding(status=CredentialStatus.REVOKED), local.subject.integrations.keys
            )
        )
        local.send(after_revoke)
        await wait_handled(3, category="rejected")

    assert await local.drained()
    assert local.denied("credential_mismatch") == 2
    assert local.denied("credential_inactive") == 1
    ((_measurement, _tags, observed), fields), *rest = local.observations().items()
    assert rest == [] and observed == at and fields["value"] == 22.0
    assert await quarantine_rows(local.tables) == []
    assert [local.completion(body) is None for body in (unknown, iam_principal, after_revoke)] == [
        True,
        True,
        True,
    ]


# --- G3 ------------------------------------------------------------------------------------------


async def test_gate3_no_cross_tenant_claim_and_forged_envelopes_are_fenced(
    local: ProviderLocal,
) -> None:
    at = recent()
    keys = local.subject.integrations.keys
    foreign_fingerprint = "ff" * 32
    local.subject.put(
        certificate_binding_to_item(
            binding(certificate_fingerprint=foreign_fingerprint, tenant_id=OTHER_TENANT), keys
        )
    )
    claimed = publish(
        [reading(at, 30.0, sequence=1)],
        received_at=at + RECEIVE_DELAY,
        principal_id=foreign_fingerprint,
    )
    ours = publish([reading(at, 20.0, sequence=2)], received_at=at + RECEIVE_DELAY)
    genuine = replay_envelope(
        [observation_of(at, 20.0)], original="ing_" + "4" * 32, received_at=at + RECEIVE_DELAY
    )
    mismatched_di = genuine.model_copy(
        update={"ingress_id": "ing_" + "5" * 32, "device_integration_id": OTHER_INTEGRATION}
    )
    unverified = genuine.model_copy(
        update={"ingress_id": "ing_" + "6" * 32, "tenant_id": OTHER_TENANT}
    )
    local.send(claimed)
    local.send(ours)
    local.send(mismatched_di.to_json())
    local.send(unverified.to_json())

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")
        await wait_handled(1, category="rejected")
        await wait_handled(1, outcome="fenced")
        await wait_for(lambda: in_dlq(local, 1), "the unverified forged envelope in the DLQ")

    assert local.denied("credential_mismatch") == 1
    ((_measurement, tags, _at), fields), *rest = local.observations().items()
    assert rest == [] and dict(tags)["tenant_id"] == TENANT and fields["value"] == 20.0
    assert local.completion(claimed) is None
    rows = await quarantine_rows(local.tables)
    assert sorted(r.kind.value for r in rows) == ["fenced_message", "fenced_observation"]
    assert {r.reason for r in rows} == {"fenced_integration_mismatch"}
    assert {r.ingress_id for r in rows} == {mismatched_di.ingress_id}
    assert await quarantine_rows(local.tables, OTHER_TENANT) == []
    assert (await state_rows(local.tables, tenant=OTHER_TENANT))["connector"] is None
    assert [letter.body for letter in local.dead_letters()] == [unverified.to_json()]
    assert local.state.idle
    assert local.metrics.total("ingress_messages_total", outcome="fenced") == 1
    assert (
        local.metrics.total(
            "ingress_messages_total", outcome="permanent", category="fenced_unverified"
        )
        == 1
    )


async def test_gate3_a_non_replay_internal_envelope_is_never_written(local: ProviderLocal) -> None:
    at = recent()
    forged = replay_envelope(
        [observation_of(at, 20.0)],
        original="ing_" + "4" * 32,
        received_at=at + RECEIVE_DELAY,
        replay=False,
        replay_of=None,
    )
    local.send(forged.to_json())

    async with local.worker() as wait_handled:
        await wait_handled(1, outcome="permanent", category="envelope_invalid")
        await wait_for(lambda: in_dlq(local, 1), "the forged envelope in the DLQ")

    assert local.observations() == {}
    assert await quarantine_rows(local.tables) == []
    assert [letter.body for letter in local.dead_letters()] == [forged.to_json()]


# --- G4 ------------------------------------------------------------------------------------------


async def test_gate4_ownership_comes_only_from_the_mapping(local: ProviderLocal) -> None:
    at = recent()
    claims = (
        "tenant_id",
        "site_id",
        "asset_id",
        "deployment_id",
        "device_id",
        "device_integration_id",
    )
    claimed_top = [
        publish([reading(at, 1.0)], received_at=at + RECEIVE_DELAY, extra={claim: "x-1"})
        for claim in claims
    ]
    claimed_nested = [
        publish([reading(at, 1.0, **{claim: "x-1"})], received_at=at + RECEIVE_DELAY)
        for claim in claims
    ]
    foreign = [
        publish(
            [reading(at, 1.0), reading(at, 1.5, component_id=component)],
            received_at=at + RECEIVE_DELAY,
        )
        for component in (OTHER_COMPONENT, "cmp_" + "e" * 32)
    ]
    extra_field = publish(
        [reading(at, 1.0)], received_at=at + RECEIVE_DELAY, extra={"pond_id": "x-1"}
    )
    genuine = publish([reading(at, 2.0, sequence=1)], received_at=at + RECEIVE_DELAY)
    for body in (*claimed_top, *claimed_nested, *foreign, extra_field, genuine):
        local.send(body)
    total = len(claimed_top) + len(claimed_nested) + len(foreign) + 1

    async with local.worker() as wait_handled:
        await wait_handled(total, outcome="fenced")
        await wait_handled(1, category="processed")

    assert await local.drained()
    rows = await quarantine_rows(local.tables)
    assert {r.kind for r in rows} == {QuarantineEntryKind.FENCED_MESSAGE}
    assert {r.reason for r in rows} == {
        "fenced_payload_ownership_field",
        "fenced_payload_invalid",
    }
    assert sum(r.reason == "fenced_payload_ownership_field" for r in rows) == len(
        claimed_top
    ) + len(claimed_nested)
    assert sum(r.reason == "fenced_payload_invalid" for r in rows) == len(foreign) + 1
    ((_measurement, tags, _at), fields), *rest = local.observations().items()
    assert rest == [] and fields["value"] == 2.0
    assert dict(tags)["component_id"] == COMPONENT

    envelope_ = replay_envelope(
        [observation_of(at, 3.0, component_id=OTHER_COMPONENT)],
        original="ing_" + "4" * 32,
        received_at=at + RECEIVE_DELAY,
        ingress_id="ing_" + "7" * 32,
    )
    local.send(envelope_.to_json())
    async with local.worker() as wait_handled:
        await wait_handled(2, category="processed")
    (row,) = [
        r for r in await quarantine_rows(local.tables) if r.ingress_id == envelope_.ingress_id
    ]
    assert (row.kind, row.reason) == (QuarantineEntryKind.OBSERVATION, "component_not_owned")
    assert len(local.observations()) == 1


# --- G5 ------------------------------------------------------------------------------------------


async def test_gate5_a_redelivered_publish_keeps_the_first_received_at_and_writes_one_point(
    local: ProviderLocal,
) -> None:
    at = recent()
    first_received = at + RECEIVE_DELAY
    document = [reading(at, 20.0, sequence=1)]
    first = publish(document, received_at=first_received)
    redelivered = publish(document, received_at=first_received + timedelta(seconds=45))
    assert ingress_of(first) == ingress_of(redelivered)
    event_id = observation_event_id(TENANT, COMPONENT, "water.temperature", at)
    local.send(first)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")
        before = await local.durable(first)
        local.send(redelivered)
        await wait_handled(1, category="duplicate")
        local.send(first)
        await wait_handled(2, category="duplicate")

    assert await local.drained()
    assert v2_received_at_ns(local.bucket) == {event_id: ns(first_received)}
    assert await local.durable(first) == before
    assert len(local.observations()) == 1
    assert local.metrics.total("ingress_observations_total", result="accepted") == 1
    completion = local.completion(redelivered)
    assert completion is not None and completion["outcome"] == "processed"


# --- G6 ------------------------------------------------------------------------------------------


async def reset_worker_rows(local_: ProviderLocal, bodies: Sequence[str]) -> None:
    forget_completions(local_, bodies)
    client = dynamodb_client()
    keys = local_.subject.integrations.keys
    for key in (
        keys.component_ingest_state(COMPONENT),
        keys.device_ingest_state(DEVICE),
        keys.connector_health(ACCOUNT),
        *(
            {"PK": keys.quarantine_partition(TENANT), "SK": row.entry_key}
            for row in await quarantine_rows(local_.tables)
        ),
    ):
        client.delete_item(
            TableName=local_.tables.domain, Key=local_.subject.integrations.serialize_item(key)
        )


async def snapshot(local_: ProviderLocal, bucket: str) -> dict[str, Any]:
    return {
        "points": points(bucket),
        "state": await state_rows(local_.tables),
        "quarantine": sorted(
            (r.entry_key, r.reason, r.status.value) for r in await quarantine_rows(local_.tables)
        ),
    }


async def test_gate6_redelivery_and_shuffling_converge_on_points_and_state(
    local: ProviderLocal, control_bucket: str
) -> None:
    start = recent()
    bodies = readings_bodies(start, 4)
    unknown = publish(
        [
            reading(
                start + timedelta(milliseconds=250),
                1.0,
                metric_key="water.unknown",
                sequence=100,
            )
        ],
        received_at=start + RECEIVE_DELAY,
    )
    bodies.append(unknown)
    for body in bodies:
        local.send(body)
    async with local.worker() as wait_handled:
        await wait_handled(5, outcome="processed")
    ordered = await snapshot(local, local.bucket)

    await reset_worker_rows(local, bodies)
    deliveries = [*bodies, *bodies, bodies[1]]
    random.Random(11).shuffle(deliveries)
    for body in deliveries:
        local.send(body)
    async with local.worker(influxdb_bucket_raw=control_bucket) as wait_handled:
        await wait_handled(5 + len(deliveries), outcome="processed")
    shuffled = await snapshot(local, control_bucket)

    assert measurements(ordered["points"]) == {OBSERVATION_MEASUREMENT: 28}
    assert shuffled["points"] == ordered["points"]
    assert ordered["state"]["component"]["last_observed_sequence"] == 103
    assert ordered["state"]["device"] is not None and ordered["state"]["connector"] is not None
    assert shuffled["state"] == ordered["state"]
    assert len(ordered["quarantine"]) == 1
    assert shuffled["quarantine"] == ordered["quarantine"]


# --- G7 ------------------------------------------------------------------------------------------


def stream_settings(local_: ProviderLocal, stream: IngestionStream, **overrides: Any) -> Any:
    return local_.settings(
        telemetry_stream_name=stream.name,
        kinesis_endpoint_url=kinesis_client().meta.endpoint_url,
        **overrides,
    )


async def run_replay(settings: Any, *argv: str) -> tuple[int, list[dict[str, Any]]]:
    out = io.StringIO()
    code = await asyncio.to_thread(
        telemetry_replay.main,
        list(argv),
        settings=settings,
        s3_client=s3_client(),
        kinesis_client=kinesis_client(),
        out=out,
        err=io.StringIO(),
    )
    return code, [json.loads(line) for line in out.getvalue().splitlines()]


async def test_gate7_influx_outage_dead_letters_and_the_replay_reproduces_the_baseline(
    local: ProviderLocal, control_bucket: str, ingestion_stream: IngestionStream
) -> None:
    bodies = readings_bodies(recent(), 2)
    for body in bodies:
        local.send(body)
    influx_url = urlparse(influx_settings().url)
    with ToggleableTcpProxy(influx_url.hostname or "127.0.0.1", influx_url.port or 8086) as proxy:
        proxy.down()
        async with local.worker(influxdb_url=proxy.url, telemetry_ingest_retry_attempts=3):
            await wait_for(lambda: in_dlq(local, 2), "both records dead-lettered")
        assert local.state.idle
        assert local.handled(outcome="processed") == 0
        assert local.metrics.total("ingress_write_failures_total", retryable="true") >= 2 * 3
        assert await quarantine_rows(local.tables) == []
        dead = [letter.body for letter in local.dead_letters()]
        assert sorted(dead) == sorted(bodies)

        proxy.up()
        settings = stream_settings(local, ingestion_stream, influxdb_url=proxy.url)
        code, lines = await run_replay(settings, "dead-letters")
        assert code == 0 and lines[-1]["planned"] == 2 and lines[-1]["replayed"] == 0
        assert len(local.dead_letters()) == 2
        assert stream_records(kinesis_client(), ingestion_stream.name, wait=0) == []

        code, lines = await run_replay(settings, "dead-letters", "--apply")
        assert code == 0 and lines[-1]["replayed"] == 2 and lines[-1]["failed"] == 0
        assert local.dead_letters() == []
        replayed = stream_records(kinesis_client(), ingestion_stream.name, expected=2)
        assert sorted(item.body for item in replayed) == sorted(bodies)
        assert {item.partition_key for item in replayed} == {INTEGRATION}
        for item in replayed:
            local.send(item.body)
        async with local.worker(influxdb_url=proxy.url) as wait_handled:
            await wait_handled(2, outcome="processed")
        assert await local.drained()

    forget_completions(local, dead)
    for body in dead:
        local.send(body)
    async with local.worker(influxdb_bucket_raw=control_bucket) as wait_handled:
        await wait_handled(4, outcome="processed")
    expected = points(control_bucket)
    assert measurements(expected) == {OBSERVATION_MEASUREMENT: 14}
    assert points(local.bucket) == expected


# --- G8 ------------------------------------------------------------------------------------------


async def test_gate8_unresolved_deployment_is_quarantined_then_replayed_into_event_time(
    local: ProviderLocal, monkeypatch: pytest.MonkeyPatch, ingestion_stream: IngestionStream
) -> None:
    remove_deployments(local)
    at = recent()
    first_received = at + RECEIVE_DELAY
    body = publish([reading(at, 22.5, sequence=7)], received_at=first_received)
    first_id = ingress_of(body)
    local.send(body)

    monkeypatch.setattr(telemetry_composition, "DynamoQuarantineRepository", _FailFirstPut)
    _FailFirstPut.failures = 1
    async with local.worker() as wait_handled:
        await wait_handled(1, outcome="retry", category="store_unavailable")
        assert await quarantine_rows(local.tables) == []
        assert not local.state.idle, "completed before the row was stored"
        await wait_handled(1, outcome="processed")
    assert local.state.idle
    (row,) = await quarantine_rows(local.tables)
    assert (row.kind, row.reason, row.status) == (
        QuarantineEntryKind.OBSERVATION,
        "deployment_unresolved",
        QuarantineEntryStatus.OPEN,
    )
    assert row.replayable is True and row.received_at == first_received
    health = (await state_rows(local.tables))["connector"]
    assert health is not None and health["last_quarantine_reason"] == "deployment_unresolved"
    assert local.observations() == {}

    earlier = DEPLOYMENT.model_copy(
        update={"ended_at": at + timedelta(seconds=30), "status": DeploymentStatus.ENDED}
    )
    later = DEPLOYMENT.model_copy(
        update={
            "deployment_id": "dep_" + "e" * 32,
            "asset_id": "ast_" + "e" * 32,
            "started_at": at + timedelta(seconds=30),
        }
    )
    for form in ("mirror", "history"):
        local.subject.put(deployment_to_item(earlier, form=form))
    for form in ("mirror", "history", "current"):
        local.subject.put(deployment_to_item(later, form=form))
    out = io.StringIO()
    code = await asyncio.to_thread(
        telemetry_quarantine.main,
        ["replay", "--tenant", TENANT, "--entry", row.entry_key, "--apply"],
        settings=stream_settings(local, ingestion_stream),
        dynamodb_client=dynamodb_client(),
        kinesis_client=kinesis_client(),
        metrics=_NullMetrics(),
        out=out,
        err=io.StringIO(),
    )
    assert code == 0, out.getvalue()
    ((partition_key, replay_body),) = stream_records(
        kinesis_client(), ingestion_stream.name, expected=1
    )
    assert partition_key == INTEGRATION
    replay = IngressEnvelope.model_validate_json(replay_body)
    assert (replay.replay, replay.replay_of, replay.received_at) == (
        True,
        first_id,
        first_received,
    )
    assert replay.mapping_versions == row.mapping_versions
    local.send(replay_body)
    async with local.worker() as wait_handled:
        await wait_handled(2, outcome="processed")

    replayed = await DynamoQuarantineRepository(
        local.tables.domain, dynamodb_client()
    ).get_quarantine_entry(TENANT, row.entry_key)
    assert replayed is not None and replayed.status == QuarantineEntryStatus.REPLAYED
    assert replayed.replayed_ingress_id == replay.ingress_id
    ((measurement, tags, _time), fields_), *rest = points(local.bucket).items()
    assert rest == [] and measurement == OBSERVATION_MEASUREMENT
    tag_map = dict(tags)
    assert (tag_map["deployment_id"], tag_map["site_id"], tag_map["asset_id"]) == (
        DEPLOYMENT.deployment_id,
        DEPLOYMENT.site_id,
        DEPLOYMENT.asset_id,
    )
    assert fields_["event_id"] == observation_event_id(TENANT, COMPONENT, "water.temperature", at)
    assert fields_["received_at_ns"] == ns(first_received)
    assert "replay" in json.loads(fields_["quality_flags_json"])
    versions = row.mapping_versions
    assert (fields_["catalog_version"], fields_["quality_policy_version"]) == (
        versions.catalog_version,
        versions.quality_policy_version,
    )
    assert fields_["unit_mapping_version"] == versions.unit_mapping_version
    assert fields_["value"] == 22.5 and fields_["sequence"] == 7


# --- G9 ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case", ["integration_decommissioned", "account_revoked", "integration_mismatch", "suspended"]
)
async def test_gate9_terminal_fences_persist_rows_and_temporary_fences_retry(
    local: ProviderLocal, case: str
) -> None:
    at = recent()
    observations = [
        observation_of(at, 20.0, sequence=1),
        observation_of(at + timedelta(seconds=1), 20.5),
    ]
    queued = replay_envelope(
        observations, original="ing_" + "4" * 32, received_at=at + RECEIVE_DELAY
    )
    later = publish([reading(at, 21.0, sequence=9)], received_at=at + RECEIVE_DELAY)
    if case == "integration_decommissioned":
        await local.decommission()
    elif case == "account_revoked":
        current = await local.subject.integrations.get_integration_account(TENANT, ACCOUNT)
        assert current is not None
        await local.subject.integrations.transition_integration_account(
            TENANT,
            ACCOUNT,
            IntegrationAccountStatus.REVOKED,
            expected_version=current.version,
            updated_at=datetime.now(UTC),
            audit=AUDIT,
        )
    elif case == "integration_mismatch":
        queued = queued.model_copy(update={"device_integration_id": OTHER_INTEGRATION})
    else:
        local.subject.put(device_v2_to_item(device(status=DeviceStatus.SUSPENDED, version=2)))
    local.send(queued.to_json())

    if case == "suspended":
        async with local.worker() as wait_handled:
            await wait_handled(2, outcome="retry", category="deferred")
            assert await quarantine_rows(local.tables) == []
            assert local.observations() == {}
            assert local.dead_letters() == []
            local.subject.put(device_v2_to_item(device(status=DeviceStatus.ACTIVE, version=3)))
            await wait_handled(1, outcome="processed")
        assert local.metrics.total("ingress_deferred_total", reason="device_not_active") >= 2
        assert len(local.observations()) == 2
        assert local.state.idle
        return

    async with local.worker() as wait_handled:
        await wait_handled(1, outcome="fenced")
        if case in ("integration_decommissioned", "account_revoked"):
            local.send(later)
            await wait_handled(1, category="rejected")
    assert local.state.idle
    rows = await quarantine_rows(local.tables)
    assert sorted(r.kind.value for r in rows) == [
        "fenced_message",
        "fenced_observation",
        "fenced_observation",
    ]
    assert {r.reason for r in rows} == {f"fenced_{case}"}
    observation_rows = [r for r in rows if r.kind == QuarantineEntryKind.FENCED_OBSERVATION]
    assert all(r.replayable for r in observation_rows)
    assert sorted(
        SourceObservation.model_validate_json(r.source_observation_json or "").model_dump_json()
        for r in observation_rows
    ) == sorted(o.model_dump_json() for o in queued.observations)
    assert local.observations() == {}
    state = await state_rows(local.tables)
    assert state == {"component": None, "device": None, "connector": None}


# --- G10 -----------------------------------------------------------------------------------------


async def test_gate10_sequence_truth_table_end_to_end_and_marks_never_pass_the_first_receipt(
    local: ProviderLocal,
) -> None:
    t0 = recent()
    t1, t2, t3, t4 = (t0 + timedelta(seconds=s) for s in (10, 20, 30, 40))
    future = datetime.now(UTC).replace(microsecond=0) + timedelta(days=1)
    requests: list[tuple[list[tuple[datetime, int]], list[str]]] = [
        ([(t1, 1), (t2, 2)], ["first", "contiguous"]),
        ([(t3, 5)], ["gap"]),
        ([(t3, 5)], ["duplicate"]),
        ([(t4, 3)], ["regression"]),
        ([(t4, 4)], ["late"]),
        ([(t0, 9)], ["late"]),
    ]
    received = [t0 + timedelta(seconds=60 + index) for index in range(len(requests) + 1)]
    bodies = [
        publish(
            [reading(o, 20.0 + s + index / 100, sequence=s) for o, s in pairs],
            received_at=received[index],
        )
        for index, (pairs, _events) in enumerate([*requests, ([(future, 100)], [])])
    ]

    async with local.worker() as wait_handled:
        for index, (_pairs, events) in enumerate(requests, start=1):
            local.send(bodies[index - 1])
            await wait_handled(index, category="processed")
            observed = [
                labels["event"] for labels in local.metrics.labels("ingress_sequence_events_total")
            ]
            assert observed[-len(events) :] == events, (index, observed)
        mark_before_future = await state_rows(local.tables)
        assert mark_before_future["component"]["last_observed_at"] == t4
        assert mark_before_future["component"]["last_observed_sequence"] == 4

        local.send(bodies[-1])
        await wait_handled(len(requests) + 1, category="processed")
        settled = await state_rows(local.tables)
        assert (
            settled["component"]["last_observed_at"],
            settled["component"]["last_observed_sequence"],
        ) == (t4, 4)
        newest = max(received)
        assert settled["component"]["last_received_at"] == newest
        assert settled["device"]["last_received_at"] == newest

        replay = replay_envelope(
            [observation_of(t4 + timedelta(seconds=5), 20.0, sequence=50)],
            original=ingress_of(bodies[0]),
            received_at=received[0],
            ingress_id="ing_" + "8" * 32,
        )
        local.send(bodies[0])
        local.send(replay.to_json())
        await wait_handled(len(requests) + 3, outcome="processed")
    assert await state_rows(local.tables) == settled


@pytest.mark.parametrize(
    ("name", "current", "pairs", "expected"), TRUTH_TABLE, ids=[row[0] for row in TRUTH_TABLE]
)
async def test_gate10_truth_table_vectors_hold_end_to_end(
    local: ProviderLocal,
    name: str,
    current: Any,
    pairs: list[tuple[datetime, int]],
    expected: tuple[Any, ...],
) -> None:
    base = recent()

    def rebase(value: datetime) -> datetime:
        return base + (value - VECTOR_T0)

    if current is not None:
        seeded = current.model_copy(
            update={
                "last_observed_at": None
                if current.last_observed_at is None
                else rebase(current.last_observed_at)
            }
        )
        local.subject.put(component_ingest_state_to_item(seeded))
    observations = [
        reading(rebase(observed_at), 20.0, sequence=sequence, metric_key=metric, source_unit=unit)
        for index, (observed_at, sequence) in enumerate(pairs)
        for metric, unit in [LEGACY_FIELDS[index % len(LEGACY_FIELDS)][1:]]
    ]
    local.send(publish(observations, received_at=base + RECEIVE_DELAY))
    async with local.worker() as wait_handled:
        await wait_handled(1, outcome="processed")
    got = {
        event: local.metrics.total("ingress_sequence_events_total", event=event)
        for event in {
            labels["event"] for labels in local.metrics.labels("ingress_sequence_events_total")
        }
    }
    want: dict[str, int] = {}
    for event in expected:
        want[event.value] = want.get(event.value, 0) + 1
    assert got == want, name


# --- G12 -----------------------------------------------------------------------------------------


async def test_gate12_no_secret_or_raw_identifier_in_logs_bodies_or_rows(
    local: ProviderLocal, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    caplog.set_level(logging.DEBUG, logger="limnopulse")
    remove_deployments(local)
    sentinel = "SENTINEL-g12-do-not-echo"
    at = recent()
    accepted = publish(
        [reading(at, 1.0, sequence=1), reading(at, 2.0, metric_key="water.unknown")],
        received_at=at + RECEIVE_DELAY,
    )
    forged = publish(
        [reading(at, 3.0)], received_at=at + RECEIVE_DELAY, principal_id=OTHER_FINGERPRINT
    )
    local.send(accepted)
    local.send(forged)
    local.send("not json " + sentinel)

    async with local.worker() as wait_handled:
        await wait_handled(1, category="processed")
        await wait_handled(1, category="rejected")
        await wait_for(lambda: in_dlq(local, 1), "the bad body in the DLQ")

    forbidden = (FINGERPRINT, OTHER_FINGERPRINT, THING, EXTERNAL_DEVICE, sentinel)
    quarantine = raw_items(local.tables, f"QUARANTINE#{TENANT}")
    health = raw_items(local.tables, f"INTEGRATION_ACCOUNT#{ACCOUNT}")
    assert quarantine and health
    surfaces = {
        "logs": caplog.text,
        "quarantine rows": json.dumps(quarantine),
        "connector health": json.dumps(health),
        "metrics": json.dumps(local.metrics.records),
    }
    for surface, text in surfaces.items():
        for value in forbidden:
            assert value not in text, (surface, value[:6])
    assert caplog.records, "nothing was logged: the scan would be vacuous"
    for record in local.metrics.records:
        allowed = INGEST_METRICS[record["metric"]]
        assert set(record["labels"]) == set(allowed), record
        for label, value in record["labels"].items():
            assert value in allowed[label], record
