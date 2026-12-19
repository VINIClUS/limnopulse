"""Regressions for the P3-00 GREEN review findings (the approved P3-00 tests stay frozen)."""

import json
from datetime import datetime

import pytest
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError, EndpointConnectionError
from pydantic import ValidationError

from limnopulse_core.core.errors import IngressRecordTooLarge, IngressStreamError
from limnopulse_core.domain.ids import replay_ingress_id
from limnopulse_core.domain.ingestion import (
    MAX_INGRESS_RECORD_BYTES,
    ComponentMark,
    IngestMarks,
    IngressEnvelope,
    IngressFence,
    IngressFenceReason,
    QuarantineEntry,
    QuarantineEntryStatus,
    build_quarantine_entries,
    ingest_audit_item,
)
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    AUDIT,
    COMPONENT,
    DEVICE,
    OTHER_TENANT,
    RECEIVED,
    TENANT,
    component,
    device,
    device_integration,
    envelope,
    integration_account,
    source_observation,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.ingestion_fakes import (
    quarantine_subject,
    stream_subject,
    trusted_mapping_subject,
)

_SERIALIZER = TypeSerializer()


def _encode(values: dict) -> dict:
    return {key: _SERIALIZER.serialize(value) for key, value in values.items()}


@pytest.mark.asyncio
async def test_fence_verifies_the_envelope_tenants_account() -> None:
    # Tenant A's real account, but the identity resolves to a DI of tenant B.
    subject = trusted_mapping_subject()
    await subject.seed_account(integration_account())
    await subject.seed_device_integration(device_integration(tenant_id=OTHER_TENANT))
    await subject.seed_device(device(tenant_id=OTHER_TENANT))
    await subject.seed_component(component(tenant_id=OTHER_TENANT))

    assert await subject.mapping.fence(envelope()) == IngressFence(
        reason=IngressFenceReason.INTEGRATION_MISMATCH, account_verified=True
    )


def test_fence_verification_flag_is_required() -> None:
    with pytest.raises(ValidationError):
        IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED)  # type: ignore[call-arg]


def test_component_and_device_marks_need_a_device_id() -> None:
    with pytest.raises(ValidationError):
        IngestMarks(
            tenant_id=TENANT,
            device_id=None,
            integration_account_id=ACCOUNT,
            component_marks=(ComponentMark(component_id=COMPONENT, received_at=RECEIVED),),
        )
    assert IngestMarks(tenant_id=TENANT, device_id=DEVICE, integration_account_id=ACCOUNT)


def test_replay_of_needs_replay() -> None:
    with pytest.raises(ValidationError):
        envelope(replay_of="ing_" + "5" * 32)


# Dynamo fake ------------------------------------------------------------------------------------


def test_dynamo_fake_faults_by_operation_and_partition() -> None:
    client = IngestionDynamoClient()
    client.put_item(TableName="t", Item=_encode({"PK": "DEVICE#d1", "SK": "META"}))
    client.put_item(TableName="t", Item=_encode({"PK": "COMPONENT#c1", "SK": "META"}))
    error = EndpointConnectionError(endpoint_url="http://dynamodb.invalid")
    client.fail_next("get_item", error, pk_prefix="COMPONENT#")

    assert client.get_item(TableName="t", Key=_encode({"PK": "DEVICE#d1", "SK": "META"}))["Item"]
    with pytest.raises(EndpointConnectionError) as exc_info:
        client.get_item(TableName="t", Key=_encode({"PK": "COMPONENT#c1", "SK": "META"}))
    assert exc_info.value is error
    assert client.get_item(TableName="t", Key=_encode({"PK": "COMPONENT#c1", "SK": "META"}))["Item"]


def test_dynamo_fake_faults_writes_and_transactions() -> None:
    client = IngestionDynamoClient()
    error = ClientError({"Error": {"Code": "InternalServerError", "Message": "x"}}, "x")
    client.fail_next("transact_write_items", error)

    with pytest.raises(ClientError) as exc_info:
        client.transact_write_items(
            TransactItems=[{"Put": {"TableName": "t", "Item": _encode({"PK": "A", "SK": "B"})}}]
        )

    assert exc_info.value is error
    assert client.items == {}


def test_dynamo_fake_rejects_indexes_and_filters_after_limit() -> None:
    client = IngestionDynamoClient()
    for sk, status in (("1", "open"), ("2", "dismissed"), ("3", "open")):
        client.put_item(TableName="t", Item=_encode({"PK": "Q", "SK": sk, "status": status}))
    request = {
        "TableName": "t",
        "KeyConditionExpression": "PK = :pk AND SK > :sk_lower",
        "ExpressionAttributeValues": _encode({":pk": "Q", ":sk_lower": "0", ":open": "open"}),
        "ExpressionAttributeNames": {"#status": "status"},
        "FilterExpression": "#status = :open",
        "Limit": 2,
    }

    response = client.query(**request)

    # Limit applies before the filter: two evaluated, one returned, and a cursor.
    assert [item["SK"]["S"] for item in response["Items"]] == ["1"]
    assert response["LastEvaluatedKey"]["SK"]["S"] == "2"
    with pytest.raises(AssertionError):
        client.query(**{**request, "IndexName": "GSI1"})


def test_dynamo_fake_returns_attributes_only_when_asked() -> None:
    client = IngestionDynamoClient()
    update = {
        "TableName": "t",
        "Key": _encode({"PK": "A", "SK": "B"}),
        "UpdateExpression": "SET #v = :v",
        "ExpressionAttributeNames": {"#v": "v"},
        "ExpressionAttributeValues": _encode({":v": 1}),
    }

    assert client.update_item(**update) == {}
    new = client.update_item(**{**update, "ReturnValues": "ALL_NEW"})
    assert new["Attributes"]["v"]["N"] == "1"


def test_envelope_dumps_validate_back() -> None:
    message = envelope(replay=True, replay_of="ing_" + "5" * 32)

    assert IngressEnvelope.model_validate(message.model_dump()) == message
    assert IngressEnvelope.model_validate_json(message.model_dump_json()) == message
    assert '"schema":' in message.model_dump_json()


def test_quarantine_entry_payload_matches_its_kind_and_status() -> None:
    fence = IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)
    observation_row, summary = build_quarantine_entries(envelope(), fence=fence, now=RECEIVED)

    def rebuild(row: QuarantineEntry, **changes: object) -> None:
        QuarantineEntry.model_validate({**row.model_dump(), **changes})

    with pytest.raises(ValidationError):
        rebuild(observation_row, status=QuarantineEntryStatus.REPLAYED)
    with pytest.raises(ValidationError):
        rebuild(observation_row, replayed_ingress_id="ing_" + "5" * 32)
    with pytest.raises(ValidationError):
        rebuild(observation_row, envelope_excerpt_json="{}")
    with pytest.raises(ValidationError):
        rebuild(summary, envelope_excerpt_json=None)
    rebuild(
        observation_row,
        status=QuarantineEntryStatus.REPLAYED,
        replayed_ingress_id="ing_" + "5" * 32,
    )


def test_audit_items_and_replay_ids_refuse_bad_input() -> None:
    with pytest.raises(ValueError):
        ingest_audit_item(
            action="unknown.action",
            tenant_id=TENANT,
            resource_id="di_" + "a" * 32,
            before_status=None,
            after_status="active",
            context=AUDIT,
            now=datetime(2026, 10, 30, 12),
        )
    with pytest.raises(ValueError):
        replay_ingress_id([])


@pytest.mark.asyncio
async def test_fake_stream_returns_increasing_sequence_numbers_and_keeps_the_partition_key() -> (
    None
):
    subject = stream_subject()

    first = await subject.producer.put("a", partition_key="di_1")
    second = await subject.producer.put("b", partition_key="di_1")

    assert first < second
    assert subject.produced() == [("a", "di_1"), ("b", "di_1")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "partition_key"),
    [
        ("x" * MAX_INGRESS_RECORD_BYTES, "di_1"),
        ("x", ""),
    ],
    ids=["over-the-record-limit", "no-partition-key"],
)
async def test_fake_stream_refuses_records_the_service_would_refuse(
    body: str, partition_key: str
) -> None:
    subject = stream_subject()

    with pytest.raises(IngressRecordTooLarge):
        await subject.producer.put(body, partition_key=partition_key)

    assert subject.produced() == []


@pytest.mark.asyncio
async def test_fake_stream_faults_surface_the_injected_error() -> None:
    subject = stream_subject()
    error = IngressStreamError("throttled", retryable=True)
    subject.fail_next("put", error)

    with pytest.raises(IngressStreamError) as exc_info:
        await subject.producer.put("a", partition_key="di_1")

    assert exc_info.value is error
    assert await subject.producer.put("a", partition_key="di_1")


@pytest.mark.asyncio
async def test_fake_quarantine_rejects_an_empty_limit() -> None:
    subject = quarantine_subject()

    with pytest.raises(ValueError):
        await subject.repository.list_quarantine_entries(TENANT, after_sk=None, limit=0)


def test_dynamo_fake_rejects_unused_placeholders_and_logs_consistency() -> None:
    client = IngestionDynamoClient()
    with pytest.raises(AssertionError):
        client.put_item(
            TableName="t",
            Item=_encode({"PK": "A", "SK": "B"}),
            ConditionExpression="attribute_not_exists(PK)",
            ExpressionAttributeNames={"#unused": "x"},
        )
    with pytest.raises(AssertionError):
        client.update_item(
            TableName="t",
            Key=_encode({"PK": "A", "SK": "B"}),
            UpdateExpression="ADD n :one",
            ExpressionAttributeValues=_encode({":one": 1}),
        )

    client.get_item(TableName="t", Key=_encode({"PK": "A", "SK": "B"}), ConsistentRead=True)
    client.get_item(TableName="t", Key=_encode({"PK": "C", "SK": "B"}))

    assert client.reads == [("get_item", "A", True), ("get_item", "C", False)]


def test_fence_rows_bound_oversized_observations() -> None:
    # A valid observation can serialize beyond 2048 bytes (StrictInt has no size bound).
    huge = source_observation(value=10**3000)
    small = source_observation()
    fence = IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)

    rows = build_quarantine_entries(envelope(observations=[huge, small]), fence=fence, now=RECEIVED)

    oversized, regular = rows[0], rows[1]
    assert len(oversized.source_observation_json.encode("utf-8")) <= 2_048
    assert (oversized.truncated, oversized.replayable) == (True, False)
    json.loads(oversized.source_observation_json)  # still valid JSON
    assert (regular.truncated, regular.replayable) == (False, True)


# Orchestrator PR audit (21a3fd9) --------------------------------------------------------------


def test_fake_faults_reject_unknown_operations() -> None:
    subject = quarantine_subject()

    with pytest.raises(ValueError):
        subject.fail_next("get_credential_typo", RuntimeError("x"))
    subject.fail_next("get_component", RuntimeError("x"))


def test_dynamo_transaction_fault_matches_any_item() -> None:
    client = IngestionDynamoClient()
    error = EndpointConnectionError(endpoint_url="http://dynamodb.invalid")
    client.fail_next("transact_write_items", error, pk_prefix="AUDIT#")

    with pytest.raises(EndpointConnectionError) as exc_info:
        client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": "t", "Item": _encode({"PK": "TENANT#t", "SK": "A"})}},
                {"Put": {"TableName": "t", "Item": _encode({"PK": "AUDIT#t", "SK": "B"})}},
            ]
        )

    assert exc_info.value is error
    assert client.items == {}
