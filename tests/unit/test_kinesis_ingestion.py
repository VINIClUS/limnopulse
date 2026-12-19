import threading
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

from limnopulse_core.adapters.kinesis_ingestion import KinesisIngressStream
from limnopulse_core.core.errors import IngressRecordTooLarge, IngressStreamError
from limnopulse_core.domain.ingestion import MAX_INGRESS_RECORD_BYTES
from limnopulse_core.repositories.ingestion import IngressRecordProducer
from tests.support.ingestion_contract_kits import (
    EMOJI,
    INGRESS_STREAM_CONTRACT,
    INTEGRATION,
    kit_ids,
)

STREAM = "limnopulse-telemetry"
SENTINEL = "SENTINEL-kinesis-body-must-not-leak"


class StubKinesis:
    def __init__(self) -> None:
        self.calls: list[tuple[dict[str, Any], threading.Thread]] = []
        self.failures: list[BaseException] = []
        self.response: dict[str, Any] | None = None

    def put_record(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append((kwargs, threading.current_thread()))
        if self.failures:
            raise self.failures.pop(0)
        if self.response is not None:
            return self.response
        return {"SequenceNumber": f"{len(self.calls):056d}", "ShardId": "shardId-000000000000"}


class KitSubject:
    def __init__(self) -> None:
        self.client = StubKinesis()
        self.producer = KinesisIngressStream(client=self.client, stream_name=STREAM)

    def fail_next(self, operation: str, exc: BaseException) -> None:
        assert operation == "put"
        self.client.failures.append(exc)

    def produced(self) -> list[tuple[str, str]]:
        return [
            (kwargs["Data"].decode("utf-8"), kwargs["PartitionKey"])
            for kwargs, _ in self.client.calls
        ]


@pytest.fixture
def client() -> StubKinesis:
    return StubKinesis()


@pytest.fixture
def stream(client: StubKinesis) -> KinesisIngressStream:
    return KinesisIngressStream(client=client, stream_name=STREAM)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", INGRESS_STREAM_CONTRACT, ids=kit_ids(INGRESS_STREAM_CONTRACT))
async def test_the_adapter_passes_the_stream_contract_kit(scenario: Any) -> None:
    await scenario(KitSubject())


def test_the_adapter_implements_the_producer_port_with_keyword_only_arguments(
    client: StubKinesis,
) -> None:
    with pytest.raises(TypeError):
        KinesisIngressStream(client, STREAM)  # type: ignore[misc]

    assert isinstance(
        KinesisIngressStream(client=client, stream_name=STREAM), IngressRecordProducer
    )


@pytest.mark.asyncio
async def test_put_sends_the_utf8_body_under_the_partition_key_off_the_event_loop(
    client: StubKinesis, stream: KinesisIngressStream
) -> None:
    sequence = await stream.put(f"{EMOJI}-é", partition_key=INTEGRATION)

    ((kwargs, thread),) = client.calls
    assert kwargs == {
        "StreamName": STREAM,
        "Data": f"{EMOJI}-é".encode(),
        "PartitionKey": INTEGRATION,
    }
    assert thread is not threading.current_thread()
    assert sequence == f"{1:056d}"


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [{}, {"SequenceNumber": ""}, {"SequenceNumber": None}])
async def test_a_response_without_a_sequence_number_is_a_retryable_stream_error(
    client: StubKinesis, stream: KinesisIngressStream, response: dict[str, Any]
) -> None:
    client.response = response

    with pytest.raises(IngressStreamError) as raised:
        await stream.put("{}", partition_key=INTEGRATION)

    assert raised.value.retryable is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "PutRecord"),
        ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "PutRecord"),
        EndpointConnectionError(endpoint_url="http://kinesis.invalid"),
        ReadTimeoutError(endpoint_url="http://kinesis.invalid"),
    ],
    ids=["throttled", "missing-stream", "endpoint", "timeout"],
)
async def test_botocore_errors_become_retryable_stream_errors_without_the_payload(
    client: StubKinesis, stream: KinesisIngressStream, error: BaseException
) -> None:
    client.failures.append(error)

    with pytest.raises(IngressStreamError) as raised:
        await stream.put(SENTINEL, partition_key=SENTINEL)

    assert raised.value.retryable is True
    assert raised.value.__cause__ is error
    assert SENTINEL not in str(raised.value)
    assert str(raised.value).startswith("Kinesis put failed (")
    assert len(client.calls) == 1


@pytest.mark.asyncio
async def test_a_client_error_names_only_its_code(
    client: StubKinesis, stream: KinesisIngressStream
) -> None:
    client.failures.append(
        ClientError({"Error": {"Code": "KMSThrottlingException", "Message": SENTINEL}}, "PutRecord")
    )

    with pytest.raises(
        IngressStreamError, match=r"^Kinesis put failed \(KMSThrottlingException\)$"
    ):
        await stream.put("{}", partition_key=INTEGRATION)


@pytest.mark.asyncio
async def test_an_error_that_is_not_botocore_passes_through_unchanged(
    client: StubKinesis, stream: KinesisIngressStream
) -> None:
    injected = RuntimeError("a bug")
    client.failures.append(injected)

    with pytest.raises(RuntimeError) as raised:
        await stream.put("{}", partition_key=INTEGRATION)

    assert raised.value is injected
    assert len(client.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "key"),
    [
        ("x" * MAX_INGRESS_RECORD_BYTES, INTEGRATION),
        ("x" * (MAX_INGRESS_RECORD_BYTES - len(INTEGRATION) + 1), INTEGRATION),
        (EMOJI * (MAX_INGRESS_RECORD_BYTES // 4), INTEGRATION),
        ("{}", EMOJI * (MAX_INGRESS_RECORD_BYTES // 4 + 1)),
    ],
    ids=["body-at-limit-plus-key", "one-byte-over", "multibyte-over", "oversized-key"],
)
async def test_the_size_guard_counts_utf8_body_and_key_bytes_and_never_calls_kinesis(
    client: StubKinesis, stream: KinesisIngressStream, body: str, key: str
) -> None:
    with pytest.raises(IngressRecordTooLarge):
        await stream.put(body, partition_key=key)

    assert client.calls == []


@pytest.mark.asyncio
async def test_a_record_exactly_at_the_limit_is_sent(
    client: StubKinesis, stream: KinesisIngressStream
) -> None:
    body = "x" * (MAX_INGRESS_RECORD_BYTES - len(INTEGRATION))

    await stream.put(body, partition_key=INTEGRATION)

    assert len(client.calls) == 1


@pytest.mark.asyncio
async def test_an_empty_partition_key_is_refused_before_the_call(
    client: StubKinesis, stream: KinesisIngressStream
) -> None:
    with pytest.raises(IngressRecordTooLarge):
        await stream.put("{}", partition_key="")

    assert client.calls == []
