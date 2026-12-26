import inspect
from collections.abc import Mapping
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_health_evidence import DynamoHealthEvidenceReader
from limnopulse_core.repositories.health_evidence import HealthEvidenceReader
from tests.support.health_evidence import DEVICE, TENANT
from tests.support.health_evidence_kits import HEALTH_EVIDENCE_CONTRACT, HealthEvidenceCase
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient


class FakeSubject:
    def __init__(self) -> None:
        self.client = IngestionDynamoClient()
        self.reader = DynamoHealthEvidenceReader("LimnopulseDomain", self.client)

    def seed(self, item: Mapping[str, Any]) -> None:
        self.client.seed(dict(item))


def cancelled(*codes: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": code} for code in codes],
        },
        "TransactGetItems",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("case", HEALTH_EVIDENCE_CONTRACT, ids=lambda case: case.__name__)
async def test_the_adapter_passes_the_health_evidence_contract(case: HealthEvidenceCase) -> None:
    subject = FakeSubject()

    await case(subject)

    assert subject.client.write_calls == 0


def test_the_port_only_reads() -> None:
    methods = {
        name
        for name, _ in inspect.getmembers(HealthEvidenceReader, inspect.iscoroutinefunction)
        if not name.startswith("_")
    }

    assert methods == {"read_device_evidence", "read_connector_health"}
    assert isinstance(FakeSubject().reader, HealthEvidenceReader)


@pytest.mark.asyncio
@pytest.mark.parametrize(("components", "calls"), [(0, 1), (1, 1), (49, 1), (50, 2), (99, 2)])
async def test_the_number_of_calls_follows_the_transaction_size(
    components: int, calls: int
) -> None:
    subject = FakeSubject()
    ids = [f"cmp_{index:032x}" for index in range(components)]

    await subject.reader.read_device_evidence(TENANT, DEVICE, ids)

    assert [name for name, _, _ in subject.client.reads] == ["transact_get_items"] * calls


@pytest.mark.asyncio
async def test_a_concurrent_mark_write_is_retried() -> None:
    subject = FakeSubject()
    for _ in range(3):
        subject.client.fail_next("transact_get_items", cancelled("None", "TransactionConflict"))

    found = await subject.reader.read_device_evidence(TENANT, DEVICE, [])

    assert found.device is None
    assert len(subject.client.reads) == 1


@pytest.mark.asyncio
async def test_endless_contention_is_an_error() -> None:
    subject = FakeSubject()
    for _ in range(4):
        subject.client.fail_next("transact_get_items", cancelled("TransactionConflict"))

    with pytest.raises(ClientError):
        await subject.reader.read_device_evidence(TENANT, DEVICE, [])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        cancelled("ProvisionedThroughputExceeded"),
        cancelled("TransactionConflict", "ValidationError"),
        ClientError({"Error": {"Code": "AccessDeniedException"}}, "TransactGetItems"),
    ],
)
async def test_other_failures_are_not_retried(error: ClientError) -> None:
    subject = FakeSubject()
    subject.client.fail_next("transact_get_items", error)

    with pytest.raises(ClientError):
        await subject.reader.read_device_evidence(TENANT, DEVICE, [])

    assert subject.client.reads == []
