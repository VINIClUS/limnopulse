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
@pytest.mark.parametrize("components", [0, 1, 12, 60])
async def test_every_row_is_one_consistent_read(components: int) -> None:
    subject = FakeSubject()
    ids = [f"cmp_{index:032x}" for index in range(components)]

    await subject.reader.read_device_evidence(TENANT, DEVICE, [*ids, *ids])

    reads = [(name, consistent) for name, _, consistent in subject.client.reads]
    assert reads == [("get_item", True)] * (1 + 2 * components)


@pytest.mark.asyncio
async def test_a_failed_read_is_an_error() -> None:
    subject = FakeSubject()
    error = ClientError({"Error": {"Code": "InternalServerError"}}, "GetItem")
    subject.client.fail_next("get_item", error)

    with pytest.raises(ClientError):
        await subject.reader.read_device_evidence(TENANT, DEVICE, ["cmp_" + "1" * 32])
