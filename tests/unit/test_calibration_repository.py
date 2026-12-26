import ast
import asyncio
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError
from hypothesis import given, settings
from hypothesis import strategies as st

from limnopulse_api.services.devices_v2 import entity_snapshot_json
from limnopulse_core.adapters.dynamodb_calibrations import (
    calibration_from_item,
    calibration_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import DynamoConditionalConflict, DynamoV2KeyBuilder
from limnopulse_core.domain.calibrations import CalibrationRecord, assess_calibration
from limnopulse_core.repositories.calibrations import CalibrationReader, CalibrationRepository
from tests.support.calibration_kit import (
    AUDIT,
    AUDIT_TABLE,
    CALIBRATION_CONTRACT,
    DAY,
    DOMAIN_TABLE,
    OTHER_TENANT,
    CalibrationSubject,
    DynamoCalibrationSubject,
    FakeCalibrationSubject,
    PagedDynamoClient,
    a_component,
    a_receipt,
    calibration_records,
)
from tests.support.health_evidence import COMPONENT, OXYGEN, SALINITY, TENANT, calibration

ROOT = Path(__file__).resolve().parents[2]
ADAPTER = ROOT / "packages/core/src/limnopulse_core/adapters/dynamodb_calibrations.py"
PACKAGES = ROOT / "packages"
MUTATORS = frozenset(
    {
        "Update",
        "Delete",
        "update_request",
        "update_item",
        "update_item_sync",
        "put_versioned_request",
        "put_item",
        "put_item_sync",
        "delete_item",
        "batch_write_item",
        "scan",
    }
)
SUBJECTS: dict[str, Callable[[], CalibrationSubject]] = {
    "fake": FakeCalibrationSubject,
    "dynamo": lambda: DynamoCalibrationSubject(PagedDynamoClient()),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", CALIBRATION_CONTRACT, ids=lambda item: item.__name__)
@pytest.mark.parametrize("subject", SUBJECTS)
async def test_calibration_contract(subject: str, scenario: Callable[..., Any]) -> None:
    await scenario(SUBJECTS[subject]())


@pytest.mark.parametrize("subject", SUBJECTS)
def test_every_subject_satisfies_both_ports(subject: str) -> None:
    repository = SUBJECTS[subject]().repository

    assert isinstance(repository, CalibrationReader)
    assert isinstance(repository, CalibrationRepository)


def _seeded(records: list[CalibrationRecord], page_size: int = 2) -> DynamoCalibrationSubject:
    client = PagedDynamoClient(page_size)
    subject = DynamoCalibrationSubject(client)
    for record in records:
        client.seed(calibration_to_item(record))
    return subject


@given(record=calibration_records())
def test_the_item_codec_and_the_snapshot_round_trip(record: CalibrationRecord) -> None:
    repository = DynamoCalibrationSubject(PagedDynamoClient()).repository
    stored = repository.deserialize_item(repository.serialize_item(calibration_to_item(record)))

    assert calibration_from_item(stored) == record
    assert CalibrationRecord.model_validate_json(entity_snapshot_json(record)) == record


@given(records=st.lists(calibration_records(), max_size=8, unique_by=lambda r: r.calibration_id))
def test_the_storage_order_is_the_order_of_the_domain(records: list[CalibrationRecord]) -> None:
    by_key = sorted(records, key=lambda record: calibration_to_item(record)["SK"])
    by_domain = sorted(
        records, key=lambda record: (record.performed_at, record.recorded_at, record.calibration_id)
    )

    assert by_key == by_domain


@settings(max_examples=50)
@given(
    records=st.lists(
        st.builds(
            lambda digit, days, delay, metric: calibration(
                digit,
                performed_age=DAY * days,
                recorded_after=timedelta(seconds=delay),
                metric_key=metric,
            ),
            digit=st.sampled_from("0123456789abcdef"),
            days=st.integers(1, 4),
            delay=st.integers(0, 2),
            metric=st.sampled_from([OXYGEN, SALINITY]),
        ),
        max_size=10,
        unique_by=lambda record: record.calibration_id,
    ),
    page_size=st.integers(1, 4),
)
def test_latest_keeps_the_assessment_of_every_metric(
    records: list[CalibrationRecord], page_size: int
) -> None:
    subject = _seeded(records, page_size)

    latest = asyncio.run(subject.repository.latest_calibrations(TENANT, COMPONENT))

    now = max((record.recorded_at for record in records), default=calibration().recorded_at)
    for metric in (OXYGEN, SALINITY):
        assert assess_calibration(
            latest, metric_key=metric, evaluated_at=now
        ) == assess_calibration(records, metric_key=metric, evaluated_at=now)
    assert len(latest) == len({record.metric_key for record in records})


@pytest.mark.asyncio
@pytest.mark.parametrize("page", [1, 2, 3])
async def test_a_failed_page_is_raised_and_never_a_partial_result(page: int) -> None:
    records = [calibration(f"{age:x}", performed_age=DAY * (age + 1)) for age in range(6)]
    subject = _seeded(records)
    error = ClientError({"Error": {"Code": "InternalServerError", "Message": "x"}}, "Query")
    subject.client.fail_on_page = (page, error)

    with pytest.raises(ClientError) as caught:
        await subject.repository.latest_calibrations(TENANT, COMPONENT)

    assert caught.value is error


@pytest.mark.asyncio
async def test_a_malformed_row_is_raised_and_never_skipped() -> None:
    subject = _seeded([calibration("a")])
    subject.client.seed({**calibration_to_item(calibration("b")), "performed_by": " "})

    with pytest.raises(ValueError):
        await subject.repository.latest_calibrations(TENANT, COMPONENT)


@pytest.mark.asyncio
async def test_a_row_of_another_tenant_never_hides_that_older_records_exist() -> None:
    foreign = calibration("a", performed_age=DAY).model_copy(update={"tenant_id": OTHER_TENANT})
    newer = calibration("b", performed_age=DAY * 2)
    older = calibration("c", performed_age=DAY * 3)
    subject = _seeded([foreign, newer, older])

    cut = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=2)
    whole = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=3)

    assert (cut.records, cut.truncated) == ((newer,), True)
    assert (whole.records, whole.truncated) == ((newer, older), False)


@pytest.mark.asyncio
async def test_both_reads_query_the_calibration_prefix_of_the_component() -> None:
    subject = _seeded([calibration(f"{age:x}", performed_age=DAY * (age + 1)) for age in range(5)])
    await subject.repository.list_calibrations(TENANT, COMPONENT, limit=2)
    await subject.repository.latest_calibrations(TENANT, COMPONENT)

    assert subject.client.scan_calls == 0
    assert subject.client.queries[0]["Limit"] == 3
    for request in subject.client.queries:
        values = subject.repository.deserialize_item(request["ExpressionAttributeValues"])
        assert request["KeyConditionExpression"] == "PK = :pk AND begins_with(SK, :sk_prefix)"
        assert values == {":pk": f"COMPONENT#{COMPONENT}", ":sk_prefix": "CALIBRATION#"}
        assert request["ConsistentRead"] is True


@pytest.mark.asyncio
async def test_the_record_the_receipt_and_the_audit_row_share_one_fenced_transaction() -> None:
    client = PagedDynamoClient()
    subject = DynamoCalibrationSubject(client)
    subject.seed_component(a_component(version=7))
    await subject.repository.create_calibration(calibration(), a_receipt(), AUDIT)

    ((check, record, receipt, audit),) = client.transactions
    fence = check["ConditionCheck"]
    puts = [action["Put"] for action in (record, receipt, audit)]

    assert fence["Key"] == {"PK": {"S": f"COMPONENT#{COMPONENT}"}, "SK": {"S": "META"}}
    assert fence["ExpressionAttributeValues"] == {":expected_version": {"N": "7"}}
    assert [put["TableName"] for put in puts] == [DOMAIN_TABLE, DOMAIN_TABLE, AUDIT_TABLE]
    assert [put["Item"]["entity_type"]["S"] for put in puts] == [
        "calibration_record",
        "idempotency_receipt",
        "audit_event",
    ]
    assert all("ConditionExpression" in put for put in puts)


@pytest.mark.asyncio
async def test_a_component_changed_after_the_read_refuses_the_write() -> None:
    class RacingClient(PagedDynamoClient):
        def transact_write_items(self, **kwargs: Any) -> dict[str, Any]:
            subject.seed_component(a_component(version=2))
            return super().transact_write_items(**kwargs)

    client = RacingClient()
    subject = DynamoCalibrationSubject(client)
    subject.seed_component(a_component())

    with pytest.raises(DynamoConditionalConflict) as caught:
        await subject.repository.create_calibration(calibration(), a_receipt(), AUDIT)

    assert caught.value.failed_indexes == (0,)
    assert client.keys_with_sk_prefix(DynamoV2KeyBuilder.CALIBRATION_PREFIX) == set()
    assert subject.audit_items() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("subject", SUBJECTS)
async def test_a_history_limit_below_one_is_refused(subject: str) -> None:
    with pytest.raises(ValueError):
        await SUBJECTS[subject]().repository.list_calibrations(TENANT, COMPONENT, limit=0)


def _mutations(source: str) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            names.add(node.value)
    return names & MUTATORS


def _builds_calibration_keys(source: str) -> bool:
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "calibration"
        for node in ast.walk(ast.parse(source))
    )


def test_calibration_records_are_append_only() -> None:
    writers = {
        path for path in PACKAGES.rglob("*.py") if _builds_calibration_keys(path.read_text("utf-8"))
    }

    assert writers == {ADAPTER}
    assert _mutations(ADAPTER.read_text("utf-8")) == set()


@pytest.mark.parametrize(
    ("planted", "found"),
    [
        ('actions = [{"Update": request}]', "Update"),
        ('actions = [{"Delete": request}]', "Delete"),
        ("self.client.delete_item(Key=key)", "delete_item"),
        ("self.put_versioned_request(item, 1)", "put_versioned_request"),
        ("self.client.scan()", "scan"),
    ],
)
def test_the_append_only_check_catches_a_planted_mutation(planted: str, found: str) -> None:
    assert _mutations(planted) == {found}


def test_the_writer_check_catches_a_planted_key() -> None:
    assert _builds_calibration_keys("self.keys.calibration(component_id, a, b, c)")
