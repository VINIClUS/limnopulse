import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import pytest
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_calibrations import DynamoCalibrationRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import component_to_item, device_v2_to_item
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import (
    ActuatorProfile,
    ComponentKind,
    ComponentStatus,
    DeviceComponent,
    DeviceV2,
    ProbeProfile,
)
from limnopulse_core.domain.ingestion import ingest_audit_item
from limnopulse_core.domain.v2_common import IdempotencyReceipt, new_idempotency_receipt
from limnopulse_core.repositories.calibrations import CalibrationHistory, CalibrationRepository
from tests.support.health_evidence import (
    COMPONENT,
    DEVICE,
    NOW,
    OXYGEN,
    PROBE,
    SALINITY,
    TENANT,
    calibration,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.property_strategies import canonical_ids, printable_text, utc_instants

DOMAIN_TABLE = "LimnopulseDomain"
AUDIT_TABLE = "LimnopulseAudit"
OTHER_TENANT = "tnt_" + "d" * 32
OTHER_COMPONENT = "cmp_" + "e" * 32
TEMPERATURE = "water.temperature"
ACTOR = "sub-of-the-actor"
AUDIT = AuditContext(actor_id=ACTOR, ip="203.0.113.7", user_agent="kit")
CREATED = datetime(2026, 1, 1, tzinfo=UTC)
DAY = timedelta(days=1)
SECOND = timedelta(seconds=1)
FINITE = st.floats(allow_nan=False, allow_infinity=False)


def a_component(
    component_id: str = COMPONENT,
    *,
    tenant_id: str = TENANT,
    kind: ComponentKind = ComponentKind.PROBE,
    status: ComponentStatus = ComponentStatus.ACTIVE,
    metric_keys: tuple[str, ...] = (),
    version: int = 1,
) -> DeviceComponent:
    measures = kind in {ComponentKind.PROBE, ComponentKind.HYBRID}
    acts = kind in {ComponentKind.ACTUATOR, ComponentKind.HYBRID}
    return DeviceComponent(
        tenant_id=tenant_id,
        component_id=component_id,
        device_id=DEVICE,
        kind=kind,
        name="probe",
        model_profile_key="probe-model@1",
        probe_profile=(
            ProbeProfile(probe_profile_id=PROBE, measurement_metric_keys=metric_keys)
            if measures
            else None
        ),
        actuator_profile=(
            ActuatorProfile(actuator_profile_id="act_" + "5" * 32, actuator_type="aerator")
            if acts
            else None
        ),
        status=status,
        created_at=CREATED,
        updated_at=CREATED,
        version=version,
    )


def a_device() -> DeviceV2:
    return DeviceV2(
        tenant_id=TENANT,
        device_id=DEVICE,
        name="station",
        firmware_version="1.4.2",
        created_at=CREATED,
        updated_at=CREATED,
        version=1,
    )


def a_receipt(key: str = "a", *, created_at: datetime = NOW) -> IdempotencyReceipt:
    return new_idempotency_receipt(
        tenant_id=TENANT,
        scope="calibration-create",
        key_hash=key * 64,
        request_hash="f" * 64,
        response_snapshot_json='{"replayed":true}',
        created_at=created_at,
    )


def calibration_records() -> st.SearchStrategy[CalibrationRecord]:
    def build(performed: datetime, delay: int, validity: int | None, **fields: Any) -> Any:
        return CalibrationRecord(
            tenant_id=TENANT,
            component_id=COMPONENT,
            device_id=DEVICE,
            probe_profile_id=PROBE,
            performed_at=performed,
            recorded_at=performed + timedelta(microseconds=delay),
            valid_until=None if validity is None else performed + timedelta(microseconds=validity),
            **fields,
        )

    text = printable_text(1, 40).filter(lambda value: bool(value.strip()))
    return st.builds(
        build,
        performed=utc_instants(last=datetime(2200, 1, 1)),
        delay=st.integers(0, 10**9),
        validity=st.none() | st.integers(1, 10**12),
        calibration_id=canonical_ids("cal"),
        metric_key=st.sampled_from([OXYGEN, SALINITY, TEMPERATURE]),
        performed_by=text,
        method=text,
        reference_standard=st.none() | text,
        reference_value=st.none() | FINITE,
        before_value=st.none() | FINITE,
        after_value=st.none() | FINITE,
        notes=st.none() | text,
        model_profile_key=st.none() | text,
        firmware_version=st.none() | text,
    )


class PagedDynamoClient(IngestionDynamoClient):
    def __init__(self, page_size: int = 2) -> None:
        super().__init__()
        self.page_size = page_size
        self.queries: list[dict[str, Any]] = []
        self.fail_on_page: tuple[int, BaseException] | None = None

    def query(self, **kwargs: Any) -> dict[str, Any]:
        self.queries.append(kwargs)
        if self.fail_on_page is not None and len(self.queries) == self.fail_on_page[0]:
            raise self.fail_on_page[1]
        limit = min(kwargs.get("Limit", self.page_size), self.page_size)
        return super().query(**{**kwargs, "Limit": limit})


class CalibrationSubject(Protocol):
    repository: CalibrationRepository

    def seed_component(self, component: DeviceComponent) -> None: ...

    def audit_items(self) -> list[dict[str, Any]]: ...


class FakeCalibrationRepository:
    def __init__(self) -> None:
        self.components: dict[str, DeviceComponent] = {}
        self.records: list[CalibrationRecord] = []
        self.receipts: dict[tuple[str, str, str], IdempotencyReceipt] = {}
        self.audit: list[dict[str, Any]] = []

    def _owned(self, tenant_id: str, component_id: str) -> list[CalibrationRecord]:
        owned = [
            record
            for record in self.records
            if (record.tenant_id, record.component_id) == (tenant_id, component_id)
        ]
        return sorted(
            owned,
            key=lambda record: (record.performed_at, record.recorded_at, record.calibration_id),
        )

    async def list_calibrations(
        self, tenant_id: str, component_id: str, *, limit: int
    ) -> CalibrationHistory:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        owned = self._owned(tenant_id, component_id)[::-1]
        return CalibrationHistory(records=tuple(owned[:limit]), truncated=len(owned) > limit)

    async def latest_calibrations(
        self, tenant_id: str, component_id: str
    ) -> tuple[CalibrationRecord, ...]:
        owned = self._owned(tenant_id, component_id)
        return tuple({record.metric_key: record for record in owned}.values())

    async def get_idempotency_replay(
        self, tenant_id: str, scope: str, key_hash: str, request_hash: str
    ) -> str | None:
        receipt = self.receipts.get((tenant_id, scope, key_hash))
        if receipt is None:
            return None
        if receipt.request_hash != request_hash:
            raise ConflictError("idempotency key reused with a different request")
        return receipt.response_snapshot_json

    async def create_calibration(
        self, record: CalibrationRecord, receipt: IdempotencyReceipt, audit: AuditContext
    ) -> CalibrationRecord:
        component = self.components.get(record.component_id)
        if component is None or component.tenant_id != record.tenant_id:
            raise NotFoundError("component not found")
        if component.status in {ComponentStatus.REPLACED, ComponentStatus.DECOMMISSIONED}:
            raise ConflictError(f"component is {component.status}")
        receipt_key = (receipt.tenant_id, receipt.scope, receipt.key_hash)
        if receipt_key in self.receipts or record in self.records:
            raise ConflictError("conditional write conflict")
        self.receipts[receipt_key] = receipt
        self.records.append(record)
        self.audit.append(
            ingest_audit_item(
                action="calibration.recorded",
                tenant_id=record.tenant_id,
                resource_id=record.calibration_id,
                before_status=None,
                after_status="recorded",
                context=audit,
                now=record.recorded_at,
            )
        )
        return record


class FakeCalibrationSubject:
    def __init__(self) -> None:
        self.repository = FakeCalibrationRepository()

    def seed_component(self, component: DeviceComponent) -> None:
        self.repository.components[component.component_id] = component

    def audit_items(self) -> list[dict[str, Any]]:
        return self.repository.audit


class DynamoCalibrationSubject:
    def __init__(
        self,
        client: Any,
        *,
        domain_table: str = DOMAIN_TABLE,
        audit_table: str = AUDIT_TABLE,
        clock: Callable[[], datetime] = lambda: NOW,
    ) -> None:
        self.client = client
        self.domain_table = domain_table
        self.audit_table = audit_table
        self.repository = DynamoCalibrationRepository(
            domain_table, client, audit_table_name=audit_table, clock=clock
        )

    def _seed(self, item: dict[str, Any]) -> None:
        self.client.put_item(TableName=self.domain_table, Item=self.repository.serialize_item(item))

    def seed_component(self, component: DeviceComponent) -> None:
        self._seed(component_to_item(component))

    def seed_device(self, device: DeviceV2) -> None:
        self._seed(device_v2_to_item(device))

    def audit_items(self) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        for tenant_id in (TENANT, OTHER_TENANT):
            response = self.client.query(
                TableName=self.audit_table,
                KeyConditionExpression="PK = :pk",
                ExpressionAttributeValues={":pk": {"S": f"TENANT#{tenant_id}#MONTH#{NOW:%Y-%m}"}},
            )
            found += [self.repository.deserialize_item(item) for item in response["Items"]]
        return found


async def _create_all(
    subject: CalibrationSubject, records: Sequence[CalibrationRecord], *, seed: bool = True
) -> None:
    if seed:
        subject.seed_component(a_component())
    for index, record in enumerate(records):
        await subject.repository.create_calibration(record, a_receipt(f"{index:x}"), AUDIT)


async def an_empty_component_has_no_records(subject: CalibrationSubject) -> None:
    subject.seed_component(a_component())

    history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=5)

    assert history == CalibrationHistory(records=(), truncated=False)
    assert await subject.repository.latest_calibrations(TENANT, COMPONENT) == ()


async def history_is_newest_performed_first_and_says_when_it_is_cut(
    subject: CalibrationSubject,
) -> None:
    ages = (5, 1, 3, 2, 4)
    records = {
        age: calibration(f"{index:x}", performed_age=DAY * age) for index, age in enumerate(ages)
    }
    await _create_all(subject, list(records.values()))
    ordered = tuple(records[age] for age in sorted(records))

    for limit in range(1, 7):
        history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=limit)
        assert history.records == ordered[:limit]
        assert history.truncated is (limit < len(ordered))


async def a_correction_precedes_the_record_it_corrects(subject: CalibrationSubject) -> None:
    first = calibration("f", performed_age=DAY)
    correction = calibration("0", performed_age=DAY, recorded_after=SECOND)
    await _create_all(subject, [correction, first])

    history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=5)

    assert history.records == (correction, first)
    assert await subject.repository.latest_calibrations(TENANT, COMPONENT) == (correction,)


async def latest_reaches_a_metric_whose_only_record_is_the_oldest_or_the_newest(
    subject: CalibrationSubject,
) -> None:
    oldest = calibration("a", performed_age=DAY * 300, metric_key=SALINITY)
    newest = calibration("b", performed_age=DAY, metric_key=TEMPERATURE)
    oxygen = [calibration(f"{age:x}", performed_age=DAY * (age + 2)) for age in range(7)]
    await _create_all(subject, [*oxygen, newest, oldest])

    latest = await subject.repository.latest_calibrations(TENANT, COMPONENT)

    assert {record.metric_key: record for record in latest} == {
        SALINITY: oldest,
        TEMPERATURE: newest,
        OXYGEN: oxygen[0],
    }
    assert len(latest) == 3


async def records_of_another_tenant_or_component_stay_out(subject: CalibrationSubject) -> None:
    subject.seed_component(a_component(OTHER_COMPONENT))
    await _create_all(subject, [calibration("a"), calibration("b", component_id=OTHER_COMPONENT)])

    foreign = await subject.repository.list_calibrations(OTHER_TENANT, COMPONENT, limit=1)
    own = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=5)

    assert foreign == CalibrationHistory(records=(), truncated=False)
    assert await subject.repository.latest_calibrations(OTHER_TENANT, COMPONENT) == ()
    assert own.records == (calibration("a"),)


async def a_record_keeps_every_field(subject: CalibrationSubject) -> None:
    full = calibration("a", valid_until=NOW + DAY).model_copy(
        update={
            "reference_standard": "zero oxygen solution",
            "reference_value": 1e300,
            "before_value": -0.1,
            "after_value": 5e-324,
            "notes": "membrane replaced",
            "model_profile_key": "probe-model@1",
            "firmware_version": "1.4.2",
        }
    )
    await _create_all(subject, [full])

    history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=1)

    assert history.records == (full,)


async def a_create_writes_one_receipt_and_one_audit_row(subject: CalibrationSubject) -> None:
    record = calibration("a")
    receipt = a_receipt()
    await _create_all(subject, [])
    await subject.repository.create_calibration(record, receipt, AUDIT)

    replay = await subject.repository.get_idempotency_replay(
        TENANT, receipt.scope, receipt.key_hash, receipt.request_hash
    )
    (row,) = subject.audit_items()

    assert replay == receipt.response_snapshot_json
    assert row["action"] == "calibration.recorded"
    assert (row["resource_type"], row["resource_id"]) == ("calibration", record.calibration_id)
    assert (row["actor_id"], row["tenant_id"]) == (ACTOR, TENANT)
    assert (row["ip"], row["user_agent"]) == (AUDIT.ip, AUDIT.user_agent)
    assert row["created_at"] == record.recorded_at.isoformat()


async def a_used_receipt_refuses_the_record_and_the_audit_row(subject: CalibrationSubject) -> None:
    subject.seed_component(a_component())
    await subject.repository.create_calibration(calibration("a"), a_receipt(), AUDIT)

    with pytest.raises(ConflictError):
        await subject.repository.create_calibration(calibration("b"), a_receipt(), AUDIT)

    history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=5)
    assert history.records == (calibration("a"),)
    assert len(subject.audit_items()) == 1


async def a_record_is_never_replaced(subject: CalibrationSubject) -> None:
    subject.seed_component(a_component())
    record = calibration("a")
    await subject.repository.create_calibration(record, a_receipt("a"), AUDIT)

    with pytest.raises(ConflictError):
        await subject.repository.create_calibration(record, a_receipt("b"), AUDIT)

    assert len(subject.audit_items()) == 1


async def a_component_out_of_reach_refuses_the_record(subject: CalibrationSubject) -> None:
    with pytest.raises(NotFoundError):
        await subject.repository.create_calibration(calibration(), a_receipt(), AUDIT)
    subject.seed_component(a_component(tenant_id=OTHER_TENANT))
    with pytest.raises(NotFoundError):
        await subject.repository.create_calibration(calibration(), a_receipt(), AUDIT)
    assert subject.audit_items() == []


async def a_finished_component_refuses_the_record(subject: CalibrationSubject) -> None:
    for status in (ComponentStatus.REPLACED, ComponentStatus.DECOMMISSIONED):
        subject.seed_component(a_component(status=status))
        with pytest.raises(ConflictError):
            await subject.repository.create_calibration(calibration(), a_receipt(), AUDIT)
    assert subject.audit_items() == []


async def concurrent_requests_with_one_receipt_commit_once(subject: CalibrationSubject) -> None:
    subject.seed_component(a_component())
    outcomes = await asyncio.gather(
        *(
            subject.repository.create_calibration(calibration(digit), a_receipt(), AUDIT)
            for digit in "abcd"
        ),
        return_exceptions=True,
    )

    history = await subject.repository.list_calibrations(TENANT, COMPONENT, limit=5)
    assert sum(isinstance(outcome, CalibrationRecord) for outcome in outcomes) == 1
    assert len(history.records) == 1
    assert len(subject.audit_items()) == 1


CALIBRATION_CONTRACT: tuple[Callable[[CalibrationSubject], Awaitable[None]], ...] = (
    an_empty_component_has_no_records,
    history_is_newest_performed_first_and_says_when_it_is_cut,
    a_correction_precedes_the_record_it_corrects,
    latest_reaches_a_metric_whose_only_record_is_the_oldest_or_the_newest,
    records_of_another_tenant_or_component_stay_out,
    a_record_keeps_every_field,
    a_create_writes_one_receipt_and_one_audit_row,
    a_used_receipt_refuses_the_record_and_the_audit_row,
    a_record_is_never_replaced,
    a_component_out_of_reach_refuses_the_record,
    a_finished_component_refuses_the_record,
    concurrent_requests_with_one_receipt_commit_once,
)
