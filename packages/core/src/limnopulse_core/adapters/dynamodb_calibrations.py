import json
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from typing import Any

from limnopulse_core.adapters.dynamodb_devices_v2 import component_from_item
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2KeyBuilder,
    DynamoV2RepositoryBase,
    canonical_timestamp_key,
    parse_canonical_timestamp,
    utc_now,
)
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import ComponentStatus
from limnopulse_core.domain.ingestion import ingest_audit_item
from limnopulse_core.domain.v2_common import IdempotencyReceipt
from limnopulse_core.repositories.calibrations import CalibrationHistory

CALIBRATION_ENTITY_TYPE = "calibration_record"
_TERMINAL_COMPONENT_STATUSES = frozenset({ComponentStatus.REPLACED, ComponentStatus.DECOMMISSIONED})
_KEYS = DynamoV2KeyBuilder()


def _number_to_text(value: float | None) -> str | None:
    return None if value is None else json.dumps(value, allow_nan=False)


def _number_from_text(value: str | None) -> float | None:
    return None if value is None else float(value)


def calibration_to_item(record: CalibrationRecord) -> dict[str, Any]:
    item = {
        **_KEYS.calibration(
            record.component_id, record.performed_at, record.recorded_at, record.calibration_id
        ),
        "entity_type": CALIBRATION_ENTITY_TYPE,
        "tenant_id": record.tenant_id,
        "component_id": record.component_id,
        "calibration_id": record.calibration_id,
        "device_id": record.device_id,
        "probe_profile_id": record.probe_profile_id,
        "metric_key": record.metric_key,
        "performed_at": canonical_timestamp_key(record.performed_at),
        "recorded_at": canonical_timestamp_key(record.recorded_at),
        "valid_until": (
            None if record.valid_until is None else canonical_timestamp_key(record.valid_until)
        ),
        "performed_by": record.performed_by,
        "method": record.method,
        "reference_standard": record.reference_standard,
        "reference_value_json": _number_to_text(record.reference_value),
        "before_value_json": _number_to_text(record.before_value),
        "after_value_json": _number_to_text(record.after_value),
        "notes": record.notes,
        "source": record.source.value,
        "model_profile_key": record.model_profile_key,
        "firmware_version": record.firmware_version,
        "schema_version": 2,
    }
    return {key: value for key, value in item.items() if value is not None}


def calibration_from_item(item: Mapping[str, Any]) -> CalibrationRecord:
    valid_until = item.get("valid_until")
    return CalibrationRecord(
        calibration_id=item["calibration_id"],
        tenant_id=item["tenant_id"],
        component_id=item["component_id"],
        device_id=item["device_id"],
        probe_profile_id=item["probe_profile_id"],
        metric_key=item["metric_key"],
        performed_at=parse_canonical_timestamp(item["performed_at"]),
        recorded_at=parse_canonical_timestamp(item["recorded_at"]),
        valid_until=None if valid_until is None else parse_canonical_timestamp(valid_until),
        performed_by=item["performed_by"],
        method=item["method"],
        reference_standard=item.get("reference_standard"),
        reference_value=_number_from_text(item.get("reference_value_json")),
        before_value=_number_from_text(item.get("before_value_json")),
        after_value=_number_from_text(item.get("after_value_json")),
        notes=item.get("notes"),
        source=item["source"],
        model_profile_key=item.get("model_profile_key"),
        firmware_version=item.get("firmware_version"),
    )


def _owned_records(rows: Iterable[Mapping[str, Any]], tenant_id: str) -> list[CalibrationRecord]:
    return [calibration_from_item(row) for row in rows if row["tenant_id"] == tenant_id]


class DynamoCalibrationRepository(DynamoV2RepositoryBase):
    def __init__(
        self,
        table_name: str,
        client: Any,
        *,
        audit_table_name: str,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(table_name, client, clock=clock)
        self.audit_table_name = audit_table_name

    async def list_calibrations(
        self, tenant_id: str, component_id: str, *, limit: int
    ) -> CalibrationHistory:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        rows = await self._rows(component_id, ascending=False, limit=limit + 1)
        return CalibrationHistory(
            records=tuple(_owned_records(rows[:limit], tenant_id)), truncated=len(rows) > limit
        )

    async def latest_calibrations(
        self, tenant_id: str, component_id: str
    ) -> tuple[CalibrationRecord, ...]:
        rows = await self._rows(component_id, ascending=True, limit=None)
        records = _owned_records(rows, tenant_id)
        return tuple({record.metric_key: record for record in records}.values())

    async def create_calibration(
        self, record: CalibrationRecord, receipt: IdempotencyReceipt, audit: AuditContext
    ) -> CalibrationRecord:
        component_key = self.keys.component(record.component_id)
        item = await self.get_item(component_key, consistent=True)
        if item is None or item.get("tenant_id") != record.tenant_id:
            raise NotFoundError("component not found")
        component = component_from_item(item)
        if component.status in _TERMINAL_COMPONENT_STATUSES:
            raise ConflictError(f"component is {component.status}")
        audit_item = ingest_audit_item(
            action="calibration.recorded",
            tenant_id=record.tenant_id,
            resource_id=record.calibration_id,
            before_status=None,
            after_status="recorded",
            context=audit,
            now=record.recorded_at,
        )
        await self.transact_write(
            [
                {"ConditionCheck": self.version_check_request(component_key, component.version)},
                {"Put": self.put_new_request(calibration_to_item(record))},
                {"Put": self.receipt_put_request(receipt)},
                {"Put": self._audit_put(audit_item)},
            ]
        )
        return record

    async def _rows(
        self, component_id: str, *, ascending: bool, limit: int | None
    ) -> list[dict[str, Any]]:
        return await self.query_prefix(
            self.keys.component(component_id)["PK"],
            DynamoV2KeyBuilder.CALIBRATION_PREFIX,
            ascending=ascending,
            limit=limit,
            consistent=True,
        )

    def _audit_put(self, item: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "TableName": self.audit_table_name,
            "Item": self.serialize_item(item),
            "ConditionExpression": "attribute_not_exists(PK) AND attribute_not_exists(SK)",
        }
