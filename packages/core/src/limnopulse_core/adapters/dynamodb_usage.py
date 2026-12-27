from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from boto3.dynamodb.types import TypeSerializer

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.domain.billing import UsageCounter, new_usage_counters
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements, tenant_limit
from limnopulse_core.domain.v2_common import QuotaDimension

USAGE_COUNTER_ENTITY_TYPE = "usage_counter"
USAGE_COUNTER_FIELDS = ("tenant_id", "dimension", "used", "initialized", "version")


@dataclass(frozen=True)
class UsageChange:
    dimension: QuotaDimension
    net: int


def usage_counter_to_item(counter: UsageCounter) -> dict[str, Any]:
    return {
        **BillingKeyBuilder().usage_counter(counter.tenant_id, counter.dimension),
        "entity_type": USAGE_COUNTER_ENTITY_TYPE,
        "tenant_id": counter.tenant_id,
        "dimension": counter.dimension.value,
        "used": counter.used,
        "initialized": counter.initialized,
        "version": counter.version,
        "schema_version": 1,
    }


def usage_counter_from_item(item: Mapping[str, Any]) -> UsageCounter:
    return UsageCounter.model_validate({name: item[name] for name in USAGE_COUNTER_FIELDS})


class UsageCounterActions:
    def __init__(self, table_name: str) -> None:
        self.table_name = table_name
        self._keys = BillingKeyBuilder()
        self._serializer = TypeSerializer()

    def change(self, tenant_id: str, changes: Sequence[UsageChange]) -> list[dict[str, Any]]:
        _require_one_change_per_dimension(changes)
        return [self._counter_update(tenant_id, change, None) for change in changes]

    def change_within_limits(
        self, tenant_id: str, changes: Sequence[UsageChange], entitlements: TenantEntitlements
    ) -> list[dict[str, Any]]:
        _require_one_change_per_dimension(changes)
        if entitlements.snapshot.tenant_id != tenant_id:
            raise ValueError("the entitlements belong to another tenant")
        actions = [
            self._counter_update(tenant_id, change, _limit(change, entitlements))
            for change in changes
        ]
        if any(change.net > 0 for change in changes):
            actions.append(self.snapshot_check(tenant_id, entitlements.snapshot.snapshot_version))
        return actions

    def snapshot_check(self, tenant_id: str, snapshot_version: int) -> dict[str, Any]:
        return {
            "ConditionCheck": {
                "TableName": self.table_name,
                "Key": self._serialize(self._keys.entitlements(tenant_id)),
                "ConditionExpression": "#snapshot_version = :snapshot_version",
                "ExpressionAttributeNames": {"#snapshot_version": "snapshot_version"},
                "ExpressionAttributeValues": self._serialize(
                    {":snapshot_version": snapshot_version}
                ),
            }
        }

    def new_tenant(self, tenant_id: str) -> list[dict[str, Any]]:
        return [
            {
                "Put": {
                    "TableName": self.table_name,
                    "Item": self._serialize(usage_counter_to_item(counter)),
                    "ConditionExpression": "attribute_not_exists(PK)",
                }
            }
            for counter in new_usage_counters(tenant_id)
        ]

    def _counter_update(
        self, tenant_id: str, change: UsageChange, limit: int | None
    ) -> dict[str, Any]:
        request: dict[str, Any] = {
            "TableName": self.table_name,
            "Key": self._serialize(self._keys.usage_counter(tenant_id, change.dimension)),
            "UpdateExpression": (
                "SET #used = if_not_exists(#used, :zero) + :net, "
                "#version = if_not_exists(#version, :zero) + :one, "
                "#initialized = if_not_exists(#initialized, :uninitialized), "
                "#entity_type = :entity_type, #tenant_id = :tenant_id, "
                "#dimension = :dimension, #schema_version = :one"
            ),
            "ExpressionAttributeNames": {
                f"#{name}": name
                for name in (*USAGE_COUNTER_FIELDS, "entity_type", "schema_version")
            },
        }
        values: dict[str, Any] = {
            ":zero": 0,
            ":one": 1,
            ":net": change.net,
            ":uninitialized": False,
            ":entity_type": USAGE_COUNTER_ENTITY_TYPE,
            ":tenant_id": tenant_id,
            ":dimension": change.dimension.value,
        }
        if limit is not None:
            request["ConditionExpression"] = (
                "attribute_not_exists(PK) OR #initialized = :uninitialized OR #used <= :room"
            )
            values[":room"] = limit - change.net
        request["ExpressionAttributeValues"] = self._serialize(values)
        return {"Update": request}

    def _serialize(self, values: Mapping[str, Any]) -> dict[str, Any]:
        return {name: self._serializer.serialize(value) for name, value in values.items()}


def _limit(change: UsageChange, entitlements: TenantEntitlements) -> int | None:
    if change.net <= 0:
        return None
    limit = tenant_limit(entitlements.plan.entitlements, change.dimension)
    if limit is None:
        raise ValueError("the dimension has no tenant limit")
    return limit


def _require_one_change_per_dimension(changes: Sequence[UsageChange]) -> None:
    if len({change.dimension for change in changes}) != len(changes):
        raise ValueError("a transaction changes each counter once")
