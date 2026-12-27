import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from limnopulse_core.adapters.dynamodb_billing import UsageMeasurement
from limnopulse_core.domain.billing import COUNTED_DIMENSIONS, EnforcementMode, UsageCounter
from limnopulse_core.domain.billing_audit import BillingAuditActor, BillingAuditEvent
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.services.billing_outcomes import RecountResult
from limnopulse_workers.services.billing_recount import (
    AuditOrigin,
    Recount,
    UsageRecounter,
    UsageStore,
)
from tests.support.quota_farm import DEVICES, Farm, operate

DEVICE_COUNTER = QuotaDimension.DEVICES
FARM = (
    "site",
    "pond",
    "legacy device",
    "device",
    "component",
    "component",
    "retire component",
    "retire device",
    "account",
    "rule",
    "sleeping rule",
)


@dataclass
class WrittenDuringTheRecount:
    store: UsageStore
    write: Callable[[], object]
    measured: int = 0

    async def measure_usage(self, tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        found = await self.store.measure_usage(tenant_id, dimension)
        self.measured += 1
        if self.measured == 1:
            await asyncio.to_thread(self.write)
        return found

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> UsageCounter:
        return await self.store.save_recount(
            tenant_id, dimension, read_version=read_version, counted=counted, audit=audit
        )


def recount(
    farm: Farm, dimension: QuotaDimension = DEVICE_COUNTER, store: UsageStore | None = None
) -> Recount:
    recounter = UsageRecounter(
        store or farm.store,
        origin=AuditOrigin(BillingAuditActor.WORKER, "billing-worker", "billing_worker.pass"),
        clock=lambda: datetime.now(UTC),
    )
    return asyncio.run(recounter.recount(farm.tenant_id, dimension))


def _every_result(farm: Farm) -> set[RecountResult]:
    return {recount(farm, dimension).result for dimension in COUNTED_DIMENSIONS}


def _drift(farm: Farm, dimension: QuotaDimension, count: int) -> None:
    async def save() -> None:
        measured = await farm.store.measure_usage(farm.tenant_id, dimension)
        await farm.store.save_recount(
            farm.tenant_id, dimension, read_version=measured.read_version, counted=count
        )

    asyncio.run(save())


def _forget(farm: Farm, dimension: QuotaDimension) -> None:
    farm.dynamo.delete_item(
        TableName=farm.store.table_name,
        Key={"PK": {"S": f"TENANT#{farm.tenant_id}"}, "SK": {"S": f"USAGE#{dimension.value}"}},
    )


def _create_device(farm: Farm) -> Any:
    return farm.call("POST", DEVICES, {"name": "D"})


def the_recount_agrees_with_the_api_writes(farm: Farm, mode: EnforcementMode) -> None:
    farm.save(plan="farm@1")
    for operation in FARM:
        assert operate(farm, operation, 0) in {200, 201}, operation
    kept = farm.usage()
    assert all(count > 0 for count, _ in kept.values()), kept
    assert _every_result(farm) == {RecountResult.UNCHANGED}

    for dimension in COUNTED_DIMENSIONS:
        _drift(farm, dimension, 1_000)
    refused = _create_device(farm).status_code
    assert refused == (402 if mode is EnforcementMode.ENFORCE else 201)
    assert _every_result(farm) == {RecountResult.REPAIRED}
    devices = kept["devices"][0] + (refused == 201)
    assert farm.usage() == {**kept, "devices": (devices, True)}

    created = farm.made(DEVICES, {"name": "D"})
    assert farm.usage()["devices"] == (devices + 1, True)
    retired = {"expected_version": created["version"], "status": "decommissioned"}
    path = f"{DEVICES}/{created['device_id']}"
    assert farm.call("PATCH", path, retired).status_code == 200
    assert farm.usage()["devices"] == (devices, True)
    assert _every_result(farm) == {RecountResult.UNCHANGED}


def a_counter_first_made_by_the_api_is_initialized_by_the_recount(farm: Farm) -> None:
    farm.save(plan="farm@1")
    assert [_create_device(farm).status_code for _ in range(2)] == [201, 201]
    _forget(farm, DEVICE_COUNTER)
    assert _create_device(farm).status_code == 201

    assert recount(farm) == Recount(RecountResult.INITIALIZED, counted=3, used=1)
    assert farm.usage()["devices"] == (3, True)
    assert _create_device(farm).status_code == 201
    assert farm.usage()["devices"] == (4, True)


def an_api_write_during_the_recount_is_kept(farm: Farm) -> None:
    farm.save(plan="farm@1")
    assert _create_device(farm).status_code == 201
    _drift(farm, DEVICE_COUNTER, 3)
    store = WrittenDuringTheRecount(farm.store, lambda: _create_device(farm).raise_for_status())

    found = recount(farm, store=store)

    assert store.measured == 2
    assert found == Recount(RecountResult.REPAIRED, counted=2, used=4)
    assert farm.usage()["devices"] == (2, True)
