import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_quota import QuotaWriter
from limnopulse_core.core.errors import QuotaDeniedError
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.devices_v2 import DeviceStatus, DeviceV2
from limnopulse_core.domain.ids import new_device_id
from limnopulse_core.domain.v2_common import QuotaDimension, new_idempotency_receipt
from tests.support.billing_dynamo_kits import DynamoWorld, downgrade, subscribed, suspend
from tests.support.billing_strategies import TENANT, day

DEVICES = QuotaDimension.DEVICES
STARTER_DEVICES = 5


def devices_of(world: DynamoWorld, client: Any | None = None) -> DynamoDeviceComponentRepository:
    store = world.store(client)
    return DynamoDeviceComponentRepository(
        world.domain_table,
        client or world.client,
        clock=lambda: day(2),
        quotas=QuotaWriter(
            world.domain_table,
            store=store,
            mode=EnforcementMode.ENFORCE,
            clock=lambda: day(2),
        ),
    )


async def create(devices: DynamoDeviceComponentRepository) -> str:
    device = DeviceV2(
        tenant_id=TENANT,
        device_id=new_device_id(),
        name="Probe",
        status=DeviceStatus.ACTIVE,
        created_at=day(2),
        updated_at=day(2),
        version=1,
    )
    receipt = new_idempotency_receipt(
        tenant_id=TENANT,
        scope=device.device_id,
        key_hash="a" * 64,
        request_hash="b" * 64,
        response_snapshot_json="{}",
        created_at=day(2),
    )
    await devices.create_device(device, receipt)
    return device.device_id


async def release(devices: DynamoDeviceComponentRepository, device_id: str) -> None:
    await devices.update_device(
        TENANT,
        device_id,
        1,
        name=None,
        firmware_version=None,
        status=DeviceStatus.DECOMMISSIONED,
    )


async def counted(world: DynamoWorld) -> int:
    measured = await world.store().measure_usage(TENANT, DEVICES)
    assert measured.counter is not None
    assert (measured.counter.used, measured.counter.initialized) == (measured.counted, True)
    return measured.counted


async def _started(world: DynamoWorld, plan: str, count: int) -> list[str]:
    store = world.store()
    await subscribed(store, plan)
    store.seed_new_tenant(TENANT)
    return [await create(devices_of(world)) for _ in range(count)]


async def creates_stop_at_the_limit(world: DynamoWorld, client: Any | None = None) -> None:
    await _started(world, "starter@1", 2)
    devices = devices_of(world, client)

    results = await asyncio.gather(*(create(devices) for _ in range(10)), return_exceptions=True)

    denied = [result for result in results if isinstance(result, QuotaDeniedError)]
    assert [denial.code for denial in denied] == ["quota_exceeded"] * 7
    assert sum(isinstance(result, str) for result in results) == 3
    assert await counted(world) == STARTER_DEVICES


async def _creates_during(
    world: DynamoWorld, client: Any | None, change: Callable[[Any], Awaitable[None]]
) -> tuple[int, int, list[Any]]:
    await _started(world, "farm@1", 3)
    devices = devices_of(world, client)
    changed = 0

    async def move() -> None:
        nonlocal changed
        await asyncio.sleep(0.01)
        await change(world.store())
        changed = await counted_loosely(world)

    async def wave(number: int) -> str:
        await asyncio.sleep(number * 0.003)
        return await create(devices)

    results = await asyncio.gather(
        move(), *(wave(number) for number in range(12)), return_exceptions=True
    )
    assert results[0] is None, results[0]
    assert all(isinstance(result, str | QuotaDeniedError) for result in results[1:]), results
    with_denials = [result for result in results[1:] if isinstance(result, QuotaDeniedError)]
    return changed, await counted(world), with_denials


async def counted_loosely(world: DynamoWorld) -> int:
    counter = await world.store().get_usage_counter(TENANT, DEVICES)
    assert counter is not None
    return counter.used


async def a_downgrade_fences_the_creates(world: DynamoWorld, client: Any | None = None) -> None:
    changed, final, denied = await _creates_during(world, client, downgrade)

    assert final <= max(STARTER_DEVICES, changed)
    assert {denial.code for denial in denied} <= {"quota_exceeded"}
    assert len(denied) == 12 - (final - 3)


async def a_stop_fences_the_creates(world: DynamoWorld, client: Any | None = None) -> None:
    changed, final, denied = await _creates_during(world, client, suspend)

    assert final == changed
    assert {denial.code for denial in denied} <= {"billing_status_denies"}
    assert len(denied) == 12 - (final - 3)


async def releases_all_succeed(world: DynamoWorld, client: Any | None = None) -> None:
    created = await _started(world, "farm@1", 12)
    await suspend(world.store())
    devices = devices_of(world, client)

    await asyncio.gather(*(release(devices, device_id) for device_id in created))

    assert await counted(world) == 0


QUOTA_RACES = (
    creates_stop_at_the_limit,
    a_downgrade_fences_the_creates,
    a_stop_fences_the_creates,
    releases_all_succeed,
)


async def slowest_release(world: DynamoWorld, client: Any, writers: int) -> tuple[float, int]:
    created = await _started(world, "farm@1", writers)
    devices = devices_of(world, client)
    took: list[float] = []

    async def timed(device_id: str) -> None:
        started = time.monotonic()
        await release(devices, device_id)
        took.append(time.monotonic() - started)

    results = await asyncio.gather(
        *(timed(device_id) for device_id in created), return_exceptions=True
    )
    return max(took), sum(result is not None for result in results)
