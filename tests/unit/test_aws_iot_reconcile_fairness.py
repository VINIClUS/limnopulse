import asyncio
import logging
import math

import pytest

from limnopulse_core.repositories.device_credentials import ProvisioningState
from limnopulse_workers.aws_iot_provisioning_loop import ProvisioningLane, ProvisioningWorkerLoop
from limnopulse_workers.services.provisioning_flows import ProvisioningFlows
from tests.support.provisioning_world import ProvisioningWorld
from tests.unit.test_aws_iot_provisioning_worker import (
    FakeQueue,
    ScriptedProcessor,
    loop_config,
    run_until,
)

pytestmark = pytest.mark.asyncio


def identities(count: int) -> list[str]:
    return [f"di_{index:032x}" for index in range(1, count + 1)]


class ReconcileGate:
    def __init__(self, world: ProvisioningWorld, ids: list[str], per_pass: int) -> None:
        self.world = world
        self.per_pass = per_pass
        self.budget = per_pass
        self.visited: list[str] = []
        self.tripped = asyncio.Event()
        for device_integration_id in ids:
            world.provider.identities[device_integration_id] = {
                "thing_name": world.naming.identity_name(device_integration_id)
            }
        read = world.store.get_provisioning_state

        async def gated(device_integration_id: str) -> ProvisioningState | None:
            if self.budget == 0:
                self.tripped.set()
                await asyncio.Event().wait()
            self.budget -= 1
            self.visited.append(device_integration_id)
            return await read(device_integration_id)

        world.store.get_provisioning_state = gated

    async def cut_pass(self, flows: ProvisioningFlows | None = None) -> list[str]:
        runner = self.world.flows if flows is None else flows
        start = len(self.visited)
        self.budget = self.per_pass
        self.tripped.clear()
        task = asyncio.ensure_future(runner.reconcile_all(self.world.provider))
        tripped = asyncio.ensure_future(self.tripped.wait())
        await asyncio.wait({task, tripped}, return_when=asyncio.FIRST_COMPLETED)
        for pending in (task, tripped):
            if not pending.done():
                pending.cancel()
            await asyncio.wait({pending})
        return self.visited[start:]


@pytest.mark.parametrize(
    ("count", "per_pass"),
    [(1, 1), (5, 1), (6, 3), (7, 3), (10, 4), (12, 5), (4, 4), (3, 5)],
)
async def test_every_integration_is_visited_within_ceil_n_over_k_cut_passes(
    count: int, per_pass: int
) -> None:
    world = ProvisioningWorld()
    ids = identities(count)
    gate = ReconcileGate(world, ids, per_pass)
    passes = math.ceil(count / per_pass)

    seen: set[str] = set()
    for _ in range(passes):
        visited = await gate.cut_pass()
        assert len(visited) == min(per_pass, count)
        assert len(set(visited)) == len(visited)
        seen.update(visited)

    assert seen == set(ids)


async def test_two_rounds_of_cut_passes_visit_every_integration_twice() -> None:
    world = ProvisioningWorld()
    ids = identities(7)
    gate = ReconcileGate(world, ids, 3)

    for _ in range(2 * math.ceil(7 / 3)):
        await gate.cut_pass()

    assert all(gate.visited.count(device_integration_id) >= 2 for device_integration_id in ids)


async def test_the_cursor_survives_a_restart_of_the_worker() -> None:
    world = ProvisioningWorld()
    ids = identities(5)
    gate = ReconcileGate(world, ids, 2)

    first = await gate.cut_pass()
    resumed = await gate.cut_pass(world.restarted_flows())

    assert first == ids[:2]
    assert resumed == ids[2:4]


async def test_a_vanished_cursor_id_resumes_at_the_next_id_and_wraps_around() -> None:
    world = ProvisioningWorld()
    ids = identities(5)
    gate = ReconcileGate(world, ids, 2)

    assert await gate.cut_pass() == ids[:2]
    for gone in ids[1:3]:
        del world.provider.identities[gone]

    assert await gate.cut_pass() == ids[3:5]
    assert await gate.cut_pass() == [ids[0], ids[3]]


async def test_a_full_pass_reports_visited_and_total() -> None:
    world = ProvisioningWorld()
    ids = identities(4)
    ReconcileGate(world, ids, 10)

    result = await world.flows.reconcile_all(world.provider)
    again = await world.flows.reconcile_all(world.provider)

    assert (result.visited, result.total, result.failed) == (4, 4, 0)
    assert (again.visited, again.total, again.failed) == (4, 4, 0)


async def test_a_pass_cut_at_the_deadline_logs_visited_and_total(
    caplog: pytest.LogCaptureFixture,
) -> None:
    world = ProvisioningWorld()
    ReconcileGate(world, identities(5), 2)

    async def reconcile() -> None:
        await world.flows.reconcile_all(world.provider)

    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", FakeQueue([]), ScriptedProcessor(lambda _: None))],
        reconcile=reconcile,
        config=loop_config(reconcile_deadline_seconds=0.2),
    )

    def logged() -> list[str]:
        return [
            record.getMessage()
            for record in caplog.records
            if record.getMessage().startswith("provisioning reconcile pass:")
        ]

    with caplog.at_level(logging.INFO, logger="limnopulse.provisioning"):
        await run_until(worker, lambda: bool(logged()))

    assert logged() == ["provisioning reconcile pass: visited=2 total=5 failed=0"]
    assert "provisioning reconcile pass cut short" in caplog.messages
