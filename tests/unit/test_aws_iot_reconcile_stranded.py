from datetime import timedelta

import pytest

from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.repositories.device_credentials import (
    ProvisioningConflict,
    ProvisioningConflictReason,
)
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from limnopulse_core.services.device_identity import DeviceIdentityFailure
from tests.support.device_identity_fakes import unavailable
from tests.support.device_provisioning_contract_kits import INTEGRATION, credential_id
from tests.support.provisioning_world import IN_FLIGHT_TIMEOUT, ProvisioningWorld

pytestmark = pytest.mark.asyncio

S = CredentialStatus
LISTED = "di_" + "8" * 32


async def stranded_before_its_identity() -> tuple[ProvisioningWorld, ProvisioningCommandRecord]:
    world = ProvisioningWorld()
    await world.seed()
    record = await world.enroll()
    world.provider.fail_next("create_identity", unavailable())
    with pytest.raises(DeviceIdentityFailure):
        await world.flows.run_command(record)
    assert INTEGRATION not in world.provider.identities
    assert await world.provider.list_device_integration_ids() == frozenset()
    return world, record


async def in_flight(world: ProvisioningWorld) -> str | None:
    state = await world.store.get_provisioning_state(INTEGRATION)
    assert state is not None
    return state.in_flight_credential_id


async def test_the_scheduled_pass_expires_an_enrollment_stranded_before_its_identity() -> None:
    world, record = await stranded_before_its_identity()
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))

    result = await world.flows.reconcile_all(world.provider)

    assert (result.visited, result.total, result.failed) == (1, 1, 0)
    assert (await world.credential(1)).status is S.FAILED
    assert await in_flight(world) is None
    assert await world.flows.run_command(record) is ProvisioningCommandStatus.FAILED


async def test_a_stranded_enrollment_blocks_a_new_one_until_the_scheduled_pass_expires_it() -> None:
    world, _ = await stranded_before_its_identity()
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))
    with pytest.raises(ProvisioningConflict) as caught:
        await world.enroll(number=2, key=1)
    assert caught.value.reason is ProvisioningConflictReason.ROTATION_IN_FLIGHT

    await world.flows.reconcile_all(world.provider)

    retried = await world.enroll(number=2, key=1)
    assert retried.credential_id == credential_id(2)
    assert (await world.credential(2)).status is S.REQUESTED
    assert await in_flight(world) == credential_id(2)


async def test_a_young_stranded_enrollment_is_kept_by_the_scheduled_pass() -> None:
    world, _ = await stranded_before_its_identity()
    world.advance(IN_FLIGHT_TIMEOUT - timedelta(seconds=1))

    await world.flows.reconcile_all(world.provider)

    assert (await world.credential(1)).status is S.REQUESTED
    assert await in_flight(world) == credential_id(1)


async def test_a_stranded_enrollment_shares_the_pass_with_the_listed_identities() -> None:
    world, _ = await stranded_before_its_identity()
    world.provider.identities[LISTED] = {"thing_name": world.naming.identity_name(LISTED)}
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))

    result = await world.flows.reconcile_all(world.provider)

    assert (result.visited, result.total, result.failed) == (2, 2, 0)
    assert (await world.credential(1)).status is S.FAILED


async def test_the_scheduled_pass_sweeps_a_decommissioned_enrollment_without_an_identity() -> None:
    world, _ = await stranded_before_its_identity()
    await world.decommission()
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))

    result = await world.flows.reconcile_all(world.provider)

    assert (result.visited, result.failed) == (1, 0)
    assert (await world.integration()).status is DeviceIntegrationStatus.DECOMMISSIONED
    assert (await world.credential(1)).status is S.REVOKED
    assert await in_flight(world) is None


async def test_a_settled_enrollment_is_not_revisited_without_its_identity() -> None:
    world, _ = await stranded_before_its_identity()
    world.advance(IN_FLIGHT_TIMEOUT + timedelta(seconds=1))
    await world.flows.reconcile_all(world.provider)
    world.advance(IN_FLIGHT_TIMEOUT)

    result = await world.flows.reconcile_all(world.provider)

    assert (result.visited, result.total) == (0, 0)
