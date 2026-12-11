"""Fence over the DynamoDB-backed `TrustedMappingService`, and the provider component rule."""

from collections.abc import Callable
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_v2 import external_identity_hash
from limnopulse_core.domain.ingestion import (
    IngressFence,
    IngressFenceReason,
    ProviderAdmitted,
    ProviderPayloadRejection,
    TrustedIngress,
)
from limnopulse_core.domain.provider_ingress import ProviderIngressMessage
from limnopulse_core.repositories import ingestion as ports
from limnopulse_core.services.trusted_mapping import TrustedMappingService
from tests.support.ingestion_contract_kits import (
    COMPONENT,
    DEFAULT_COMPONENT,
    DEVICE,
    EXTERNAL_DEVICE,
    OTHER_ACCOUNT,
    OTHER_COMPONENT,
    OTHER_DEVICE,
    OTHER_TENANT,
    PROVIDER,
    TENANT,
    TRUSTED_MAPPING_CONTRACT,
    component,
    device,
    device_integration,
    envelope,
    integration_account,
    kit_ids,
    store_errors,
)
from tests.support.provider_ingress_world import make_provider_world, provider_body, reading
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject, fake_subject

OTHER_INTEGRATION_ID = "di_" + "5" * 32


def with_mapping(subject: DynamoIngestionSubject) -> DynamoIngestionSubject:
    subject.mapping = TrustedMappingService(
        resolver=subject.integrations,
        integrations=subject.integrations,
        devices=subject.devices,
    )
    return subject


def mapping_subject() -> DynamoIngestionSubject:
    return with_mapping(fake_subject())


async def seed_full(subject: DynamoIngestionSubject, *components: Any) -> None:
    await subject.seed_account(integration_account())
    await subject.seed_device_integration(device_integration())
    await subject.seed_device(device())
    for item in components or (component(),):
        await subject.seed_component(item)


# Contract kit ------------------------------------------------------------------------------


def test_service_implements_the_trusted_mapping_port() -> None:
    assert isinstance(mapping_subject().mapping, ports.TrustedMapping)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario", TRUSTED_MAPPING_CONTRACT, ids=kit_ids(TRUSTED_MAPPING_CONTRACT)
)
async def test_trusted_mapping_passes_the_p3_00_kit(scenario: Callable[[Any], Any]) -> None:
    await scenario(mapping_subject())


@pytest.mark.asyncio
async def test_two_tenants_resolve_their_own_mapping() -> None:
    subject = mapping_subject()
    other_hash = external_identity_hash(PROVIDER, EXTERNAL_DEVICE + "-b")
    await seed_full(subject)
    await subject.seed_account(
        integration_account(tenant_id=OTHER_TENANT, integration_account_id=OTHER_ACCOUNT)
    )
    await subject.seed_device_integration(
        device_integration(
            tenant_id=OTHER_TENANT,
            integration_account_id=OTHER_ACCOUNT,
            device_integration_id=OTHER_INTEGRATION_ID,
            device_id=OTHER_DEVICE,
            external_identity_hash=other_hash,
        )
    )
    other_envelope = envelope(
        tenant_id=OTHER_TENANT,
        integration_account_id=OTHER_ACCOUNT,
        device_integration_id=OTHER_INTEGRATION_ID,
        device_id=OTHER_DEVICE,
        external_identity_hash=other_hash,
    )
    await subject.seed_device(device(tenant_id=OTHER_TENANT, device_id=OTHER_DEVICE))

    mine = await subject.mapping.fence(envelope())
    theirs = await subject.mapping.fence(other_envelope)

    assert isinstance(mine, TrustedIngress) and isinstance(theirs, TrustedIngress)
    assert (mine.context.tenant_id, mine.context.device_id) == (TENANT, DEVICE)
    assert (theirs.context.tenant_id, theirs.context.device_id) == (OTHER_TENANT, OTHER_DEVICE)
    assert await subject.mapping.fence(envelope(external_identity_hash=other_hash)) == IngressFence(
        reason=IngressFenceReason.INTEGRATION_MISMATCH, account_verified=True
    )


@pytest.mark.asyncio
async def test_fence_never_writes() -> None:
    subject = mapping_subject()
    await seed_full(subject)

    await subject.mapping.fence(envelope())

    assert {call.operation for call in subject.client.calls} <= {"get_item"}


@pytest.mark.asyncio
@pytest.mark.parametrize("error", store_errors(), ids=lambda error: type(error).__name__)
async def test_fence_propagates_an_account_read_failure(error: BaseException) -> None:
    subject = mapping_subject()
    await seed_full(subject)
    subject.fail_next("get_integration_account", error)

    with pytest.raises(type(error)) as caught:
        await subject.mapping.fence(envelope())

    assert caught.value is error
    assert isinstance(await subject.mapping.fence(envelope()), TrustedIngress)


# Provider admission: component rule ----------------------------------------------------------


def wire(document: object) -> ProviderIngressMessage:
    return ProviderIngressMessage.model_validate_json(provider_body(document))


@pytest.mark.asyncio
async def test_the_legacy_default_fills_an_omitted_component_and_keeps_an_explicit_one() -> None:
    world = await make_provider_world()
    document = {
        "observations": [
            reading(),
            reading(component_id=DEFAULT_COMPONENT, metric_key="water.ph", source_unit="pH"),
        ]
    }

    admission = await world.mapping.admit(wire(document))

    assert isinstance(admission, ProviderAdmitted)
    assert [item.component_id for item in admission.envelope.observations] == [
        DEFAULT_COMPONENT,
        DEFAULT_COMPONENT,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "component_id",
    [COMPONENT, OTHER_COMPONENT],
    ids=["unknown", "another-unknown"],
)
async def test_an_explicit_unknown_component_is_a_payload_rejection(component_id: str) -> None:
    world = await make_provider_world()

    admission = await world.mapping.admit(
        wire({"observations": [reading(component_id=component_id)]})
    )

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.reason == IngressFenceReason.PAYLOAD_INVALID


# Fence ---------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fence_reads_are_strongly_consistent() -> None:
    subject = mapping_subject()
    await seed_full(subject)

    assert isinstance(await subject.mapping.fence(envelope()), TrustedIngress)

    for pk_prefix, sk_prefix in (
        ("EXTERNAL_ID#", None),
        ("TENANT#", "DEVICE_INTEGRATION#"),
        ("TENANT#", "INTEGRATION_ACCOUNT#"),
        ("TENANT#", "DEVICE#"),
    ):
        reads = subject.client.reads(pk_prefix=pk_prefix, sk_prefix=sk_prefix)
        assert reads, (pk_prefix, sk_prefix)
        assert all(read.consistent for read in reads), (pk_prefix, sk_prefix)


@pytest.mark.asyncio
async def test_fence_rejects_a_mapping_row_with_an_inconsistent_hash() -> None:
    # The lookup still points at the row, but the row no longer carries the envelope's hash.
    subject = mapping_subject()
    await seed_full(subject)
    keys = subject.integrations.keys
    row = subject.item(keys.device_integration(TENANT, device_integration().device_integration_id))
    subject.put({**row, "external_identity_hash": "f" * 64})

    assert await subject.mapping.fence(envelope()) == IngressFence(
        reason=IngressFenceReason.IDENTITY_UNRESOLVED, account_verified=True
    )


@pytest.mark.asyncio
async def test_fence_verifies_the_account_by_the_envelope_coordinates() -> None:
    # D8 forged-envelope rule: `account_verified` means an IntegrationAccount row exists for
    # (envelope.tenant_id, envelope.integration_account_id), as the frozen `classify_fence` and
    # P3-00 `FakeTrustedMapping` define it. Here the forged tenant really has that account id.
    subject = mapping_subject()
    await seed_full(subject)
    await subject.seed_account(integration_account(tenant_id=OTHER_TENANT))

    assert await subject.mapping.fence(envelope(tenant_id=OTHER_TENANT)) == IngressFence(
        reason=IngressFenceReason.INTEGRATION_MISMATCH, account_verified=True
    )
    assert await subject.mapping.fence(envelope(integration_account_id=OTHER_ACCOUNT)) == (
        IngressFence(reason=IngressFenceReason.INTEGRATION_MISMATCH, account_verified=False)
    )
