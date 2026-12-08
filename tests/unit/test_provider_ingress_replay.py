from datetime import timedelta

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.domain.ingestion import (
    MQTT_DIRECT_PROVIDER_KEY,
    IngressAdmissionDenied,
    IngressFailureCategory,
)
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id
from tests.support.ingestion_contract_kits import DEFAULT_COMPONENT
from tests.support.provider_ingress_world import (
    DEVICE,
    INTEGRATION,
    NOW,
    RECEIVED_MS,
    ProviderWorld,
    make_provider_world,
    payload_bytes,
    provider_body,
    queue_message,
    reading,
)

pytestmark = pytest.mark.asyncio


def throttled() -> ClientError:
    return ClientError(
        {"Error": {"Code": "ProvisionedThroughputExceededException", "Message": "slow down"}},
        "TransactWriteItems",
    )


def snapshot(world: ProviderWorld) -> tuple[object, ...]:
    store = world.store
    return (
        {key: dict(row) for key, row in store.component_states.items()},
        {key: dict(row) for key, row in store.device_states.items()},
        {key: dict(row) for key, row in store.connector_health.items()},
        dict(store.quarantine),
        dict(store.completions),
        list(world.writer.points),
    )


async def test_identical_bytes_published_twice_are_one_ingress() -> None:
    world = await make_provider_world()
    body = provider_body()

    first = await world.processor.process(queue_message(body, message_id="a"))
    world.clock[0] = NOW + timedelta(minutes=5)
    before = snapshot(world)
    second = await world.processor.process(queue_message(body, message_id="b"))

    assert first.category == IngressFailureCategory.PROCESSED
    assert second.action == "delete"
    assert second.category == IngressFailureCategory.DUPLICATE
    assert snapshot(world) == before
    assert len(world.writer.points) == 1


async def test_the_ingress_id_is_the_deterministic_provider_id() -> None:
    world = await make_provider_world()
    document = {"observations": [reading()]}

    await world.processor.process(queue_message(provider_body(document)))

    assert set(world.store.completions) == {
        provider_ingress_id(
            MQTT_DIRECT_PROVIDER_KEY,
            INTEGRATION,
            ProviderStream.TELEMETRY,
            payload_bytes(document),
        )
    }


async def test_identical_bytes_on_the_health_and_telemetry_streams_are_two_ingresses() -> None:
    world = await make_provider_world()
    document = {"observations": [reading(metric_key="device.rssi", value=-70, source_unit="dBm")]}

    telemetry = await world.processor.process(
        queue_message(provider_body(document, stream="telemetry"), message_id="a")
    )
    health = await world.processor.process(
        queue_message(provider_body(document, stream="health"), message_id="b")
    )

    assert telemetry.category == IngressFailureCategory.PROCESSED
    assert health.category == IngressFailureCategory.PROCESSED
    assert set(world.store.completions) == {
        provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, INTEGRATION, stream, payload_bytes(document))
        for stream in ProviderStream
    }


async def test_payloads_that_differ_only_in_observed_at_are_both_accepted() -> None:
    world = await make_provider_world()
    early = {"observations": [reading(observed_at="2026-10-30T11:58:00Z")]}
    late = {"observations": [reading(observed_at="2026-10-30T11:59:00Z")]}

    first = await world.processor.process(queue_message(provider_body(early), message_id="a"))
    second = await world.processor.process(queue_message(provider_body(late), message_id="b"))

    assert first.category == IngressFailureCategory.PROCESSED
    assert second.category == IngressFailureCategory.PROCESSED
    assert len(world.store.completions) == 2
    assert len({point.event_id for point in world.writer.points}) == 2


async def test_a_redelivery_after_completion_changes_nothing_even_after_decommission() -> None:
    world = await make_provider_world()
    body = provider_body()
    await world.processor.process(queue_message(body))
    world.set_integration(status=DeviceIntegrationStatus.DECOMMISSIONED)
    world.set_binding(status="revoked")
    world.clock[0] = NOW + timedelta(hours=1)
    before = snapshot(world)

    decision = await world.processor.process(queue_message(body, receive_count=2))

    assert decision.category == IngressFailureCategory.DUPLICATE
    assert snapshot(world) == before


async def test_a_redelivery_before_completion_is_processed_again_then_completes_once() -> None:
    world = await make_provider_world()
    body = provider_body()
    world.subject.fail_next("accept_ingress", throttled())

    failed = await world.processor.process(queue_message(body))
    retried = await world.processor.process(queue_message(body, receive_count=2))
    replayed = await world.processor.process(queue_message(body, receive_count=3))

    assert failed.category == IngressFailureCategory.STORE_UNAVAILABLE
    assert retried.category == IngressFailureCategory.PROCESSED
    assert replayed.category == IngressFailureCategory.DUPLICATE
    assert len(world.store.completions) == 1
    assert {point.event_id for point in world.writer.points} == {world.writer.points[0].event_id}


async def test_out_of_order_delivery_never_regresses_the_ingest_state() -> None:
    world = await make_provider_world()
    newer = provider_body(
        {"observations": [reading(observed_at="2026-10-30T11:59:00Z", sequence=2)]},
        received_at_ms=RECEIVED_MS + 1_000,
    )
    older = provider_body(
        {"observations": [reading(observed_at="2026-10-30T11:58:00Z", sequence=1)]},
        received_at_ms=RECEIVED_MS,
    )

    await world.processor.process(queue_message(newer, message_id="newer"))
    after_newer = {
        "component": dict(world.store.component_states[DEFAULT_COMPONENT]),
        "device": dict(world.store.device_states[DEVICE]),
    }
    decision = await world.processor.process(queue_message(older, message_id="older"))

    assert decision.category == IngressFailureCategory.PROCESSED
    component = world.store.component_states[DEFAULT_COMPONENT]
    assert component["last_observed_at"] == after_newer["component"]["last_observed_at"]
    assert component["last_observed_sequence"] == 2
    assert component["last_received_at"] == after_newer["component"]["last_received_at"]
    assert (
        world.store.device_states[DEVICE]["last_received_at"]
        == (after_newer["device"]["last_received_at"])
    )
    assert len(world.writer.points) == 2


async def test_a_completion_recorded_while_processing_turns_the_late_worker_into_a_noop() -> None:
    world = await make_provider_world()
    body = provider_body()
    ingress_id = provider_ingress_id(
        MQTT_DIRECT_PROVIDER_KEY,
        INTEGRATION,
        ProviderStream.TELEMETRY,
        payload_bytes({"observations": [reading()]}),
    )

    def another_worker_completes() -> None:
        world.store.completions[ingress_id] = {"outcome": "processed", "tenant_id": "tenant-a"}

    world.writer.before_write = another_worker_completes

    decision = await world.processor.process(queue_message(body))

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.DUPLICATE
    assert world.store.connector_health == {}
    assert world.store.device_states == {}


async def test_a_duplicate_after_a_rejection_is_rejected_again_not_stored() -> None:
    world = await make_provider_world()
    world.set_binding(status="revoked")
    body = provider_body()

    first = await world.processor.process(queue_message(body))
    second = await world.processor.process(queue_message(body, receive_count=2))

    assert first.category == second.category == IngressFailureCategory.REJECTED
    reason = IngressAdmissionDenied.CREDENTIAL_INACTIVE.value
    assert world.count("ingest_admission_denied_total", reason=reason) == 2
    assert world.store.completions == {}
