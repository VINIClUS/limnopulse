import asyncio
import io
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_deployments import deployment_to_item
from limnopulse_core.domain.health import HealthReasonCode, HealthState, assess_component
from limnopulse_core.domain.telemetry_v2 import QualityFlag, QualityState
from limnopulse_workers.admin import telemetry_quarantine
from scripts.dev.sensor_sim import (
    DEFAULT_METRICS,
    Excursion,
    Fault,
    FaultKind,
    LevelShift,
    Outage,
    Silence,
    SimulationConfig,
    deliveries,
    iot_delivery,
    simulate,
)
from tests.ingestion.test_p3_acceptance_ingestion import remove_deployments, stream_settings
from tests.ingestion.test_provider_ingress_local import ProviderLocal, WaitHandled
from tests.ingestion.test_sensor_sim_scenarios import (
    DEVICE as IDENTITY,
)
from tests.ingestion.test_sensor_sim_scenarios import (
    SEED,
    device_world,  # noqa: F401
)
from tests.support.health_stores import Finding, StoredHealth, stored_health, verdict
from tests.support.ingestion_contract_kits import TENANT
from tests.support.ingestion_harness import IngestionStream, dynamodb_client, kinesis_client
from tests.support.ingestion_probes import quarantine_rows, recent
from tests.support.ingestion_world import DEPLOYMENT, stream_records

pytestmark = pytest.mark.asyncio

CADENCE = timedelta(minutes=5)
OXYGEN = "water.dissolved_oxygen"
SALINITY = "water.salinity"
Code = HealthReasonCode
State = HealthState
HEALTHY_LINK: tuple[HealthState, set[Finding]] = (State.HEALTHY, set())
COMPONENT_FAULT = (State.DEGRADED, {(Code.COMPONENT_DEGRADED, None)})


def each(code: HealthReasonCode, metrics: tuple[str, ...] = DEFAULT_METRICS) -> set[Finding]:
    return {(code, metric) for metric in metrics}


UNCALIBRATED = each(Code.CALIBRATION_UNKNOWN)
HEALTHY = (State.HEALTHY, UNCALIBRATED)
STALE = (State.DEGRADED, UNCALIBRATED | each(Code.TELEMETRY_STALE))


def simulation(steps: int, **changes: Any) -> SimulationConfig:
    return SimulationConfig(
        seed=SEED, steps=steps, interval=CADENCE, start=recent() - CADENCE * steps, **changes
    )


def followed_by(
    config: SimulationConfig, steps: int, *, silent_steps: int = 0, **changes: Any
) -> SimulationConfig:
    first = config.steps + silent_steps
    fresh: dict[str, Any] = {
        "faults": (),
        "excursion": None,
        "silences": (),
        "outage": None,
        "level_shift": None,
    }
    return replace(
        config,
        seed=config.seed + first,
        steps=steps,
        start=config.start + config.interval * first,
        first_sequence=config.first_sequence + first,
        **(fresh | changes),
    )


@dataclass
class Station:
    world: ProviderLocal
    wait_handled: WaitHandled
    handled: int = 0

    async def receive(
        self, config: SimulationConfig, first: int = 0, stop: int | None = None
    ) -> datetime:
        end = config.steps if stop is None else stop
        items = [
            item
            for item in deliveries(config, IDENTITY)
            if first <= config.delivery_step(item["step"]) < end
        ]
        for item in items:
            self.world.send(json.dumps(item["message"]))
            self.handled += 1
        await self.wait_handled(self.handled)
        assert self.world.handled(category="processed") == self.handled
        return config.start + CADENCE * (end - 1) + timedelta(seconds=5)

    async def health(self, at: datetime) -> StoredHealth:
        return await stored_health(self.world.tables, self.world.bucket, at)

    async def component_verdict(self, at: datetime) -> tuple[HealthState, set[Finding]]:
        return verdict((await self.health(at)).component)


@asynccontextmanager
async def station(world: ProviderLocal) -> AsyncIterator[Station]:
    async with world.worker() as wait_handled:
        yield Station(world, wait_handled)
    assert await world.drained()


async def test_a_regular_cadence_is_healthy_at_every_level(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    async with station(device_world) as probe:
        found = await probe.health(await probe.receive(simulation(8)))

    assert verdict(found.component) == HEALTHY
    assert verdict(found.device) == HEALTHY_LINK
    assert verdict(found.connector) == HEALTHY_LINK


async def test_silence_goes_stale_then_offline_then_lost_and_needs_three_receipts_to_return(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    before = simulation(5)
    silent = (State.DEGRADED, UNCALIBRATED | {(Code.TELEMETRY_STALE, None)})
    offline = (State.FAILED, {(Code.DEVICE_OFFLINE, None), (Code.COMPONENT_DEGRADED, None)})
    async with station(device_world) as probe:
        last = await probe.receive(before)
        fresh = await probe.health(last + timedelta(minutes=14))
        stale = await probe.health(last + timedelta(minutes=16))
        unreachable = await probe.health(last + timedelta(minutes=21))
        lost = await probe.health(last + timedelta(hours=3))
        back = followed_by(before, 3, silent_steps=6)
        returning = [
            await probe.health(await probe.receive(back, step, step + 1)) for step in range(3)
        ]

    assert verdict(fresh.component) == HEALTHY
    assert (verdict(stale.component), verdict(stale.device)) == (silent, COMPONENT_FAULT)
    assert (verdict(unreachable.component), verdict(unreachable.device)) == (silent, offline)
    assert verdict(unreachable.connector) == (
        State.UNKNOWN,
        {(Code.CONNECTOR_SILENT, None)},
    )
    assert verdict(lost.component) == (
        State.FAILED,
        UNCALIBRATED
        | each(Code.TELEMETRY_STALE)
        | {(Code.TELEMETRY_STALE, None), (Code.TELEMETRY_LOST, None)},
    )
    assert verdict(lost.device) == offline
    assert [verdict(item.component) for item in returning] == [STALE, STALE, HEALTHY]
    assert [verdict(item.device) for item in returning] == [
        COMPONENT_FAULT,
        COMPONENT_FAULT,
        HEALTHY_LINK,
    ]


async def test_a_flapping_cadence_stays_stale_instead_of_toggling(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    reporting = (0, 1, 2, 3, 7, 8, 12, 13, 17, 18, 19)
    silences = tuple(Silence(step, 1) for step in range(20) if step not in reporting)
    config = simulation(20, silences=silences)
    async with station(device_world) as probe:
        await probe.receive(config, 0, 3)
        found = [
            await probe.component_verdict(await probe.receive(config, step, step + 1))
            for step in reporting[3:]
        ]

    assert found == [HEALTHY, *[STALE] * 6, HEALTHY]


async def test_a_buffered_reconnection_is_one_receipt_and_stays_stale_until_two_more(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    config = simulation(15, outage=Outage(4, 8))
    async with station(device_world) as probe:
        await probe.receive(config, 0, 12)
        found = [
            await probe.health(await probe.receive(config, step, step + 1)) for step in (12, 13, 14)
        ]

    flushed = [
        item for item in found[0].evidence.observations if QualityFlag.DELAYED in item.quality_flags
    ]
    assert len(found[0].evidence.observations) == 13 * len(DEFAULT_METRICS)
    assert len({item.received_at for item in found[0].evidence.observations}) == 5
    assert flushed and len({item.received_at for item in flushed}) == 1
    assert [verdict(item.component) for item in found] == [STALE, STALE, HEALTHY]
    assert [verdict(item.device) for item in found] == [
        COMPONENT_FAULT,
        COMPONENT_FAULT,
        HEALTHY_LINK,
    ]


async def test_a_reconnection_after_the_evidence_window_is_unknown_until_two_more_receipts(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    config = simulation(30, outage=Outage(2, 25))
    async with station(device_world) as probe:
        await probe.receive(config, 0, 27)
        found = [
            await probe.component_verdict(await probe.receive(config, step, step + 1))
            for step in (27, 28, 29)
        ]

    unproven = (State.UNKNOWN, UNCALIBRATED | each(Code.FRESHNESS_INCONCLUSIVE))
    assert found == [unproven, unproven, HEALTHY]


async def test_a_quarantine_replay_never_makes_a_silent_component_look_alive(
    device_world: ProviderLocal,  # noqa: F811
    ingestion_stream: IngestionStream,
) -> None:
    config = simulation(12)
    async with station(device_world) as probe:
        await probe.receive(config, 0, 4)
        remove_deployments(device_world)
        at = await probe.receive(config, 4)
        for form in ("mirror", "history", "current"):
            device_world.subject.put(deployment_to_item(DEPLOYMENT, form=form))
        before = await probe.health(at)

        rows = await quarantine_rows(device_world.tables)
        out = io.StringIO()
        code = await asyncio.to_thread(
            telemetry_quarantine.main,
            ["replay", "--tenant", TENANT, "--apply", "--entry", *(row.entry_key for row in rows)],
            settings=stream_settings(device_world, ingestion_stream),
            dynamodb_client=dynamodb_client(),
            kinesis_client=kinesis_client(),
            out=out,
            err=io.StringIO(),
        )
        assert code == 0, out.getvalue()
        records = stream_records(kinesis_client(), ingestion_stream.name, expected=8)
        assert len(records) == 8
        for record in records:
            device_world.send(record.body)
        await probe.wait_handled(probe.handled + 8, category="processed")
        after = await probe.health(at)

    replayed = [
        item for item in after.evidence.observations if QualityFlag.REPLAY in item.quality_flags
    ]
    first_receipts = {row.received_at for row in rows}
    newest_original_ingest = max(item.ingested_at for item in before.evidence.observations)
    assert len(rows) == len(replayed) == 8 * len(DEFAULT_METRICS)
    assert {item.received_at for item in replayed} == first_receipts
    assert min(item.ingested_at for item in replayed) > newest_original_ingest
    assert verdict(before.component) == (
        State.DEGRADED,
        UNCALIBRATED | {(Code.TELEMETRY_STALE, None)},
    )
    assert verdict(before.device) == COMPONENT_FAULT
    assert verdict(before.connector) == (State.FAILED, {(Code.NOTHING_ACCEPTED, None)})
    assert (after.component, after.device, after.connector) == (
        before.component,
        before.device,
        before.connector,
    )

    unflagged = after.evidence.model_copy(
        update={
            "observations": tuple(
                item.model_copy(update={"quality_flags": ()})
                for item in after.evidence.observations
            )
        }
    )
    assert verdict(assess_component(unflagged, evaluated_at=at)) == HEALTHY


@pytest.mark.parametrize("same_message", [True, False], ids=["same-message", "same-readings"])
async def test_a_duplicate_delivery_keeps_one_copy_and_the_verdict_of_a_single_one(
    device_world: ProviderLocal,  # noqa: F811
    same_message: bool,
) -> None:
    config = simulation(6)
    lag = timedelta(seconds=4)
    copier = IDENTITY if same_message else replace(IDENTITY, with_sequence=False)
    at = config.start + CADENCE * 5 + 2 * lag
    async with station(device_world) as probe:
        await probe.receive(config)
        once = await probe.health(at)
        for frame in simulate(config):
            copy = iot_delivery(replace(frame, received_at=frame.received_at + lag), copier)
            device_world.send(json.dumps(copy["message"]))
        await probe.wait_handled(12)
        twice = await probe.health(at)

    moved = timedelta(0) if same_message else lag
    category = "duplicate" if same_message else "processed"
    receipts = [
        {item.event_id: item.received_at for item in found.evidence.observations}
        for found in (once, twice)
    ]
    marks = [found.evidence.last_received_at for found in (once, twice)]
    assert device_world.handled(category=category) == (6 if same_message else 12)
    assert len(twice.evidence.observations) == len(receipts[1]) == 6 * len(DEFAULT_METRICS)
    assert receipts[1] == {event: received + moved for event, received in receipts[0].items()}
    assert marks[0] is not None and marks[1] == marks[0] + moved
    assert marks[1] == max(receipts[1].values())
    assert verdict(once.component) == verdict(twice.component) == HEALTHY
    assert verdict(once.device) == verdict(twice.device) == HEALTHY_LINK
    assert verdict(once.connector) == verdict(twice.connector) == HEALTHY_LINK


async def test_out_of_order_delivery_gives_the_verdict_of_the_ordered_one(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    config = simulation(12, faults=(Fault(FaultKind.OUT_OF_ORDER, 0.4, 2.0),))
    async with station(device_world) as probe:
        found = await probe.health(await probe.receive(config))

    assert device_world.metrics.total("ingress_sequence_events_total", event="late") > 0
    assert len(found.evidence.observations) == 12 * len(DEFAULT_METRICS)
    assert verdict(found.component) == HEALTHY
    assert verdict(found.device) == HEALTHY_LINK


async def test_late_messages_are_judged_when_they_arrive_not_when_they_were_measured(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    good = simulation(3, metrics=(SALINITY,))
    late = followed_by(good, 3, faults=(Fault(FaultKind.OUT_OF_RANGE, 1.0, 1.0),))
    newer = followed_by(late, 3)
    delay = CADENCE * 6
    async with station(device_world) as probe:
        await probe.receive(good)
        before = await probe.health(await probe.receive(newer))
        for frame in simulate(late):
            message = iot_delivery(replace(frame, received_at=frame.received_at + delay), IDENTITY)[
                "message"
            ]
            device_world.send(json.dumps(message))
        await probe.wait_handled(9, category="processed")
        after = await probe.health(late.start + delay + CADENCE * 2 + timedelta(seconds=5))

    uncalibrated = each(Code.CALIBRATION_UNKNOWN, (SALINITY,))
    by_receipt = sorted(after.evidence.observations, key=lambda item: item.received_at)
    by_measurement = sorted(after.evidence.observations, key=lambda item: item.observed_at)
    out_of_range = [QualityState.OUT_OF_RANGE] * 3
    assert device_world.metrics.total("ingress_sequence_events_total", event="late") == 3
    assert [item.quality_state for item in by_receipt[6:]] == out_of_range
    assert [item.quality_state for item in by_measurement[3:6]] == out_of_range
    assert verdict(before.component) == (State.HEALTHY, uncalibrated)
    assert verdict(after.component) == (
        State.UNRELIABLE,
        uncalibrated | each(Code.VALUES_OUT_OF_RANGE, (SALINITY,)),
    )
    assert verdict(after.device) == COMPONENT_FAULT


async def test_out_of_range_values_enter_and_leave_after_three_consecutive_readings(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    good = simulation(3, metrics=(SALINITY,))
    bad = followed_by(good, 3, faults=(Fault(FaultKind.OUT_OF_RANGE, 1.0, 1.0),))
    recovered = followed_by(bad, 3)
    async with station(device_world) as probe:
        await probe.receive(good)
        found = [
            await probe.component_verdict(await probe.receive(config, step, step + 1))
            for config in (bad, recovered)
            for step in range(3)
        ]

    uncalibrated = each(Code.CALIBRATION_UNKNOWN, (SALINITY,))
    healthy = (State.HEALTHY, uncalibrated)
    unreliable = (State.UNRELIABLE, uncalibrated | each(Code.VALUES_OUT_OF_RANGE, (SALINITY,)))
    assert found == [healthy, healthy, unreliable, unreliable, unreliable, healthy]


@pytest.mark.parametrize(
    ("change", "jumps"),
    [
        ({"level_shift": LevelShift(OXYGEN, 0.7, 5)}, 1),
        ({"level_shift": LevelShift(OXYGEN, 0.2, 5)}, 0),
        ({"excursion": Excursion(OXYGEN, 14.0, 5, 1)}, 2),
    ],
    ids=["persistent-step", "small-step", "one-spike"],
)
async def test_a_step_is_one_jump_and_a_spike_is_two_and_both_are_information(
    device_world: ProviderLocal,  # noqa: F811
    change: dict[str, Any],
    jumps: int,
) -> None:
    async with station(device_world) as probe:
        found = await probe.health(await probe.receive(simulation(10, **change)))

    expected = {(Code.ISOLATED_JUMP, OXYGEN)} if jumps else set()
    counted = [
        item.occurrences for item in found.component.reasons if item.code is Code.ISOLATED_JUMP
    ]
    assert verdict(found.component) == (State.HEALTHY, UNCALIBRATED | expected)
    assert sum(counted) == jumps
    assert found.component.degradation_score == 0


@pytest.mark.parametrize("skew_seconds", [3607, 3600, -3607], ids=["ahead", "aligned", "behind"])
async def test_a_wrong_device_clock_and_its_correction_stay_healthy(
    device_world: ProviderLocal,  # noqa: F811
    skew_seconds: int,
) -> None:
    wrong = simulation(6, faults=(Fault(FaultKind.CLOCK_SKEW, 1.0, float(skew_seconds)),))
    corrected = followed_by(wrong, 6)
    async with station(device_world) as probe:
        while_wrong = await probe.health(await probe.receive(wrong))
        after = [
            await probe.component_verdict(await probe.receive(corrected, step, step + 1))
            for step in range(6)
        ]

    received = sorted(while_wrong.evidence.observations, key=lambda item: item.received_at)
    offset = received[0].observed_at - received[0].received_at
    assert abs(offset - timedelta(seconds=skew_seconds)) < timedelta(seconds=5)
    assert verdict(while_wrong.component) == HEALTHY
    assert after == [HEALTHY] * 6


async def test_bad_readings_from_a_wrong_clock_do_not_outlive_its_correction(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    wrong = simulation(
        4,
        metrics=(SALINITY,),
        faults=(Fault(FaultKind.CLOCK_SKEW, 1.0, 3607.0), Fault(FaultKind.OUT_OF_RANGE, 1.0, 1.0)),
    )
    corrected = followed_by(wrong, 3)
    async with station(device_world) as probe:
        found = [await probe.health(await probe.receive(config)) for config in (wrong, corrected)]

    uncalibrated = each(Code.CALIBRATION_UNKNOWN, (SALINITY,))
    newest_observed = max(found[1].evidence.observations, key=lambda item: item.observed_at)
    assert newest_observed.quality_state is QualityState.OUT_OF_RANGE
    assert [verdict(item.component) for item in found] == [
        (State.UNRELIABLE, uncalibrated | each(Code.VALUES_OUT_OF_RANGE, (SALINITY,))),
        (State.HEALTHY, uncalibrated),
    ]


async def test_a_metric_that_stops_alone_is_stale_while_the_others_stay_fresh(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    config = simulation(33, silences=(Silence(4, None, OXYGEN),))
    stopped = (State.DEGRADED, UNCALIBRATED | {(Code.TELEMETRY_STALE, OXYGEN)})
    async with station(device_world) as probe:
        found = [
            await probe.health(await probe.receive(config, first, stop))
            for first, stop in ((0, 6), (6, 7), (7, 33))
        ]

    assert [verdict(item.component) for item in found] == [HEALTHY, stopped, stopped]
    assert verdict(found[-1].device) == COMPONENT_FAULT
    assert verdict(found[-1].connector) == HEALTHY_LINK
