from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import boto3
import pytest

from limnopulse_core.domain.health import HealthState
from limnopulse_core.domain.telemetry_v2 import QualityFlag, QualityState
from scripts.dev.sensor_sim import (
    Fault,
    FaultKind,
    LevelShift,
    Outage,
    Silence,
    SimulationConfig,
    simulate,
)
from tests.ingestion.test_alert_notification_scenario import (
    FIVE_MINUTES,
    METRIC,
    evaluate,
    seed_rule,
)
from tests.ingestion.test_health_scenarios import (
    CADENCE,
    UNCALIBRATED,
    Code,
    each,
    followed_by,
    simulation,
    station,
)
from tests.ingestion.test_provider_ingress_local import ProviderLocal
from tests.ingestion.test_sensor_sim_scenarios import (
    device_world,  # noqa: F401
    written,
)
from tests.support.health_stores import Finding, verdict
from tests.support.ingestion_harness import dynamodb_client
from tests.support.ingestion_probes import recent
from tests.support.ingestion_world import ASSET
from tests.support.notification_relay import RelayWorld, build_roles

pytestmark = pytest.mark.asyncio

PHASE = 10


async def test_every_plausible_point_is_stored_as_valid_whatever_happened_to_it(
    device_world: ProviderLocal,  # noqa: F811
) -> None:
    config = simulation(
        24,
        faults=(
            Fault(FaultKind.SPIKE, 0.3, 12.0),
            Fault(FaultKind.CLOCK_SKEW, 0.3, 607.0),
            Fault(FaultKind.OUT_OF_RANGE, 0.2, 1.0),
        ),
        silences=(Silence(4, 4),),
        outage=Outage(12, 6),
        level_shift=LevelShift(METRIC, 0.7, 9),
    )
    async with station(device_world) as probe:
        at = await probe.receive(config)
        before = written(device_world.bucket)
        found = await probe.health(at)

    expected = {
        (reading.metric_key, frame.observed_at): reading.value
        for frame in simulate(config)
        for reading in frame.readings
        if FaultKind.OUT_OF_RANGE not in reading.faults
    }
    selected = {
        key: fields["value"]
        for key, fields in before.items()
        if fields["quality_state"] == QualityState.VALID.value
    }
    flags = {flag for item in found.evidence.observations for flag in item.quality_flags}
    assert selected == expected
    assert 0 < len(selected) < len(before)
    assert flags == {QualityFlag.CLOCK_SKEW_FUTURE, QualityFlag.DELAYED}
    assert written(device_world.bucket) == before


@dataclass(frozen=True)
class Disturbance:
    config: SimulationConfig
    window_end: timedelta
    flags: tuple[QualityFlag, ...]
    state: HealthState
    findings: set[Finding]


JUMP = {(Code.ISOLATED_JUMP, METRIC)}
DELAYED = Disturbance(
    simulation(11, outage=Outage(7, 3), level_shift=LevelShift(METRIC, -0.7, 8)),
    CADENCE * 10,
    (QualityFlag.DELAYED,),
    HealthState.DEGRADED,
    UNCALIBRATED | each(Code.TELEMETRY_STALE) | JUMP,
)
SKEWED = Disturbance(
    simulation(
        10,
        faults=(Fault(FaultKind.CLOCK_SKEW, 1.0, 600.0),),
        level_shift=LevelShift(METRIC, -0.7, 7),
    ),
    CADENCE * 12,
    (QualityFlag.CLOCK_SKEW_FUTURE,),
    HealthState.HEALTHY,
    UNCALIBRATED | JUMP,
)
JUMPING = Disturbance(
    simulation(10, level_shift=LevelShift(METRIC, -0.7, 9)),
    CADENCE * 10,
    (),
    HealthState.HEALTHY,
    UNCALIBRATED | JUMP,
)


def alert_world(world: ProviderLocal, binaries: Path, start: datetime) -> RelayWorld:
    client = dynamodb_client()
    table = boto3.resource(
        "dynamodb",
        region_name="us-east-1",
        endpoint_url=client.meta.endpoint_url,
        aws_access_key_id="local",
        aws_secret_access_key="local",
    ).Table(world.tables.domain)
    seed_rule(table, ASSET, start, FIVE_MINUTES)
    return RelayWorld(build_roles(binaries), table, client.meta.endpoint_url, "http://127.0.0.1:9")


@pytest.mark.parametrize(
    "disturbance", [DELAYED, SKEWED, JUMPING], ids=["delayed", "clock-skewed", "jumping"]
)
async def test_a_rule_opens_on_the_readings_that_health_finds_fault_with(
    device_world: ProviderLocal,  # noqa: F811
    tmp_path: Path,
    disturbance: Disturbance,
) -> None:
    config = replace(disturbance.config, start=recent() - CADENCE * 12)
    end = config.start + disturbance.window_end
    async with station(device_world) as probe:
        found = await probe.health(await probe.receive(config))
    low = [
        item
        for item in found.evidence.observations
        if item.metric_key == METRIC and item.value < 4 and item.observed_at < end
    ]
    summary = evaluate(
        alert_world(device_world, tmp_path, config.start), device_world.bucket, end, FIVE_MINUTES
    )

    assert low and max(low, key=lambda item: item.observed_at).observed_at == end - CADENCE
    assert {item.quality_flags for item in low} == {disturbance.flags}
    assert verdict(found.component) == (disturbance.state, disturbance.findings)
    assert (summary["rules_evaluated"], summary["rules_with_error"]) == (1, 0)
    assert summary["incidents_fired"] == 1


async def test_silence_neither_opens_nor_resolves_an_incident(
    device_world: ProviderLocal,  # noqa: F811
    tmp_path: Path,
) -> None:
    start = recent() - CADENCE * 5 * PHASE
    good = replace(simulation(PHASE), start=start)
    low = followed_by(good, PHASE, silent_steps=PHASE, level_shift=LevelShift(METRIC, -0.7, 0))
    recovered = followed_by(low, PHASE, silent_steps=PHASE)
    world = alert_world(device_world, tmp_path, start)

    def after(phases: int) -> tuple[Any, ...]:
        at = start + CADENCE * PHASE * phases
        summary = evaluate(world, device_world.bucket, at, FIVE_MINUTES)
        assert (summary["rules_evaluated"], summary["rules_with_error"]) == (1, 0)
        return (
            summary["incidents_fired"],
            summary["incidents_recovered"],
            [item["status"] for item in world.items("alert_event")],
        )

    async with station(device_world) as probe:
        await probe.receive(good)
        assert after(1) == (0, 0, [])
        assert after(2) == (0, 0, [])
        await probe.receive(low)
        assert after(3) == (1, 0, ["open"])
        assert after(4) == (0, 0, ["open"])
        await probe.receive(recovered)
        assert after(5) == (0, 1, ["resolved"])
