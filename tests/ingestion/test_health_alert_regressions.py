from dataclasses import replace
from pathlib import Path
from typing import Any

import boto3
import pytest

from limnopulse_core.domain.telemetry_v2 import QualityFlag, QualityState
from scripts.dev.sensor_sim import (
    Fault,
    FaultKind,
    LevelShift,
    Outage,
    Silence,
    simulate,
)
from tests.ingestion.test_alert_notification_scenario import (
    FIVE_MINUTES,
    METRIC,
    evaluate,
    seed_rule,
)
from tests.ingestion.test_health_scenarios import CADENCE, followed_by, simulation, station
from tests.ingestion.test_provider_ingress_local import ProviderLocal
from tests.ingestion.test_sensor_sim_scenarios import (
    _hard_deadline,  # noqa: F401
    device_world,  # noqa: F401
    written,
)
from tests.support.health_stores import stored_health
from tests.support.ingestion_harness import dynamodb_client
from tests.support.ingestion_probes import recent
from tests.support.ingestion_world import ASSET
from tests.support.notification_relay import RelayWorld, build_roles

pytestmark = pytest.mark.asyncio

PHASE = 10


async def test_a_rule_selects_every_plausible_point_whatever_health_finds_in_it(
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
        found = await stored_health(device_world.tables, device_world.bucket, at)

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
    assert found.component.reasons
    assert written(device_world.bucket) == before


async def test_silence_neither_opens_nor_resolves_an_incident(
    device_world: ProviderLocal,  # noqa: F811
    tmp_path: Path,
) -> None:
    start = recent() - CADENCE * 5 * PHASE
    good = replace(simulation(PHASE), start=start)
    low = followed_by(good, PHASE, silent_steps=PHASE, level_shift=LevelShift(METRIC, -0.7, 0))
    recovered = followed_by(low, PHASE, silent_steps=PHASE)
    client = dynamodb_client()
    table = boto3.resource(
        "dynamodb",
        region_name="us-east-1",
        endpoint_url=client.meta.endpoint_url,
        aws_access_key_id="local",
        aws_secret_access_key="local",
    ).Table(device_world.tables.domain)
    seed_rule(table, ASSET, start, FIVE_MINUTES)
    world = RelayWorld(build_roles(tmp_path), table, client.meta.endpoint_url, "http://127.0.0.1:9")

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
