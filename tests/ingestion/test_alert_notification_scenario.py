import hashlib
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
import pytest

from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from scripts.dev.sensor_sim import Excursion, Fault, FaultKind, SimulationConfig
from tests.ingestion.test_provider_ingress_local import ProviderLocal
from tests.ingestion.test_sensor_sim_scenarios import (
    INTERVAL,
    SEED,
    device_world,  # noqa: F401
    stream_through_the_worker,
    written,
)
from tests.support.influx_harness import influx_settings
from tests.support.ingestion_contract_kits import COMPONENT, TENANT
from tests.support.ingestion_harness import dynamodb_client
from tests.support.ingestion_probes import points, recent
from tests.support.notification_relay import RelayWorld, build_roles, fixed
from tests.support.novu_fake import NovuFake, running_novu_fake

METRIC = "water.dissolved_oxygen"
PHASE_STEPS = 10
PHASE = INTERVAL * PHASE_STEPS
RULE = "rule_low_oxygen"
MEMBERS = ("user_owner", "user_operator")


def seed_rule(table: Any, asset_id: str, due: datetime) -> None:
    digest = hashlib.sha256(f"{TENANT}\0{RULE}".encode()).digest()
    bucket = int.from_bytes(digest[:8], "big") % 64
    table.put_item(
        Item={
            "PK": f"TENANT#{TENANT}",
            "SK": f"ALERT_RULE#{RULE}",
            "entity_type": "alert_rule",
            "tenant_id": TENANT,
            "rule_id": RULE,
            "name": "Oxigênio baixo",
            "asset_id": asset_id,
            "component_id": COMPONENT,
            "metric_key": METRIC,
            "operator": "<",
            "threshold": Decimal(4),
            "aggregation": "mean",
            "window": "5m",
            "duration": "0s",
            "severity": "critical",
            "cooldown_seconds": 0,
            "version": 1,
            "evaluation_revision": 1,
            "enabled": True,
            "status": "active",
            "channels": ["email", "telegram"],
            "next_evaluation_at": fixed(due),
            "GSI1PK": f"ALERT_EVALUATION#V1#BUCKET#{bucket:02d}",
            "GSI1SK": f"{fixed(due)}#TENANT#{TENANT}#RULE#{RULE}",
        }
    )


def evaluate(world: RelayWorld, bucket: str, at: datetime) -> dict[str, Any]:
    influx = influx_settings()
    return world.run(
        "alert-evaluator",
        "run",
        f"--evaluation-time={at.isoformat()}",
        "--expected-sample-interval=30s",
        "--allowed-lateness=0s",
        "--max-sample-age=2m",
        INFLUXDB_URL=influx.url,
        INFLUXDB_TOKEN=influx.token,
        INFLUXDB_ORG=influx.org,
        INFLUXDB_BUCKET_RAW=bucket,
    )


def relay_until_drained(world: RelayWorld, novu: NovuFake) -> dict[str, int]:
    totals = {"accepted": 0, "confirmed": 0}
    for _ in range(5):
        novu.settle()
        summary = world.relay()
        totals = {name: count + summary[name] for name, count in totals.items()}
        world.pass_time(timedelta(minutes=1))
    return totals


@pytest.mark.asyncio
async def test_an_oxygen_drop_notifies_every_member_of_the_opening_and_the_recovery(
    device_world: ProviderLocal,  # noqa: F811
    tmp_path: Path,
) -> None:
    start = recent() - 3 * PHASE
    config = SimulationConfig(
        seed=SEED,
        steps=3 * PHASE_STEPS,
        interval=INTERVAL,
        start=start,
        faults=(Fault(FaultKind.DUPLICATE, 0.3, 1.0),),
        excursion=Excursion(METRIC, 1.5, PHASE_STEPS, PHASE_STEPS),
    )
    await stream_through_the_worker(device_world, config)
    low = [
        at
        for (metric, at), fields in written(device_world.bucket).items()
        if metric == METRIC and fields["value"] < 4
    ]
    assert len(low) == PHASE_STEPS
    asset_id = next(iter({dict(tags)["asset_id"] for _, tags, _ in points(device_world.bucket)}))
    client = dynamodb_client()
    table = boto3.resource(
        "dynamodb",
        region_name="us-east-1",
        endpoint_url=client.meta.endpoint_url,
        aws_access_key_id="local",
        aws_secret_access_key="local",
    ).Table(device_world.tables.domain)
    seed_rule(table, asset_id, start)

    with running_novu_fake() as novu:
        world = RelayWorld(build_roles(tmp_path), table, client.meta.endpoint_url, novu.url)
        for member in MEMBERS:
            world.add_member(TENANT, member)

        evaluate(world, device_world.bucket, start + PHASE)
        assert world.items("notification_outbox") == []

        evaluate(world, device_world.bucket, start + 2 * PHASE)
        assert relay_until_drained(world, novu) == {"accepted": 2, "confirmed": 2}
        assert {kind for kind, _ in novu.sent()} == {"opening"}

        evaluate(world, device_world.bucket, start + 3 * PHASE)
        assert relay_until_drained(world, novu) == {"accepted": 2, "confirmed": 2}

        assert sorted(novu.sent()) == sorted(
            (kind, notification_subscriber_id(TENANT, member))
            for kind in ("opening", "recovery")
            for member in MEMBERS
        )
        assert novu.peak_concurrency == 1
        assert [item["kind"] for item in world.items("notification_outbox")].count("opening") == 1
