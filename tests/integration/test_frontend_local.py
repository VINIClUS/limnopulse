"""Real local API + DynamoDB + Redis + InfluxDB. No HTTP stubs.
Run only against the disposable local stack documented in frontend/README.md.
"""

import os
from datetime import UTC, datetime, timedelta
from io import StringIO
from uuid import uuid4

import boto3
import httpx
import pytest
from influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS

from limnopulse_api.adapters.leads import DynamoLeadRepository
from limnopulse_core.domain.telemetry_v2 import (
    CanonicalObservation,
    QualityState,
    observation_event_id,
)
from limnopulse_core.domain.telemetry_v2_schema import encode_observation_line
from scripts.admin.export_leads import export_csv
from tests.support.telemetry_v2_vectors import scenario

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_FRONTEND_LOCAL_TESTS") != "1",
    reason="requires local API/DynamoDB/Redis/InfluxDB",
)


def canonical_point(base, *, tenant_id, asset_id, component_id, observed_at, value):
    data = base.model_dump()
    data["observation"]["observed_at"] = observed_at
    data["observation"]["value"] = value
    data["source"]["received_at"] = observed_at + timedelta(seconds=1)
    data["delivery"]["ingested_at"] = observed_at + timedelta(seconds=2)
    data["resolved"]["tenant_id"] = tenant_id
    data["resolved"]["asset_id"] = asset_id
    data["resolved"]["component_id"] = component_id
    data["event_id"] = observation_event_id(
        tenant_id, component_id, data["observation"]["metric_key"], observed_at
    )
    return encode_observation_line(CanonicalObservation.model_validate(data))


def test_real_summary_counts_valid_samples_of_every_component_and_enforces_tenant_access():
    headers = {"X-Dev-User-Sub": f"integration-{uuid4()}"}
    with httpx.Client(base_url="http://127.0.0.1:8000", headers=headers, timeout=30) as api:
        tenant = api.post(
            "/v1/tenants", json={"name": "Telemetry integration", "city": "Panorama - SP"}
        ).json()
        tid = tenant["tenant_id"]
        pond = api.post(f"/v1/tenants/{tid}/ponds", json={"name": "Summary test"}).json()
        asset_id = pond["asset_id"]
        path = f"/v2/tenants/{tid}/observations/summary"
        params = {"asset_id": asset_id, "metric_key": "water.dissolved_oxygen"}
        empty = api.get(path, params=params)
        assert empty.status_code == 200, empty.text
        assert empty.json()["series"] == []
        assert empty.json()["statistics"]["water.dissolved_oxygen"]["count"] == 0
        now = datetime.now(UTC) - timedelta(seconds=10)
        valid = next(
            o
            for o in scenario("legacy_sample").observations
            if o.observation.metric_key == "water.dissolved_oxygen"
        )
        out_of_range = scenario("out_of_range").observations[0]
        assert out_of_range.quality.state is QualityState.OUT_OF_RANGE
        components = ("cmp_" + "a" * 32, "cmp_" + "b" * 32)
        points = [
            canonical_point(
                valid,
                tenant_id=tid,
                asset_id=asset_id,
                component_id=components[i % 2],
                observed_at=now - timedelta(seconds=i),
                value=4.0 if i < 600 else 8.0,
            )
            for i in range(1800)
        ] + [
            canonical_point(
                out_of_range,
                tenant_id=tid,
                asset_id=asset_id,
                component_id=components[0],
                observed_at=now - timedelta(milliseconds=500 + i * 1000),
                value=75.0,
            )
            for i in range(100)
        ]
        with (
            InfluxDBClient(
                url="http://127.0.0.1:8086", token="local-dev-token", org="limnopulse"
            ) as influx,
            influx.write_api(write_options=SYNCHRONOUS) as writer,
        ):
            writer.write(bucket="limnopulse_raw", record=points)
        for period, interval in [("24h", "5m"), ("7d", "1h"), ("30d", "1h")]:
            response = api.get(path, params={**params, "period": period})
            assert response.status_code == 200, response.text
            result = response.json()
            assert result["interval"] == interval
            stats = result["statistics"]["water.dissolved_oxygen"]
            assert stats["count"] == 1800
            assert stats["mean"] == pytest.approx(20 / 3)
            assert stats["min"] == 4.0 and stats["max"] == 8.0
            assert 0 < len(result["series"]) <= 1800
        assert (
            api.get(path, params=params, headers={"X-Dev-User-Sub": "other-user"}).status_code
            == 403
        )
        missing = {**params, "asset_id": "ast_" + "0" * 32}
        assert api.get(path, params=missing).status_code == 404


def test_real_lead_survives_repository_recreation_and_exports():
    marker = f"local-{uuid4()}@example.com"
    start = datetime.now(UTC) - timedelta(seconds=1)
    response = httpx.post(
        "http://127.0.0.1:8000/v1/leads",
        json={
            "name": "Local Persistence",
            "email": marker,
            "source": "integration",
            "consent": True,
        },
        timeout=10,
    )
    assert response.status_code == 201, response.text
    db = boto3.client(
        "dynamodb",
        region_name="us-east-1",
        endpoint_url="http://127.0.0.1:8001",
        aws_access_key_id="local",
        aws_secret_access_key="local",
    )
    repository = DynamoLeadRepository("LimnopulseDomain", db)
    output = StringIO()
    export_csv(repository, start, datetime.now(UTC) + timedelta(seconds=1), output)
    assert marker in output.getvalue()
    assert response.json()["lead_id"] in output.getvalue()
