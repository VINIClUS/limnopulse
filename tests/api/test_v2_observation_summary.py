import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from influxdb_client.client.flux_table import FluxRecord, FluxTable, TableList

from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_api.api.v2 import telemetry_dependencies
from limnopulse_api.api.v2.routers import observations as observations_router
from limnopulse_api.auth.dev import DevAuthProvider
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.telemetry_v2_schema import flux_string_literal

NOW = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
TENANT = "tnt_a"
OTHER_TENANT = "tnt_other"
ASSET_ID = "ast_" + "1" * 32
OTHER_ASSET_ID = "ast_" + "4" * 32
COMPONENT_ID = "cmp_" + "2" * 32
DEVICE_ID = "dev_" + "3" * 32
HEADERS = {"X-Dev-User-Sub": "sub_1"}
SUMMARY = f"/tenants/{TENANT}/observations/summary"
ORG = "org-under-test"
BUCKET = "raw"
PERIODS = {
    "24h": (timedelta(hours=24), "5m"),
    "7d": (timedelta(days=7), "1h"),
    "30d": (timedelta(days=30), "1h"),
}
CATALOG_UNITS = {
    definition.metric_key: definition.canonical_unit for definition in metric_catalog()
}


class FakeQueryApi:
    def __init__(self, tables: list[FluxTable] | None = None, error: Exception | None = None):
        self.tables = tables or []
        self.error = error
        self.calls: list[tuple[str, str | None]] = []

    def query(self, query: str, org: str | None = None, **kwargs: object) -> TableList:
        self.calls.append((query, org))
        if self.error is not None:
            raise self.error
        result = TableList()
        result.extend(self.tables)
        return result


class FakeMembershipService:
    def __init__(self, role: TenantRole) -> None:
        self.role = role

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        if (cognito_sub, tenant_id) != ("sub_1", TENANT):
            return None
        return Membership(
            tenant_id=tenant_id,
            cognito_sub=cognito_sub,
            role=self.role,
            created_at=NOW,
            updated_at=NOW,
            version=1,
        )


class FakeSiteAssets:
    def __init__(self, calls: list[tuple[str, str, str]]) -> None:
        self.calls = calls
        self.assets = {(TENANT, ASSET_ID), (OTHER_TENANT, OTHER_ASSET_ID)}

    async def get_asset(self, tenant_id: str, asset_id: str) -> object | None:
        self.calls.append(("get_asset", tenant_id, asset_id))
        found = (tenant_id, asset_id) in self.assets
        return SimpleNamespace(tenant_id=tenant_id, asset_id=asset_id) if found else None


class FakeDeviceComponents:
    def __init__(self, calls: list[tuple[str, str, str]]) -> None:
        self.calls = calls

    async def get_device(self, tenant_id: str, device_id: str) -> object | None:
        self.calls.append(("get_device", tenant_id, device_id))
        return None

    async def get_component(self, tenant_id: str, component_id: str) -> object | None:
        self.calls.append(("get_component", tenant_id, component_id))
        return None


class Harness(SimpleNamespace):
    client: TestClient
    query_api: FakeQueryApi
    lookups: list[tuple[str, str, str]]
    app: FastAPI


def build_app(
    *,
    role: TenantRole = TenantRole.VIEWER,
    query_api: FakeQueryApi | None = None,
    with_reader: bool = True,
) -> Harness:
    app = FastAPI()
    app.include_router(observations_router.router)
    app.state.auth_provider = DevAuthProvider()
    app.state.membership_service = FakeMembershipService(role)
    lookups: list[tuple[str, str, str]] = []
    app.state.site_asset_repository = FakeSiteAssets(lookups)
    app.state.device_component_repository = FakeDeviceComponents(lookups)
    query_api = query_api if query_api is not None else FakeQueryApi()
    app.state.observation_reader = (
        InfluxObservationReader(query_api=query_api, org=ORG, bucket=BUCKET)
        if with_reader
        else None
    )
    app.dependency_overrides[telemetry_dependencies.get_clock] = lambda: lambda: NOW
    return Harness(
        client=TestClient(app, headers=HEADERS), query_api=query_api, lookups=lookups, app=app
    )


def record(
    result: str, metric_key: str, value: float | int, at: datetime | None = None
) -> FluxRecord:
    values: dict[str, object] = {
        "result": result,
        "table": 0,
        "metric_key": metric_key,
        "value": value,
    }
    if at is not None:
        values["_time"] = at
    return FluxRecord(table=0, values=values)


def table_of(*records: FluxRecord) -> FluxTable:
    table = FluxTable()
    table.records = list(records)
    return table


def only_query(harness: Harness) -> str:
    assert len(harness.query_api.calls) == 1
    query, org = harness.query_api.calls[0]
    assert org == ORG
    return query


def range_bounds(query: str) -> tuple[str, str]:
    match = re.search(r"range\(\s*start\s*:\s*(.+?)\s*,\s*stop\s*:\s*(.+?)\s*\)\s*\n", query)
    assert match is not None, query
    return match.group(1), match.group(2)


def flux_time(value: datetime) -> str:
    return f"time(v: {flux_string_literal(value.strftime('%Y-%m-%dT%H:%M:%S.%fZ'))})"


def oxygen_and_ph_tables() -> list[FluxTable]:
    first = datetime(2026, 10, 18, 11, 5, tzinfo=UTC)
    second = datetime(2026, 10, 18, 11, 10, tzinfo=UTC)
    return [
        table_of(
            record("series", "water.ph", 7.25, second),
            record("series", "water.dissolved_oxygen", 6.5, second),
            record("series", "water.dissolved_oxygen", 6.0, first),
        ),
        table_of(
            record("mean", "water.dissolved_oxygen", 6.25),
            record("mean", "water.ph", 7.25),
        ),
        table_of(
            record("min", "water.dissolved_oxygen", 5.5, first),
            record("min", "water.ph", 7.0, second),
        ),
        table_of(
            record("max", "water.dissolved_oxygen", 7.0, second),
            record("max", "water.ph", 7.5, second),
        ),
        table_of(
            record("count", "water.dissolved_oxygen", 4),
            record("count", "water.ph", 2),
        ),
    ]


def summary_params(*metric_keys: str, period: str | None = None) -> list[tuple[str, str]]:
    params = [("asset_id", ASSET_ID), *(("metric_key", key) for key in metric_keys)]
    if period is not None:
        params.append(("period", period))
    return params


def test_the_application_mounts_the_summary_route() -> None:
    settings = Settings(_env_file=None, app_env="test", auth_mode="dev")
    paths = create_app(settings).openapi()["paths"]
    assert "/v2/tenants/{tenant_id}/observations/summary" in paths
    assert set(paths["/v2/tenants/{tenant_id}/observations/summary"]) == {"get"}


def test_summary_returns_statistics_and_series_for_the_requested_metrics() -> None:
    harness = build_app(query_api=FakeQueryApi(oxygen_and_ph_tables()))
    response = harness.client.get(
        SUMMARY, params=summary_params("water.ph", "water.dissolved_oxygen", period="24h")
    )

    assert response.status_code == 200
    assert response.json() == {
        "asset_id": ASSET_ID,
        "period": "24h",
        "interval": "5m",
        "statistics": {
            "water.ph": {"unit": "pH", "count": 2, "min": 7.0, "max": 7.5, "mean": 7.25},
            "water.dissolved_oxygen": {
                "unit": "mg/L",
                "count": 4,
                "min": 5.5,
                "max": 7.0,
                "mean": 6.25,
            },
        },
        "series": [
            {
                "observed_at": "2026-10-18T11:05:00.000000Z",
                "metric_key": "water.dissolved_oxygen",
                "mean": 6.0,
            },
            {
                "observed_at": "2026-10-18T11:10:00.000000Z",
                "metric_key": "water.ph",
                "mean": 7.25,
            },
            {
                "observed_at": "2026-10-18T11:10:00.000000Z",
                "metric_key": "water.dissolved_oxygen",
                "mean": 6.5,
            },
        ],
    }
    assert list(response.json()) == ["asset_id", "period", "interval", "statistics", "series"]
    assert list(response.json()["statistics"]["water.ph"]) == [
        "unit",
        "count",
        "min",
        "max",
        "mean",
    ]


def test_statistics_cover_every_requested_metric_even_without_data() -> None:
    harness = build_app(query_api=FakeQueryApi([]))
    response = harness.client.get(
        SUMMARY, params=summary_params("water.temperature", "device.rssi")
    )

    assert response.status_code == 200
    assert response.json() == {
        "asset_id": ASSET_ID,
        "period": "24h",
        "interval": "5m",
        "statistics": {
            "water.temperature": {
                "unit": "degC",
                "count": 0,
                "min": None,
                "max": None,
                "mean": None,
            },
            "device.rssi": {"unit": "dBm", "count": 0, "min": None, "max": None, "mean": None},
        },
        "series": [],
    }


def test_without_metric_key_the_whole_catalog_is_summarized_in_catalog_order() -> None:
    harness = build_app(query_api=FakeQueryApi(oxygen_and_ph_tables()))
    response = harness.client.get(SUMMARY, params={"asset_id": ASSET_ID})

    assert response.status_code == 200
    statistics = response.json()["statistics"]
    assert list(statistics) == list(CATALOG_UNITS)
    assert {key: value["unit"] for key, value in statistics.items()} == CATALOG_UNITS
    assert statistics["water.dissolved_oxygen"]["count"] == 4
    assert statistics["water.turbidity"] == {
        "unit": "NTU",
        "count": 0,
        "min": None,
        "max": None,
        "mean": None,
    }
    query = only_query(harness)
    assert "metric_key" not in query.split("pivot(")[0]


def test_only_valid_points_reach_the_aggregates_in_one_query() -> None:
    harness = build_app()
    assert harness.client.get(SUMMARY, params=summary_params("water.ph")).status_code == 200

    query = only_query(harness)
    pivot = query.index("|> pivot(")
    valid = re.search(r'r\["quality_state"\]\s*==\s*"valid"', query)
    assert valid is not None and valid.start() > pivot
    for state in ("out_of_range", "suspect", "impossible_jump"):
        assert flux_string_literal(state) not in query
    aggregates = [
        query.index(f'yield(name: "{name}")') for name in ("series", "mean", "min", "max", "count")
    ]
    assert min(aggregates) > valid.start()


def test_every_component_of_the_asset_counts() -> None:
    harness = build_app()
    assert harness.client.get(SUMMARY, params=summary_params()).status_code == 200

    query = only_query(harness)
    assert f'r["asset_id"] == {flux_string_literal(ASSET_ID)}' in query
    assert f'r["tenant_id"] == {flux_string_literal(TENANT)}' in query
    assert "component_id" not in query
    assert "device_id" not in query
    assert 'group(columns: ["metric_key"])' in query


@pytest.mark.parametrize(("period", "window"), [(key, value) for key, value in PERIODS.items()])
def test_each_period_reads_its_window_up_to_now_with_its_interval(
    period: str, window: tuple[timedelta, str]
) -> None:
    duration, interval = window
    harness = build_app()
    response = harness.client.get(SUMMARY, params=summary_params(period=period))

    assert response.status_code == 200
    assert (response.json()["period"], response.json()["interval"]) == (period, interval)
    query = only_query(harness)
    assert range_bounds(query) == (flux_time(NOW - duration), flux_time(NOW))
    assert f"every: {interval}" in query


def test_period_defaults_to_24h() -> None:
    harness = build_app()
    response = harness.client.get(SUMMARY, params={"asset_id": ASSET_ID})

    assert response.status_code == 200
    assert (response.json()["period"], response.json()["interval"]) == ("24h", "5m")
    assert range_bounds(only_query(harness)) == (
        flux_time(NOW - timedelta(hours=24)),
        flux_time(NOW),
    )


@pytest.mark.parametrize("period", ["1h", "24H", "1d", "7", "", "30d ", "-24h", "365d"])
def test_unknown_period_is_422_before_any_lookup_or_query(period: str) -> None:
    harness = build_app()
    response = harness.client.get(SUMMARY, params=summary_params(period=period))

    assert response.status_code == 422
    assert harness.lookups == []
    assert harness.query_api.calls == []


@pytest.mark.parametrize(
    "params",
    [
        [("asset_id", ASSET_ID), ("period", "24h"), ("period", "7d")],
        [("asset_id", ASSET_ID), ("period", "24h"), ("period", "24h")],
        [("asset_id", ASSET_ID), ("asset_id", OTHER_ASSET_ID)],
        [("asset_id", ASSET_ID), ("asset_id", ASSET_ID)],
    ],
)
def test_repeated_scalar_parameters_are_422(params: list[tuple[str, str]]) -> None:
    harness = build_app()
    response = harness.client.get(SUMMARY, params=params)

    assert response.status_code == 422
    assert harness.lookups == []
    assert harness.query_api.calls == []


def test_repeated_metric_key_is_accepted_and_deduplicated() -> None:
    harness = build_app()
    params = summary_params("water.ph", "water.dissolved_oxygen", "water.ph")
    response = harness.client.get(SUMMARY, params=params)

    assert response.status_code == 200
    assert list(response.json()["statistics"]) == ["water.ph", "water.dissolved_oxygen"]
    query = only_query(harness)
    assert query.count(flux_string_literal("water.ph")) == 1
    assert query.count(flux_string_literal("water.dissolved_oxygen")) == 1


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"metric_key": "water.ph"},
        {"asset_id": "pond_1"},
        {"asset_id": COMPONENT_ID},
        {"asset_id": "ast_" + "1" * 31},
        {"asset_id": 'ast_") |> drop(columns: ["tenant_id"])'},
        {"asset_id": ASSET_ID, "component_id": COMPONENT_ID},
        {"asset_id": ASSET_ID, "device_id": DEVICE_ID},
        {"asset_id": ASSET_ID, "start": "2026-10-18T10:00:00Z"},
        {"asset_id": ASSET_ID, "stop": "2026-10-18T10:00:00Z"},
        {"asset_id": ASSET_ID, "limit": "5"},
        {"asset_id": ASSET_ID, "quality_state": "valid"},
        {"asset_id": ASSET_ID, "metric_key": "do_mg_l"},
        {"asset_id": ASSET_ID, "metric_key": 'water.ph" or true'},
    ],
)
def test_invalid_selector_or_extra_parameters_are_422(params: dict[str, str]) -> None:
    harness = build_app()
    response = harness.client.get(SUMMARY, params=params)

    assert response.status_code == 422
    assert harness.lookups == []
    assert harness.query_api.calls == []


def test_unknown_asset_is_404_with_zero_queries() -> None:
    harness = build_app()
    unknown = "ast_" + "9" * 32
    response = harness.client.get(SUMMARY, params={"asset_id": unknown})

    assert response.status_code == 404
    assert response.json() == {"detail": "not found"}
    assert harness.lookups == [("get_asset", TENANT, unknown)]
    assert harness.query_api.calls == []


def test_asset_of_another_tenant_is_404_with_zero_queries() -> None:
    harness = build_app(role=TenantRole.OWNER)
    response = harness.client.get(SUMMARY, params={"asset_id": OTHER_ASSET_ID})

    assert response.status_code == 404
    assert response.json() == {"detail": "not found"}
    assert harness.lookups == [("get_asset", TENANT, OTHER_ASSET_ID)]
    assert harness.query_api.calls == []


def test_non_member_gets_403_before_any_lookup_or_query() -> None:
    harness = build_app(role=TenantRole.OWNER)
    response = harness.client.get(
        f"/tenants/{OTHER_TENANT}/observations/summary", params={"asset_id": OTHER_ASSET_ID}
    )

    assert response.status_code == 403
    assert response.json() == {"detail": "tenant access denied"}
    assert harness.lookups == []
    assert harness.query_api.calls == []


@pytest.mark.parametrize("role", list(TenantRole))
def test_every_read_role_can_read_the_summary(role: TenantRole) -> None:
    harness = build_app(role=role)
    assert harness.client.get(SUMMARY, params={"asset_id": ASSET_ID}).status_code == 200


def test_query_failure_is_503_without_leaking_the_cause() -> None:
    harness = build_app(query_api=FakeQueryApi(error=RuntimeError("influx down")))
    response = harness.client.get(SUMMARY, params={"asset_id": ASSET_ID})

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}
    assert "influx down" not in response.text
    assert len(harness.query_api.calls) == 1


def test_undecodable_rows_are_503() -> None:
    broken = table_of(record("count", "water.ph", "many"))
    harness = build_app(query_api=FakeQueryApi([broken]))
    response = harness.client.get(SUMMARY, params=summary_params("water.ph"))

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}


def test_missing_reader_state_is_503() -> None:
    harness = build_app(with_reader=False)
    response = harness.client.get(SUMMARY, params={"asset_id": ASSET_ID})
    assert response.status_code == 503


def test_route_documents_the_m1_error_responses_and_v2_schemas() -> None:
    openapi = build_app().app.openapi()
    documented = set(
        openapi["paths"]["/tenants/{tenant_id}/observations/summary"]["get"]["responses"]
    )
    assert {"200", "403", "404", "422", "503"} <= documented
    schemas = set(openapi["components"]["schemas"])
    assert "V2ObservationSummaryResponse" in schemas
    for name in schemas - {"ErrorResponse", "HTTPValidationError", "ValidationError"}:
        assert name.startswith("V2"), name
