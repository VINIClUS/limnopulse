import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from influxdb_client.client.write_api import SYNCHRONOUS, WriteOptions, WriteType

from limnopulse_api.adapters.dynamodb import DynamoDomainRepository
from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_api.api.dependencies import require_tenant_access
from limnopulse_api.api.openapi_contract import build_v1_openapi_contract, iter_effective_api_routes
from limnopulse_api.api.router import build_api_router
from limnopulse_api.api.v2.router import build_v2_router
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.adapters.dynamodb_health_evidence import DynamoHealthEvidenceReader
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.domain.telemetry_v2 import METRIC_CATALOG_VERSION
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = ROOT / "tests/contracts/openapi/v1.json"
TENANT = "tnt_a"
ASSET_ID = "ast_" + "1" * 32
DEVICE_ID = "dev_" + "3" * 32
HEADERS = {"X-Dev-User-Sub": "sub_1"}
INFLUX_ORG = "org_under_test"
INFLUX_BUCKET = "raw_under_test"

M1_V2_PATHS = {
    "/v2/tenants/{tenant_id}/sites",
    "/v2/tenants/{tenant_id}/sites/{site_id}",
    "/v2/tenants/{tenant_id}/assets",
    "/v2/tenants/{tenant_id}/assets/{asset_id}",
    "/v2/tenants/{tenant_id}/devices",
    "/v2/tenants/{tenant_id}/devices/{device_id}",
    "/v2/tenants/{tenant_id}/devices/{device_id}/components",
    "/v2/tenants/{tenant_id}/devices/{device_id}/integrations",
    "/v2/tenants/{tenant_id}/components/{component_id}",
    "/v2/tenants/{tenant_id}/components/{component_id}/capabilities",
    "/v2/tenants/{tenant_id}/integration-accounts",
    "/v2/tenants/{tenant_id}/deployments",
    "/v2/tenants/{tenant_id}/deployments/{deployment_id}/end",
}
TELEMETRY_OPERATIONS = {
    ("/v2/tenants/{tenant_id}/metric-definitions", "get"),
    ("/v2/tenants/{tenant_id}/observations", "get"),
    ("/v2/tenants/{tenant_id}/observations/latest", "get"),
    ("/v2/tenants/{tenant_id}/observations/summary", "get"),
}
TELEMETRY_SCHEMAS = {
    "V2MetricDefinitionResponse",
    "V2MetricDefinitionListResponse",
    "V2ObservationResponse",
    "V2ObservationListResponse",
    "V2ObservationQualityResponse",
    "V2ObservationSummaryResponse",
    "V2MetricSummaryResponse",
    "V2ObservationSummaryPointResponse",
}
CONTROL_PLANE_V2_PATHS = {
    "/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/status",
    "/v2/tenants/{tenant_id}/devices/{device_id}/integrations/{device_integration_id}/status",
    "/v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials",
    "/v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials"
    "/{credential_id}/rotations",
    "/v2/tenants/{tenant_id}/device-integrations/{device_integration_id}"
    "/provisioning-commands/{command_id}",
    "/v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/audit-events",
}
NOTIFICATION_SESSION_PATHS = {"/v2/tenants/{tenant_id}/me/notification-session"}
CALIBRATION_PATHS = {"/v2/tenants/{tenant_id}/components/{component_id}/calibrations"}
HEALTH_PATHS = {
    "/v2/tenants/{tenant_id}/components/{component_id}/health",
    "/v2/tenants/{tenant_id}/devices/{device_id}/health",
    "/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/health",
}
TENANT_ROUTE_COUNT = 61
INGRESS_ENVIRONMENT = {
    "SQS_TELEMETRY_INGRESS_QUEUE_URL": "http://localhost:9324/000000000000/limnopulse-telemetry-ingress",
    "SQS_ENDPOINT_URL": "http://localhost:9324",
    "INGEST_RATE_LIMIT_PER_MINUTE": "240",
}


@pytest.fixture(autouse=True)
def _isolate_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in INGRESS_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)


def _settings(**overrides: object) -> Settings:
    return Settings(
        _env_file=None,
        app_env="test",
        auth_mode="dev",
        influxdb_org=INFLUX_ORG,
        influxdb_bucket_raw=INFLUX_BUCKET,
        **overrides,
    )


def _operations(paths: dict[str, dict[str, object]]) -> set[tuple[str, str]]:
    return {(path, method) for path, methods in paths.items() for method in methods}


def _v2_operations(app: FastAPI) -> set[tuple[str, str]]:
    paths = app.openapi()["paths"]
    return _operations({p: m for p, m in paths.items() if p == "/v2" or p.startswith("/v2/")})


def _dependency_calls(dependant):
    yield dependant.call
    for dependency in dependant.dependencies:
        yield from _dependency_calls(dependency)


def _tenant_routes(app: FastAPI) -> list[Any]:
    return [r for r in iter_effective_api_routes(app) if "{tenant_id}" in r.path_format]


def _router_operations(router) -> set[tuple[str, str]]:
    app = FastAPI()
    app.include_router(router)
    return {
        (route.path_format, method.lower())
        for route in iter_effective_api_routes(app)
        for method in route.methods
    }


def test_the_default_app_mounts_the_m1_paths_and_the_telemetry_operations() -> None:
    app = create_app(_settings())
    operations = _v2_operations(app)

    assert TELEMETRY_OPERATIONS <= operations
    assert {
        path for path, _ in operations - TELEMETRY_OPERATIONS
    } == (
        M1_V2_PATHS
        | CONTROL_PLANE_V2_PATHS
        | NOTIFICATION_SESSION_PATHS
        | CALIBRATION_PATHS
        | HEALTH_PATHS
    )
    assert TELEMETRY_SCHEMAS <= set(app.openapi()["components"]["schemas"])


def test_every_tenant_route_requires_membership() -> None:
    routes = _tenant_routes(create_app(_settings()))

    assert len(routes) == TENANT_ROUTE_COUNT
    for route in routes:
        assert require_tenant_access in set(_dependency_calls(route.dependant)), route.path
    telemetry = {
        (route.path_format, method.lower())
        for route in routes
        for method in route.methods
        if (route.path_format, method.lower()) in TELEMETRY_OPERATIONS
    }
    assert telemetry == TELEMETRY_OPERATIONS


def test_v1_golden_is_identical() -> None:
    app = create_app(_settings())

    assert build_v1_openapi_contract(app) == json.loads(GOLDEN.read_text(encoding="utf-8"))


def test_the_ingress_environment_never_changes_the_api_openapi_document(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    baseline = create_app(_settings()).openapi()
    for name, value in INGRESS_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    configured = create_app(_settings()).openapi()

    assert configured == baseline
    assert not any(path.startswith("/ingest") for path in configured["paths"])


def test_the_v2_router_builder_always_includes_the_telemetry_routes() -> None:
    telemetry = {(path.removeprefix("/v2"), method) for path, method in TELEMETRY_OPERATIONS}
    operations = _router_operations(build_v2_router())

    assert telemetry <= operations
    assert {
        f"/v2{path}" for path, _ in operations - telemetry
    } == (
        M1_V2_PATHS
        | CONTROL_PLANE_V2_PATHS
        | NOTIFICATION_SESSION_PATHS
        | CALIBRATION_PATHS
        | HEALTH_PATHS
    )


def test_the_api_router_builder_always_mounts_v2_with_telemetry() -> None:
    operations = _router_operations(build_api_router())
    v2 = {operation for operation in operations if operation[0].startswith("/v2/")}

    assert TELEMETRY_OPERATIONS <= v2
    assert {
        path for path, _ in v2 - TELEMETRY_OPERATIONS
    } == (
        M1_V2_PATHS
        | CONTROL_PLANE_V2_PATHS
        | NOTIFICATION_SESSION_PATHS
        | CALIBRATION_PATHS
        | HEALTH_PATHS
    )


def test_openapi_generation_does_not_enter_lifespan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("OpenAPI generation must not create runtime clients")

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fail)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", fail)
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", fail)
    app = create_app(_settings())

    assert app.openapi()["paths"]
    for name in ("observation_reader", "observation_writer", "observation_write_service"):
        assert not hasattr(app.state, name)


class FakeRedisClient:
    async def aclose(self, close_connection_pool=None) -> None:
        del close_connection_pool
        return None


class FakeQueryApi:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def query(self, query: str, org: str | None = None) -> list[Any]:
        self.calls.append((query, org))
        return []


class FakeWriteApi:
    def __init__(self, write_options: WriteOptions) -> None:
        self._write_options = write_options

    def write(self, *args: object, **kwargs: object) -> None:
        raise AssertionError("composition tests never write")


class FakeInfluxClient:
    instances: ClassVar[list["FakeInfluxClient"]] = []

    def __init__(self, **kwargs: object) -> None:
        self.init_kwargs = kwargs
        self.query_api_instance = FakeQueryApi()
        self.write_api_calls: list[WriteOptions] = []
        self.write_api_instances: list[FakeWriteApi] = []
        self.close_calls = 0
        FakeInfluxClient.instances.append(self)

    def query_api(self, *args: object, **kwargs: object) -> FakeQueryApi:
        return self.query_api_instance

    def write_api(self, *args: object, **kwargs: object) -> FakeWriteApi:
        options = kwargs.get("write_options", args[0] if args else None)
        # Mirrors the real client: no write_options means the batching default.
        options = options if options is not None else WriteOptions()
        self.write_api_calls.append(options)
        write_api = FakeWriteApi(options)
        self.write_api_instances.append(write_api)
        return write_api

    def close(self) -> None:
        self.close_calls += 1


@pytest.fixture
def runtime(monkeypatch: pytest.MonkeyPatch):
    FakeInfluxClient.instances = []
    fake_dynamo = object()
    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *args, **kwargs: fake_dynamo)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: FakeRedisClient())
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", FakeInfluxClient)
    return SimpleNamespace(dynamo=fake_dynamo, influx=FakeInfluxClient.instances)


def _single_client(runtime) -> FakeInfluxClient:
    assert len(runtime.influx) == 1
    return runtime.influx[0]


def test_lifespan_creates_the_observation_reader_from_the_shared_client(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app):
        client = _single_client(runtime)
        reader = app.state.observation_reader
        assert isinstance(reader, InfluxObservationReader)
        assert reader.query_api is client.query_api_instance
        assert reader.org == INFLUX_ORG
        assert reader.bucket == INFLUX_BUCKET
        assert app.state.influxdb_client is client

    assert client.close_calls == 1


def test_lifespan_creates_the_health_evidence_reader(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app):
        reader = app.state.health_evidence_reader
        assert isinstance(reader, DynamoHealthEvidenceReader)
        assert reader.client is runtime.dynamo
        assert reader.table_name == app.state.settings.dynamodb_domain_table


def test_lifespan_creates_one_synchronous_writer_behind_the_write_service(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app):
        client = _single_client(runtime)
        assert len(client.write_api_calls) == 1
        options = client.write_api_calls[0]
        assert options is SYNCHRONOUS or options.write_type is WriteType.synchronous
        writer = app.state.observation_writer
        assert isinstance(writer, InfluxObservationWriter)
        assert writer.write_api is client.write_api_instances[0]
        assert writer.bucket == INFLUX_BUCKET
        assert writer.org == INFLUX_ORG
        service = app.state.observation_write_service
        assert isinstance(service, ObservationWriteService)
        assert service.writer is writer

    assert client.close_calls == 1


def test_no_v1_telemetry_repository_or_route_is_wired(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app):
        _single_client(runtime)
        assert not hasattr(app.state, "telemetry_repository")
        assert isinstance(app.state.domain_repository, DynamoDomainRepository)

    v1_telemetry = [
        path
        for path in app.openapi()["paths"]
        if path.startswith("/v1/") and ("/metrics/" in path or path.endswith("/readings"))
    ]
    assert v1_telemetry == []


# --- Mounted routes over the composed app -----------------------------------------------------


class _Membership:
    def __init__(self, role: TenantRole | None) -> None:
        self.role = role
        self.calls = 0

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        self.calls += 1
        if self.role is None or cognito_sub != "sub_1" or tenant_id != TENANT:
            return None
        now = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
        return Membership(
            tenant_id=tenant_id,
            cognito_sub=cognito_sub,
            role=self.role,
            created_at=now,
            updated_at=now,
            version=1,
        )


class _Assets:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def get_asset(self, tenant_id: str, asset_id: str) -> object | None:
        self.calls.append((tenant_id, asset_id))
        return SimpleNamespace(tenant_id=tenant_id, asset_id=asset_id)

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"unexpected site/asset call: {name}")


class _Unreachable:
    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"must not be reached: {name}")


def test_composed_observation_route_reads_through_the_lifespan_reader(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        client = _single_client(runtime)
        app.state.membership_service = _Membership(TenantRole.VIEWER)
        assets = _Assets()
        app.state.site_asset_repository = assets
        app.state.device_component_repository = _Unreachable()
        response = http.get(
            f"/v2/tenants/{TENANT}/observations/latest",
            params={"asset_id": ASSET_ID},
            headers=HEADERS,
        )

    assert response.status_code == 200, response.text
    assert response.json() == {"items": []}
    assert assets.calls == [(TENANT, ASSET_ID)]
    queries = client.query_api_instance.calls
    assert len(queries) == 1
    query, org = queries[0]
    assert org == INFLUX_ORG
    assert json.dumps(INFLUX_BUCKET) in query
    assert "observation_numeric" in query


def test_composed_metric_definitions_route_returns_the_catalog(runtime) -> None:
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        app.state.membership_service = _Membership(TenantRole.VIEWER)
        response = http.get(f"/v2/tenants/{TENANT}/metric-definitions", headers=HEADERS)

    assert response.status_code == 200, response.text
    items = response.json()["items"]
    assert [item["metric_key"] for item in items] == [
        definition.metric_key for definition in metric_catalog(METRIC_CATALOG_VERSION)
    ]


@pytest.mark.parametrize(
    "path",
    [
        f"/v2/tenants/{TENANT}/metric-definitions",
        f"/v2/tenants/{TENANT}/observations?device_id={DEVICE_ID}",
        f"/v2/tenants/{TENANT}/observations/latest?device_id={DEVICE_ID}",
    ],
)
def test_composed_telemetry_routes_deny_non_members_before_any_lookup(runtime, path: str) -> None:
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        client = _single_client(runtime)
        membership = _Membership(None)
        app.state.membership_service = membership
        app.state.site_asset_repository = _Unreachable()
        app.state.device_component_repository = _Unreachable()
        response = http.get(path, headers=HEADERS)

    assert response.status_code == 403
    assert response.json() == {"detail": "tenant access denied"}
    assert membership.calls == 1
    assert client.query_api_instance.calls == []
