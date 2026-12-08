import asyncio
import inspect
import json
import warnings
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from limnopulse_api.api.dependencies import require_tenant_access
from limnopulse_api.api.openapi_contract import iter_effective_api_routes
from limnopulse_api.api.router import build_api_router
from limnopulse_api.api.v2.router import build_v2_router
from limnopulse_api.api.v2.routers import ingest_credentials, integration_lifecycle
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app as create_api_app
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_ingest_credentials import DynamoIngestCredentialRepository
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.sqs_ingestion import SqsIngressQueue
from limnopulse_core.adapters.telemetry_metrics_log import StructuredLogTelemetryMetrics
from limnopulse_core.domain.entities import Membership
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.services.trusted_mapping import TrustedMappingService
from limnopulse_ingress.adapters.dynamodb_ingress_receipts import DynamoIngressReceiptRepository
from limnopulse_ingress.api.ingestion_dependencies import INGESTION_STATE_NAMES
from limnopulse_ingress.main import create_app
from limnopulse_ingress.services.connector_auth import IngestCredentialAuthenticator
from limnopulse_ingress.services.ingress_entitlements import AllowDirectIngressEntitlements
from limnopulse_ingress.services.ingress_rate_limit import TokenBucketRateLimiter
from limnopulse_ingress.settings import IngressSettings, sqs_client_kwargs

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = ROOT / "tests/contracts/openapi/v1.json"
TENANT = "tnt_a"
HEADERS = {"X-Dev-User-Sub": "sub_1"}
QUEUE_URL = "http://localhost:9324/000000000000/limnopulse-telemetry-ingress"
SQS_ENDPOINT = "http://localhost:9324"
DOMAIN_TABLE = "DomainUnderTest"
AUDIT_TABLE = "AuditUnderTest"
INGEST_PATH = "/ingest/v2/observations"
HEALTH_PATH = "/health"
INGRESS_ROUTES = {(INGEST_PATH, "POST"), (HEALTH_PATH, "GET")}
CREDENTIALS = (
    "/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/ingest-credentials"
)
CONTROL_PLANE_OPERATIONS = {
    (CREDENTIALS, "post"),
    (CREDENTIALS, "get"),
    (CREDENTIALS + "/{ingest_credential_id}/revoke", "post"),
    ("/v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/status", "post"),
    (
        "/v2/tenants/{tenant_id}/devices/{device_id}/integrations/{device_integration_id}/status",
        "post",
    ),
}
ALLOWED_SCHEMA_PREFIXES = ("Ingest", "Ingress", "Quarantine", "Connector", "V2")
INGRESS_ENVIRONMENT = (
    "APP_ENV",
    "AWS_REGION",
    "DYNAMODB_DOMAIN_TABLE",
    "DYNAMODB_AUDIT_TABLE",
    "DYNAMODB_ENDPOINT_URL",
    "SQS_ENDPOINT_URL",
    "SQS_TELEMETRY_INGRESS_QUEUE_URL",
    "INGEST_RATE_LIMIT_PER_MINUTE",
    "INGEST_RATE_LIMIT_BURST",
    "INGEST_RATE_LIMITER_MAX_KEYS",
    "INGEST_PREAUTH_RATE_LIMIT_PER_MINUTE",
    "INGEST_PREAUTH_GLOBAL_PER_MINUTE",
)
API_CONTROL_PLANE_STATE = ("ingest_credential_repository", "integration_lifecycle_repository")


@pytest.fixture(autouse=True)
def _isolate_ingress_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for name in INGRESS_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)


def _settings(**overrides: object) -> IngressSettings:
    values: dict[str, object] = {
        "app_env": "test",
        "dynamodb_domain_table": DOMAIN_TABLE,
        "dynamodb_audit_table": AUDIT_TABLE,
        "sqs_telemetry_ingress_queue_url": QUEUE_URL,
    }
    values.update(overrides)
    return IngressSettings(_env_file=None, **values)


def _api_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "app_env": "test",
        "auth_mode": "dev",
        "dynamodb_domain_table": DOMAIN_TABLE,
        "dynamodb_audit_table": AUDIT_TABLE,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def _routes(app: FastAPI) -> set[tuple[str, str]]:
    return {
        (route.path_format, method)
        for route in iter_effective_api_routes(app)
        for method in route.methods
    }


def _operations(app: FastAPI) -> set[tuple[str, str]]:
    return {
        (path, method) for path, methods in app.openapi()["paths"].items() for method in methods
    }


def _router_operations(router) -> set[tuple[str, str]]:
    app = FastAPI()
    app.include_router(router)
    return {
        (route.path_format, method.lower())
        for route in iter_effective_api_routes(app)
        for method in route.methods
    }


def _dependency_calls(dependant):
    yield dependant.call
    for dependency in dependant.dependencies:
        yield from _dependency_calls(dependency)


def _route(app: FastAPI, path: str, method: str) -> Any:
    matches = [
        route
        for route in iter_effective_api_routes(app)
        if route.path_format == path and method.upper() in route.methods
    ]
    assert len(matches) == 1, (path, method)
    return matches[0]


def _schemas(app: FastAPI) -> set[str]:
    return set(app.openapi().get("components", {}).get("schemas", {}))


# --- The ingress app: its route set ---------------------------------------------------------------


def test_ingress_app_serves_only_the_ingest_route_and_health() -> None:
    app = create_app(_settings())

    assert _routes(app) == INGRESS_ROUTES


def test_ingress_app_publishes_no_openapi_or_docs() -> None:
    app = create_app(_settings())

    assert (app.openapi_url, app.docs_url, app.redoc_url) == (None, None, None)


@pytest.mark.parametrize("path", ["/openapi.json", "/docs", "/redoc", "/healthz", "/v2/sites"])
def test_ingress_app_answers_404_off_its_two_routes(runtime: "Runtime", path: str) -> None:
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        assert http.get(path).status_code == 404


def test_ingress_health_is_ok_without_touching_a_store(runtime: "Runtime") -> None:
    app = create_app(_settings())

    with TestClient(app) as http:
        response = http.get(HEALTH_PATH)

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert runtime.dynamo.get_item_calls == []
    assert runtime.sqs.sent == []


def test_ingest_route_is_not_tenant_scoped_and_has_no_user_authentication() -> None:
    app = create_app(_settings())
    route = _route(app, INGEST_PATH, "post")

    assert "{tenant_id}" not in route.path_format
    for call in set(_dependency_calls(route.dependant)):
        module = getattr(call, "__module__", "") or ""
        assert module.startswith("limnopulse_ingress."), call


def test_ingress_component_names_never_collide_with_a_v1_component() -> None:
    v1_schemas = set(json.loads(GOLDEN.read_text(encoding="utf-8"))["components"]["schemas"])
    ingress = _schemas(create_app(_settings()))

    assert ingress.isdisjoint(v1_schemas)
    for name in ingress:
        assert name.startswith(ALLOWED_SCHEMA_PREFIXES), name


# --- The ingress settings ------------------------------------------------------------------------


def test_ingress_without_the_queue_url_refuses_to_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "test")

    with pytest.raises(ValidationError) as error:
        create_app()

    assert "sqs_telemetry_ingress_queue_url" in str(error.value)


def test_ingress_with_an_empty_queue_url_refuses_to_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", "")

    with pytest.raises(ValidationError) as error:
        create_app()

    assert "sqs_telemetry_ingress_queue_url" in str(error.value)


def test_ingress_reads_its_settings_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", QUEUE_URL)
    monkeypatch.setenv("INGEST_RATE_LIMIT_BURST", "7")

    app = create_app()

    assert app.state.settings.sqs_telemetry_ingress_queue_url == QUEUE_URL
    assert app.state.settings.ingest_rate_limit_burst == 7
    assert _routes(app) == INGRESS_ROUTES


def test_create_app_is_a_zero_argument_factory() -> None:
    parameters = inspect.signature(create_app).parameters.values()

    assert all(parameter.default is None for parameter in parameters)


def test_ingress_creates_no_client_before_its_lifespan(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("building the ingress app must not create runtime clients")

    monkeypatch.setattr("limnopulse_ingress.main.boto3.client", fail)

    app = create_app(_settings())

    assert _routes(app) == INGRESS_ROUTES
    for name in INGESTION_STATE_NAMES:
        assert not hasattr(app.state, name), name


# --- The ingress lifespan ------------------------------------------------------------------------


class FakeRedisClient:
    async def aclose(self, close_connection_pool=None) -> None:
        return None


class FakeInfluxClient:
    def __init__(self, **kwargs: object) -> None:
        self.closed = False

    def query_api(self, *args: object, **kwargs: object) -> object:
        return object()

    def write_api(self, *args: object, **kwargs: object) -> object:
        return object()

    def close(self) -> None:
        self.closed = True


class FakeDynamoClient:
    def __init__(self) -> None:
        self.get_item_calls: list[dict[str, Any]] = []

    def get_item(self, **kwargs: Any) -> dict[str, Any]:
        self.get_item_calls.append(kwargs)
        return {}

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"unexpected DynamoDB call: {name}")


class FakeSqsClient:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send_message(self, **kwargs: Any) -> dict[str, str]:
        self.sent.append(kwargs)
        return {"MessageId": "msg-1"}

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"the ingress never calls SQS {name}")


class Runtime:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.dynamo = FakeDynamoClient()
        self.sqs = FakeSqsClient()

    def client(self, service_name: str, **kwargs: Any) -> object:
        self.calls.append((service_name, kwargs))
        if service_name == "dynamodb":
            return self.dynamo
        if service_name == "sqs":
            return self.sqs
        raise AssertionError(f"unexpected boto3 client: {service_name}")

    def services(self) -> list[str]:
        return [name for name, _ in self.calls]


@pytest.fixture
def runtime(monkeypatch: pytest.MonkeyPatch) -> Runtime:
    fake = Runtime()
    monkeypatch.setattr("limnopulse_ingress.main.boto3.client", fake.client)
    monkeypatch.setattr("limnopulse_api.main.boto3.client", fake.client)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: FakeRedisClient())
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", FakeInfluxClient)
    return fake


def test_lifespan_builds_every_frozen_port(runtime: Runtime) -> None:
    app = create_app(_settings(sqs_endpoint_url=SQS_ENDPOINT))

    with TestClient(app):
        assert sorted(runtime.services()) == ["dynamodb", "sqs"]
        state = app.state
        for name in INGESTION_STATE_NAMES:
            assert hasattr(state, name), name
        for name in API_CONTROL_PLANE_STATE:
            assert not hasattr(state, name), name

        authenticator = state.connector_authenticator
        assert isinstance(authenticator, IngestCredentialAuthenticator)
        credentials = authenticator.credentials
        assert isinstance(credentials, DynamoIngestCredentialRepository)
        assert credentials.client is runtime.dynamo
        assert credentials.table_name == DOMAIN_TABLE
        assert credentials.audit_table_name == AUDIT_TABLE
        assert isinstance(authenticator.integrations, DynamoIntegrationRepository)
        assert authenticator.integrations.client is runtime.dynamo

        mapping = state.trusted_mapping
        assert isinstance(mapping, TrustedMappingService)
        assert isinstance(mapping.resolver, DynamoIntegrationRepository)
        assert isinstance(mapping.integrations, DynamoIntegrationRepository)
        assert isinstance(mapping.devices, DynamoDeviceComponentRepository)
        assert isinstance(mapping.components, DynamoDeviceComponentRepository)
        for port in (mapping.resolver, mapping.integrations, mapping.devices, mapping.components):
            assert port.client is runtime.dynamo
            assert port.table_name == DOMAIN_TABLE

        receipts = state.ingress_receipt_repository
        assert isinstance(receipts, DynamoIngressReceiptRepository)
        assert receipts.client is runtime.dynamo
        assert receipts.table_name == DOMAIN_TABLE

        assert isinstance(state.ingress_queue_producer, SqsIngressQueue)
        assert isinstance(state.ingress_entitlement_check, AllowDirectIngressEntitlements)
        assert isinstance(state.telemetry_metrics, StructuredLogTelemetryMetrics)


def test_lifespan_producer_sends_to_the_configured_queue_through_the_sqs_client(
    runtime: Runtime,
) -> None:
    app = create_app(_settings(sqs_endpoint_url=SQS_ENDPOINT))

    with TestClient(app):
        message_id = asyncio.run(app.state.ingress_queue_producer.send_raw("{}"))

    assert message_id == "msg-1"
    assert [call["QueueUrl"] for call in runtime.sqs.sent] == [QUEUE_URL]


def test_lifespan_sqs_client_uses_the_sqs_client_kwargs(runtime: Runtime) -> None:
    settings = _settings(sqs_endpoint_url=SQS_ENDPOINT)
    app = create_app(settings)

    with TestClient(app):
        (sqs_kwargs,) = [kwargs for name, kwargs in runtime.calls if name == "sqs"]

    expected = sqs_client_kwargs(settings)
    assert {key: sqs_kwargs.get(key) for key in expected} == expected


def test_lifespan_builds_three_distinct_limiters_from_the_settings(runtime: Runtime) -> None:
    app = create_app(
        _settings(
            ingest_rate_limit_per_minute=240,
            ingest_rate_limit_burst=7,
            ingest_rate_limiter_max_keys=500,
            ingest_preauth_rate_limit_per_minute=90,
            ingest_preauth_global_per_minute=1200,
        )
    )

    with TestClient(app):
        global_limiter = app.state.ingress_preauth_global_rate_limiter
        preauth = app.state.ingress_preauth_rate_limiter
        account = app.state.ingress_rate_limiter

    limiters = (global_limiter, preauth, account)
    assert all(isinstance(limiter, TokenBucketRateLimiter) for limiter in limiters)
    assert len({id(limiter) for limiter in limiters}) == 3
    assert (global_limiter.capacity, global_limiter.refill_per_second) == (120, 20.0)
    assert global_limiter.max_keys == 1
    assert (preauth.capacity, preauth.refill_per_second, preauth.max_keys) == (9, 1.5, 500)
    assert (account.capacity, account.refill_per_second, account.max_keys) == (7, 4.0, 500)


@pytest.mark.parametrize("prewired_name", INGESTION_STATE_NAMES)
def test_prewired_ingestion_state_skips_runtime_wiring(
    monkeypatch: pytest.MonkeyPatch, prewired_name: str
) -> None:
    def fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("prewired test apps must not create runtime clients")

    monkeypatch.setattr("limnopulse_ingress.main.boto3.client", fail)
    app = create_app(_settings())
    prewired = object()
    setattr(app.state, prewired_name, prewired)

    with TestClient(app):
        assert getattr(app.state, prewired_name) is prewired
        for name in INGESTION_STATE_NAMES:
            if name != prewired_name:
                assert not hasattr(app.state, name), name


def test_composed_ingest_route_rejects_a_missing_bearer_before_any_store_read(
    runtime: Runtime,
) -> None:
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        response = http.post(
            INGEST_PATH, content=b"{}", headers={"content-type": "application/json"}
        )

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
    assert response.headers["www-authenticate"] == "Bearer"
    assert runtime.dynamo.get_item_calls == []
    assert runtime.sqs.sent == []


def test_composed_ingest_route_authenticates_through_the_credential_store(
    runtime: Runtime,
) -> None:
    ingest_credential_id = "ic_" + "a" * 32
    token = f"lpi_{ingest_credential_id}_" + "B" * 43
    app = create_app(_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        response = http.post(
            INGEST_PATH,
            content=b"{}",
            headers={"content-type": "application/json", "authorization": f"Bearer {token}"},
        )

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
    (call,) = runtime.dynamo.get_item_calls
    assert call["TableName"] == DOMAIN_TABLE
    assert call["ConsistentRead"] is True
    assert ingest_credential_id in json.dumps(call["Key"])
    assert token not in json.dumps(call)
    assert runtime.sqs.sent == []


# --- sqs_client_kwargs ---------------------------------------------------------------------------


def test_ingress_and_worker_sqs_client_kwargs_agree_for_the_same_values() -> None:
    from limnopulse_workers.settings import WorkerSettings
    from limnopulse_workers.settings import sqs_client_kwargs as worker_sqs_client_kwargs

    for app_env in ("test", "prod"):
        values = {"app_env": app_env, "aws_region": "us-east-2", "sqs_endpoint_url": SQS_ENDPOINT}
        ingress = _settings(**values)
        worker = WorkerSettings(_env_file=None, **values)

        assert sqs_client_kwargs(ingress) == worker_sqs_client_kwargs(worker)


def test_sqs_client_kwargs_use_local_credentials_only_for_a_local_endpoint() -> None:
    local = _settings(aws_region="us-east-2", sqs_endpoint_url=SQS_ENDPOINT)
    no_endpoint = _settings(aws_region="us-east-2")

    assert sqs_client_kwargs(local) == {
        "region_name": "us-east-2",
        "endpoint_url": SQS_ENDPOINT,
        "aws_access_key_id": "local",
        "aws_secret_access_key": "local",
    }
    assert sqs_client_kwargs(no_endpoint) == {"region_name": "us-east-2"}


def test_sqs_client_kwargs_never_inject_dummy_credentials_outside_local_and_test() -> None:
    settings = _settings(app_env="prod", aws_region="us-east-2", sqs_endpoint_url=SQS_ENDPOINT)

    assert sqs_client_kwargs(settings) == {"region_name": "us-east-2", "endpoint_url": SQS_ENDPOINT}


# --- The control API: no ingest route, the control-plane routes always mounted -------------------


def test_api_app_has_no_ingest_route() -> None:
    app = create_api_app(_api_settings())

    assert not any(path.startswith("/ingest") for path, _ in _routes(app))
    assert not any(path.startswith("/ingest") for path in app.openapi()["paths"])


def test_api_settings_have_no_ingest_switch_or_ingress_setting() -> None:
    fields = set(Settings.model_fields)

    assert "ingest_v2_enabled" not in fields
    assert not any(field.startswith(("ingest_", "sqs_")) for field in fields)


def test_api_always_mounts_the_control_plane_credential_and_lifecycle_routes() -> None:
    assert CONTROL_PLANE_OPERATIONS <= _operations(create_api_app(_api_settings()))


def test_router_builders_take_no_ingest_switch() -> None:
    assert set(inspect.signature(build_api_router).parameters) == {"telegram_webhook_enabled"}
    assert set(inspect.signature(build_v2_router).parameters) == set()


@pytest.mark.parametrize("telegram_webhook_enabled", [True, False])
def test_api_router_mounts_the_control_plane_and_never_the_ingest_route(
    telegram_webhook_enabled: bool,
) -> None:
    operations = _router_operations(
        build_api_router(telegram_webhook_enabled=telegram_webhook_enabled)
    )

    assert CONTROL_PLANE_OPERATIONS <= operations
    assert (INGEST_PATH, "post") not in operations


def test_every_control_plane_route_requires_tenant_membership() -> None:
    app = create_api_app(_api_settings())

    for path, method in CONTROL_PLANE_OPERATIONS:
        route = _route(app, path, method)
        assert require_tenant_access in set(_dependency_calls(route.dependant)), (path, method)


def test_control_plane_component_names_never_collide_with_a_v1_component() -> None:
    v1_schemas = set(json.loads(GOLDEN.read_text(encoding="utf-8"))["components"]["schemas"])
    control_plane_modules = {ingest_credentials.__name__, integration_lifecycle.__name__}
    full = create_api_app(_api_settings())
    without = FastAPI()
    without.router.routes.extend(
        route.original_route
        for route in iter_effective_api_routes(full)
        if route.original_route.endpoint.__module__ not in control_plane_modules
    )
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Duplicate Operation ID", category=UserWarning)
        new = _schemas(full) - _schemas(without)

    assert new, "the control-plane routes must add their own component schemas"
    assert new.isdisjoint(v1_schemas)
    for name in new:
        assert name.startswith(ALLOWED_SCHEMA_PREFIXES), name


def test_api_lifespan_wires_the_control_plane_repositories_and_no_sqs_client(
    runtime: Runtime,
) -> None:
    app = create_api_app(_api_settings())

    with TestClient(app):
        assert "sqs" not in runtime.services()
        credentials = app.state.ingest_credential_repository
        assert isinstance(credentials, DynamoIngestCredentialRepository)
        assert credentials.client is runtime.dynamo
        assert credentials.table_name == DOMAIN_TABLE
        assert credentials.audit_table_name == AUDIT_TABLE
        lifecycle = app.state.integration_lifecycle_repository
        assert isinstance(lifecycle, DynamoIntegrationRepository)
        assert lifecycle.client is runtime.dynamo
        assert lifecycle.table_name == DOMAIN_TABLE
        assert lifecycle.audit_table_name == AUDIT_TABLE
        for name in INGESTION_STATE_NAMES:
            assert not hasattr(app.state, name), name


class _Membership:
    def __init__(self, role: TenantRole | None) -> None:
        self.role = role
        self.calls = 0

    async def get_active_membership(self, cognito_sub: str, tenant_id: str) -> Membership | None:
        from datetime import UTC, datetime

        self.calls += 1
        if self.role is None or cognito_sub != "sub_1" or tenant_id != TENANT:
            return None
        now = datetime(2026, 10, 31, 12, 0, tzinfo=UTC)
        return Membership(
            tenant_id=tenant_id,
            cognito_sub=cognito_sub,
            role=self.role,
            created_at=now,
            updated_at=now,
            version=1,
        )


class _Unreachable:
    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"must not be reached: {name}")


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("get", f"/v2/tenants/{TENANT}/integration-accounts/ia_{'1' * 32}/ingest-credentials"),
        ("post", f"/v2/tenants/{TENANT}/integration-accounts/ia_{'1' * 32}/status"),
    ],
)
def test_composed_control_plane_routes_deny_a_viewer_before_any_store_read(
    runtime: Runtime, method: str, path: str
) -> None:
    app = create_api_app(_api_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        membership = _Membership(TenantRole.VIEWER)
        app.state.membership_service = membership
        app.state.integration_repository = _Unreachable()
        app.state.ingest_credential_repository = _Unreachable()
        app.state.integration_lifecycle_repository = _Unreachable()
        response = http.request(
            method, path, headers=HEADERS, json={"status": "active", "expected_version": 1}
        )

    assert response.status_code == 403
    assert response.json() == {"detail": "tenant access denied"}
    assert membership.calls == 1


def test_api_answers_404_on_the_ingest_path(runtime: Runtime) -> None:
    app = create_api_app(_api_settings())

    with TestClient(app, raise_server_exceptions=False) as http:
        response = http.post(
            INGEST_PATH, content=b"{}", headers={"content-type": "application/json"}
        )

    assert response.status_code == 404
