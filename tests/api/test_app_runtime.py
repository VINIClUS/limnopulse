import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import httpx
import jwt
import pytest
from botocore.exceptions import EndpointConnectionError
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import Request
from fastapi.testclient import TestClient
from influxdb_client.client.write_api import SYNCHRONOUS

from limnopulse_api.adapters.alert_rules import DynamoAlertRuleRepository
from limnopulse_api.adapters.dynamodb import DynamoDomainRepository
from limnopulse_api.adapters.dynamodb_sites_assets import DynamoSiteAssetRepository
from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_api.adapters.novu import (
    REQUEST_TIMEOUT_SECONDS,
    NovuSubscriberDirectory,
    novu_http_client,
)
from limnopulse_api.adapters.redis import RedisCacheRepository
from limnopulse_api.auth.cognito import CognitoJwtAuthProvider
from limnopulse_api.core.config import Settings
from limnopulse_api.main import _COGNITO_CONFIG, _DYNAMODB_CONFIG, create_app
from limnopulse_api.services.billing_events import EventIntakeResult
from limnopulse_api.services.cognito_identity import CognitoIdentityVerifier, DevIdentityVerifier
from limnopulse_api.services.memberships import MembershipService
from limnopulse_core.adapters.dynamodb_calibrations import DynamoCalibrationRepository
from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.auth.models import Principal
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService
from tests.support.stripe_world import INVOICE_EVENT, signed

TEST_ISSUER = "https://cognito-idp.us-east-1.amazonaws.com/pool_1"
M1_REPOSITORY_TYPES = {
    "site_asset_repository": DynamoSiteAssetRepository,
    "device_component_repository": DynamoDeviceComponentRepository,
    "calibration_repository": DynamoCalibrationRepository,
    "integration_repository": DynamoIntegrationRepository,
    "deployment_repository": DynamoDeploymentRepository,
}
P2_STATE_NAMES = ("observation_reader", "observation_writer", "observation_write_service")
CONTROL_PLANE_STATE_NAMES = (
    "integration_lifecycle_repository",
    "device_provisioning_repository",
    "provider_identity_naming",
    "provisioning_command_publisher",
)
BILLING_STATE_NAMES = ("billing_store", "billing_gateway", "billing_event_intake")
STRIPE = {
    "stripe_mode": "test",
    "stripe_secret_key": "sk_test_1",
    "stripe_webhook_secrets": "whsec_1",
    "stripe_portal_configuration_id": "bpc_1",
    "billing_web_base_url": "https://app.example",
    "billing_events_queue_url": "https://queue",
    "billing_price_catalog": (
        '[{"price_id":"price_1","plan_version_id":"farm@1","interval":"month","currency":"BRL"}]'
    ),
}


class FakeRedisClient:
    def __init__(self) -> None:
        self.closed = False

    async def aclose(self, close_connection_pool=None) -> None:
        del close_connection_pool
        self.closed = True


class FakeAuthProvider:
    def __init__(self) -> None:
        self.calls = 0

    async def authenticate(self, request: Request) -> Principal:
        self.calls += 1
        return Principal(cognito_sub="sub_1", email="u@example.test", groups=())


class FakeMembershipService:
    async def get_active_membership(self, cognito_sub: str, tenant_id: str):
        return None


class FailingMembershipService:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def get_active_membership(self, cognito_sub: str, tenant_id: str):
        raise self.error


class FakeDomainRepository:
    def __init__(self) -> None:
        self.get_tenant_calls = 0

    async def get_tenant(self, tenant_id: str):
        self.get_tenant_calls += 1
        raise AssertionError("tenant repository should not be reached without membership")


class FakeKeyStore:
    def __init__(self, public_key) -> None:
        self.public_key = public_key

    async def get_key(self, kid: str):
        assert kid == "kid-1"
        return self.public_key


def build_token(private_key) -> str:
    now = datetime.now(UTC)
    claims = {
        "iss": TEST_ISSUER,
        "sub": "sub_1",
        "client_id": "client_1",
        "token_use": "access",
        "email": "u@example.test",
        "iat": int(now.timestamp()),
        "nbf": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=5)).timestamp()),
    }
    return jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": "kid-1"})


def test_app_lifespan_wires_runtime_dependencies(monkeypatch) -> None:
    dynamo_calls: list[dict[str, str | None]] = []
    redis_calls: list[str] = []
    influx_calls: list[dict[str, str]] = []
    fake_dynamo = object()
    fake_cognito = object()
    fake_redis = FakeRedisClient()
    fake_query_api = object()
    fake_write_api = object()
    requested_write_options: list[object] = []

    class FakeInfluxClient:
        def __init__(self, **kwargs) -> None:
            influx_calls.append(kwargs)
            self.closed = False

        def query_api(self):
            return fake_query_api

        def write_api(self, *, write_options):
            requested_write_options.append(write_options)
            return fake_write_api

        def close(self) -> None:
            self.closed = True

    def fake_boto3_client(service_name: str, **kwargs):
        dynamo_calls.append({"service_name": service_name, **kwargs})
        if service_name == "dynamodb":
            return fake_dynamo
        assert service_name == "cognito-idp"
        return fake_cognito

    def fake_redis_from_url(url: str):
        redis_calls.append(url)
        return fake_redis

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fake_boto3_client)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", fake_redis_from_url)
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", FakeInfluxClient)
    settings = Settings(
        app_env="test",
        auth_mode="cognito",
        aws_region="us-east-1",
        cognito_user_pool_id="pool_1",
        cognito_client_id="client_1",
        dynamodb_endpoint_url="http://localhost:8000",
        redis_url="redis://localhost:6379/0",
        influxdb_url="http://localhost:8086",
        influxdb_token="local-token",
        influxdb_org="limnopulse",
        influxdb_bucket_raw="limnopulse_raw",
    )

    app = create_app(settings)

    assert dynamo_calls == []
    assert redis_calls == []
    assert influx_calls == []
    assert not hasattr(app.state, "domain_repository")
    assert not hasattr(app.state, "alert_rule_repository")
    assert not hasattr(app.state, "cognito_identity_verifier")
    assert not hasattr(app.state, "membership_service")
    assert not hasattr(app.state, "auth_provider")
    assert not hasattr(app.state, "telemetry_repository")
    for name in M1_REPOSITORY_TYPES:
        assert not hasattr(app.state, name)
    for name in P2_STATE_NAMES:
        assert not hasattr(app.state, name)

    with TestClient(app):
        assert dynamo_calls == [
            {
                "service_name": "dynamodb",
                "region_name": "us-east-1",
                "config": _DYNAMODB_CONFIG,
                "endpoint_url": "http://localhost:8000",
                "aws_access_key_id": "local",
                "aws_secret_access_key": "local",
            },
            {
                "service_name": "cognito-idp",
                "region_name": "us-east-1",
                "config": _COGNITO_CONFIG,
                "aws_access_key_id": "local",
                "aws_secret_access_key": "local",
            },
        ]
        assert redis_calls == ["redis://localhost:6379/0"]
        assert isinstance(app.state.domain_repository, DynamoDomainRepository)
        assert app.state.domain_repository.client is fake_dynamo
        assert isinstance(app.state.alert_rule_repository, DynamoAlertRuleRepository)
        assert app.state.alert_rule_repository.client is fake_dynamo
        assert isinstance(app.state.cognito_identity_verifier, CognitoIdentityVerifier)
        assert app.state.cognito_identity_verifier.client is fake_cognito
        assert isinstance(app.state.cache_repository, RedisCacheRepository)
        assert app.state.cache_repository.redis is fake_redis
        assert isinstance(app.state.membership_service, MembershipService)
        assert app.state.membership_service.domain_repository is app.state.domain_repository
        assert app.state.membership_service.cache is app.state.cache_repository
        for name, repository_type in M1_REPOSITORY_TYPES.items():
            repository = getattr(app.state, name)
            assert isinstance(repository, repository_type)
            assert repository.client is fake_dynamo
            assert repository.table_name == "LimnopulseDomain"
        assert influx_calls == [
            {
                "url": "http://localhost:8086",
                "token": "local-token",
                "org": "limnopulse",
            }
        ]
        assert app.state.influxdb_client.query_api() is fake_query_api
        assert not hasattr(app.state, "telemetry_repository")
        assert isinstance(app.state.observation_reader, InfluxObservationReader)
        assert app.state.observation_reader.query_api is fake_query_api
        assert app.state.observation_reader.org == "limnopulse"
        assert app.state.observation_reader.bucket == "limnopulse_raw"
        writer = app.state.observation_writer
        assert isinstance(writer, InfluxObservationWriter)
        assert writer.write_api is fake_write_api
        assert requested_write_options == [SYNCHRONOUS]
        assert (writer.bucket, writer.org) == ("limnopulse_raw", "limnopulse")
        assert isinstance(app.state.observation_write_service, ObservationWriteService)
        assert app.state.observation_write_service.writer is writer
        assert isinstance(app.state.auth_provider, CognitoJwtAuthProvider)
        assert app.state.auth_provider.key_store.cache is app.state.cache_repository

    assert fake_redis.closed is True
    assert app.state.influxdb_client.closed is True


def test_lifespan_wires_the_calibration_repository_to_the_configured_tables(monkeypatch) -> None:
    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *args, **kwargs: object())
    settings = Settings(
        _env_file=None,
        app_env="test",
        auth_mode="dev",
        dynamodb_domain_table="DomainUnderTest",
        dynamodb_audit_table="AuditUnderTest",
    )
    app = create_app(settings)

    with TestClient(app):
        repository = app.state.calibration_repository

    assert repository.table_name == "DomainUnderTest"
    assert repository.audit_table_name == "AuditUnderTest"


def test_prod_boots_with_cognito_identity_verification(monkeypatch) -> None:
    fake_redis = FakeRedisClient()

    class FakeInfluxClient:
        def __init__(self, **kwargs) -> None:
            pass

        def query_api(self):
            return object()

        def write_api(self, *, write_options):
            return object()

        def close(self) -> None:
            pass

    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda service_name, **kwargs: object())
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: fake_redis)
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", FakeInfluxClient)

    settings = Settings(
        app_env="prod",
        auth_mode="cognito",
        environment_name="cloud",
        provisioning_commands_queue_url="http://sqs.example/000000000000/provisioning",
        aws_region="us-east-1",
        cognito_user_pool_id="pool_1",
        cognito_client_id="client_1",
    )

    app = create_app(settings)

    with TestClient(app):
        assert isinstance(app.state.cognito_identity_verifier, CognitoIdentityVerifier)


def test_lifespan_uses_only_official_influx_client_and_closes_it(monkeypatch) -> None:
    created_clients = []
    fake_query_api = object()
    fake_redis = FakeRedisClient()

    class FakeInfluxClient:
        def __init__(self, **kwargs) -> None:
            self.init_kwargs = kwargs
            self.close_calls = 0
            created_clients.append(self)

        def query_api(self):
            return fake_query_api

        def write_api(self, *, write_options):
            return object()

        def close(self) -> None:
            self.close_calls += 1

    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *args, **kwargs: object())
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: fake_redis)
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", FakeInfluxClient)

    app = create_app(
        Settings(
            app_env="test",
            auth_mode="dev",
            influxdb_url="http://localhost:8086",
            influxdb_token="local-token",
            influxdb_org="limnopulse",
            influxdb_bucket_raw="limnopulse_raw",
        )
    )

    with TestClient(app):
        assert len(created_clients) == 1
        influxdb_client = created_clients[0]
        assert influxdb_client.init_kwargs == {
            "url": "http://localhost:8086",
            "token": "local-token",
            "org": "limnopulse",
        }
        assert app.state.observation_reader.query_api is fake_query_api
        assert not hasattr(app.state, "influx_http_client")

    assert influxdb_client.close_calls == 1


def test_app_lifespan_uses_dev_identity_verifier_without_cognito_client(monkeypatch) -> None:
    dynamo_calls: list[dict[str, str | None]] = []
    fake_dynamo = object()
    fake_redis = FakeRedisClient()

    def fake_boto3_client(service_name: str, **kwargs):
        dynamo_calls.append({"service_name": service_name, **kwargs})
        return fake_dynamo

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fake_boto3_client)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: fake_redis)

    app = create_app(
        Settings(
            app_env="test",
            auth_mode="dev",
            aws_region="us-east-1",
            dynamodb_endpoint_url="http://localhost:8000",
            redis_url="redis://localhost:6379/0",
        )
    )

    with TestClient(app):
        assert dynamo_calls == [
            {
                "service_name": "dynamodb",
                "region_name": "us-east-1",
                "config": _DYNAMODB_CONFIG,
                "endpoint_url": "http://localhost:8000",
                "aws_access_key_id": "local",
                "aws_secret_access_key": "local",
            }
        ]
        assert isinstance(app.state.cognito_identity_verifier, DevIdentityVerifier)


def test_lifespan_wires_m1_repositories_to_the_one_dynamo_client(monkeypatch) -> None:
    boto_calls: list[str] = []
    fake_dynamo = object()
    fake_redis = FakeRedisClient()

    def fake_boto3_client(service_name: str, **kwargs):
        boto_calls.append(service_name)
        return fake_dynamo

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fake_boto3_client)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: fake_redis)

    app = create_app(
        Settings(
            app_env="test",
            auth_mode="dev",
            dynamodb_domain_table="DomainUnderTest",
        )
    )

    with TestClient(app):
        assert boto_calls == ["dynamodb"]
        repositories = [getattr(app.state, name) for name in M1_REPOSITORY_TYPES]
        assert {id(repository.client) for repository in repositories} == {id(fake_dynamo)}
        assert {repository.table_name for repository in repositories} == {"DomainUnderTest"}


@pytest.mark.parametrize("missing", [None, *STRIPE])
def test_billing_is_wired_only_with_its_whole_configuration(
    monkeypatch, missing: str | None
) -> None:
    services: list[str] = []

    def client(service: str, **_: object) -> object:
        services.append(service)
        return object()

    monkeypatch.setattr("limnopulse_api.main.boto3.client", client)
    values = {**STRIPE, **({missing: ""} if missing else {})}
    app = create_app(Settings(_env_file=None, app_env="test", auth_mode="dev", **values))

    with TestClient(app) as http:
        assert hasattr(app.state, "billing_store")
        assert hasattr(app.state, "billing_gateway") is (missing is None)
        assert hasattr(app.state, "billing_event_intake") is (missing is None)
        assert http.get("/readyz").status_code == 200
    configured = services.count("sqs")

    services.clear()
    with TestClient(create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))):
        assert configured - services.count("sqs") == (1 if missing is None else 0)


def test_every_webhook_result_reaches_the_output_of_the_process_once() -> None:
    script = (
        "from limnopulse_api.core.config import Settings\n"
        "from limnopulse_api.main import create_app\n"
        "from limnopulse_api.services.billing_events import EventIntakeResult, count_event\n"
        "for _ in range(2):\n"
        "    create_app(Settings(_env_file=None, app_env='test', auth_mode='dev'))\n"
        "for result in EventIntakeResult:\n"
        "    count_event(result)\n"
    )
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-c", script], capture_output=True, text=True, check=True, timeout=60
    )
    lines = [line for line in done.stderr.splitlines() if line.startswith('{"metric"')]
    counted = [json.loads(line)["labels"]["result"] for line in lines]
    assert counted == [result.value for result in EventIntakeResult]


@pytest.mark.parametrize(
    "prewired_name",
    [
        *M1_REPOSITORY_TYPES,
        *P2_STATE_NAMES,
        *CONTROL_PLANE_STATE_NAMES,
        *BILLING_STATE_NAMES,
        "subscriber_directory",
    ],
)
def test_prewired_m1_repository_skips_runtime_wiring(monkeypatch, prewired_name: str) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("prewired test apps must not create runtime clients")

    monkeypatch.setattr("limnopulse_api.main.boto3.client", fail)
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", fail)
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", fail)
    app = create_app(Settings(app_env="test", auth_mode="dev"))
    prewired = object()
    setattr(app.state, prewired_name, prewired)

    with TestClient(app):
        assert getattr(app.state, prewired_name) is prewired
        assert not hasattr(app.state, "domain_repository")


def test_me_reuses_app_scoped_auth_provider(monkeypatch) -> None:
    app = create_app(Settings(app_env="test", auth_mode="dev"))
    provider = FakeAuthProvider()
    app.state.auth_provider = provider

    def fail_build_auth_provider(settings, cache=None):
        raise AssertionError("auth provider should be reused from app state")

    monkeypatch.setattr(
        "limnopulse_api.api.dependencies.build_auth_provider", fail_build_auth_provider
    )

    with TestClient(app) as client:
        first = client.get("/v1/me")
        second = client.get("/v1/me")

    assert first.status_code == 200
    assert second.status_code == 200
    assert provider.calls == 2


def test_cognito_identity_without_membership_gets_403() -> None:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    settings = Settings(
        app_env="test",
        auth_mode="cognito",
        cognito_user_pool_id="pool_1",
        cognito_client_id="client_1",
        cognito_issuer=TEST_ISSUER,
    )
    app = create_app(settings)
    app.state.domain_repository = FakeDomainRepository()
    app.state.membership_service = FakeMembershipService()
    app.state.auth_provider = CognitoJwtAuthProvider(
        settings=settings,
        key_store=FakeKeyStore(private_key.public_key()),
    )
    token = build_token(private_key)

    with TestClient(app) as client:
        response = client.get("/v1/tenants/tnt_1", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 403


def test_membership_infra_failure_returns_503_and_skips_tenant_read() -> None:
    app = create_app(Settings(app_env="test", auth_mode="dev"))
    domain_repository = FakeDomainRepository()
    app.state.domain_repository = domain_repository
    app.state.membership_service = FailingMembershipService(
        EndpointConnectionError(endpoint_url="http://localhost:8000")
    )

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/v1/tenants/tnt_1", headers={"X-Dev-User-Sub": "sub_1"})

    assert response.status_code == 503
    assert response.json() == {"detail": "service unavailable"}
    assert domain_repository.get_tenant_calls == 0


class ClosableInfluxClient:
    close_error: Exception | None = None

    def __init__(self, **kwargs) -> None:
        pass

    def query_api(self):
        return object()

    def write_api(self, *, write_options):
        return object()

    def close(self) -> None:
        if self.close_error is not None:
            raise self.close_error


def notification_runtime(monkeypatch) -> list[httpx.AsyncClient]:
    created: list[httpx.AsyncClient] = []

    def recording_client() -> httpx.AsyncClient:
        created.append(novu_http_client())
        return created[-1]

    monkeypatch.delenv("NOVU_SECRET_KEY", raising=False)
    monkeypatch.delenv("NOVU_APPLICATION_IDENTIFIER", raising=False)
    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *args, **kwargs: object())
    monkeypatch.setattr("limnopulse_api.main.redis.from_url", lambda url: FakeRedisClient())
    monkeypatch.setattr("limnopulse_api.main.InfluxDBClient", ClosableInfluxClient)
    monkeypatch.setattr("limnopulse_api.main.novu_http_client", recording_client)
    return created


def prod_settings(**overrides: str) -> Settings:
    return Settings(
        _env_file=None,
        app_env="prod",
        auth_mode="cognito",
        environment_name="cloud",
        provisioning_commands_queue_url="http://sqs.example/000000000000/provisioning",
        cognito_user_pool_id="pool_1",
        cognito_client_id="client_1",
        **overrides,
    )


CONFIGURED = {"novu_secret_key": "sk_test", "novu_application_identifier": "app_123"}


def test_lifespan_wires_the_subscriber_directory_and_closes_its_client(monkeypatch) -> None:
    created = notification_runtime(monkeypatch)
    app = create_app(prod_settings(**CONFIGURED))

    with TestClient(app):
        assert isinstance(app.state.subscriber_directory, NovuSubscriberDirectory)
        [client] = created
        assert client.is_closed is False

    assert client.is_closed is True


@pytest.mark.parametrize(
    "overrides",
    [
        {},
        {"novu_secret_key": " ", "novu_application_identifier": ""},
        {"novu_secret_key": "sk_test"},
        {"novu_application_identifier": "app_123"},
    ],
    ids=["unset", "blank", "key-only", "application-only"],
)
def test_prod_boots_without_a_complete_notification_configuration(
    monkeypatch, overrides: dict[str, str]
) -> None:
    created = notification_runtime(monkeypatch)
    app = create_app(prod_settings(**overrides))

    with TestClient(app):
        assert not hasattr(app.state, "subscriber_directory")

    assert created == []


def test_the_notification_client_closes_when_another_close_fails(monkeypatch) -> None:
    created = notification_runtime(monkeypatch)
    monkeypatch.setattr(ClosableInfluxClient, "close_error", RuntimeError("influx close"))
    app = create_app(prod_settings(**CONFIGURED))

    with pytest.raises(RuntimeError, match="influx close"), TestClient(app):
        pass

    [client] = created
    assert client.is_closed is True


def test_identity_and_token_calls_fit_in_the_sdk_deadline() -> None:
    retry = _COGNITO_CONFIG.retries
    attempts = retry["total_max_attempts"]
    longest_backoff = sum(2**retry_number for retry_number in range(attempts - 1))
    identity = (
        attempts * (_COGNITO_CONFIG.connect_timeout + _COGNITO_CONFIG.read_timeout)
        + longest_backoff
    )

    assert retry["mode"] == "standard"
    assert identity + REQUEST_TIMEOUT_SECONDS < 10


@pytest.mark.parametrize(
    "overrides",
    [
        {"novu_secret_key": "sk_very_secret"},
        {"novu_application_identifier": "app_very_public"},
        {"novu_secret_key": "sk_very_secret", "novu_application_identifier": " "},
        {"novu_secret_key": "sk_very_secret_é", "novu_application_identifier": "app_very_public"},
        {"novu_secret_key": "sk_very\nsecret", "novu_application_identifier": "app_very_public"},
        {"novu_secret_key": "sk_very_secret", "novu_application_identifier": "app_very_público"},
    ],
)
def test_an_unusable_notification_configuration_warns_once_without_values(
    monkeypatch, caplog, overrides: dict[str, str]
) -> None:
    created = notification_runtime(monkeypatch)
    app = create_app(prod_settings(**overrides))

    with TestClient(app):
        assert not hasattr(app.state, "subscriber_directory")

    assert created == []
    [record] = [entry for entry in caplog.records if entry.name == "limnopulse_api.main"]
    assert record.levelname == "WARNING"
    assert "NOVU_SECRET_KEY" in record.getMessage()
    for value in ("sk_very", "app_very"):
        assert value not in caplog.text


@pytest.mark.parametrize("overrides", [{}, {"novu_secret_key": " "}, CONFIGURED])
def test_an_absent_or_complete_notification_configuration_is_silent(
    monkeypatch, caplog, overrides: dict[str, str]
) -> None:
    notification_runtime(monkeypatch)

    with TestClient(create_app(prod_settings(**overrides))):
        pass

    assert [entry for entry in caplog.records if entry.name == "limnopulse_api.main"] == []


def test_the_dynamodb_client_gives_up_within_the_published_limits() -> None:
    assert (_DYNAMODB_CONFIG.connect_timeout, _DYNAMODB_CONFIG.read_timeout) == (1, 5)
    assert _DYNAMODB_CONFIG.retries == {"mode": "standard", "total_max_attempts": 4}


def test_a_webhook_event_goes_to_the_billing_queue(monkeypatch) -> None:
    sent: list[dict[str, object]] = []

    class Client:
        def send_message(self, **request: object) -> dict[str, str]:
            sent.append(request)
            return {"MessageId": "1"}

    monkeypatch.setattr("limnopulse_api.main.boto3.client", lambda *_, **__: Client())
    app = create_app(Settings(_env_file=None, app_env="test", auth_mode="dev", **STRIPE))
    payload, signature = signed(INVOICE_EVENT, "whsec_1")

    with TestClient(app) as http:
        response = http.post(
            "/webhooks/stripe", content=payload, headers={"Stripe-Signature": signature}
        )

    assert response.status_code == 200
    assert [request["QueueUrl"] for request in sent] == [STRIPE["billing_events_queue_url"]]
