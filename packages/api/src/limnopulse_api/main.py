import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, closing
from typing import Any

import boto3
import redis.asyncio as redis
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.requests import Request
from fastapi.responses import JSONResponse
from influxdb_client.client.influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS

from limnopulse_api.adapters.alert_events import DynamoAlertEventRepository
from limnopulse_api.adapters.alert_rules import DynamoAlertRuleRepository
from limnopulse_api.adapters.dynamodb import DynamoDomainRepository
from limnopulse_api.adapters.dynamodb_sites_assets import DynamoSiteAssetRepository
from limnopulse_api.adapters.entitlement_history import EntitlementHistoryGate
from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_api.adapters.leads import DynamoLeadRepository
from limnopulse_api.adapters.novu import NovuSubscriberDirectory, novu_http_client
from limnopulse_api.adapters.redis import RedisCacheRepository
from limnopulse_api.adapters.sqs_billing_events import SqsBillingEventPublisher
from limnopulse_api.adapters.sqs_provisioning_commands import SqsProvisioningCommandPublisher
from limnopulse_api.adapters.stripe_composition import compose_billing
from limnopulse_api.api.router import build_api_router
from limnopulse_api.api.v2.router import v2_safe_request_validation_exception_handler
from limnopulse_api.auth.providers import build_auth_provider
from limnopulse_api.core.config import (
    Settings,
    dynamodb_client_kwargs,
    get_settings,
    sqs_client_kwargs,
)
from limnopulse_api.services.billing_events import BillingEventIntake, print_billing_metrics
from limnopulse_api.services.cognito_identity import CognitoIdentityVerifier, DevIdentityVerifier
from limnopulse_api.services.memberships import MembershipService
from limnopulse_core.adapters.aws_clients import AwsClientKwargs
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_billing_requests import DynamoBillingRequestRepository
from limnopulse_core.adapters.dynamodb_calibrations import DynamoCalibrationRepository
from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_health_evidence import DynamoHealthEvidenceReader
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.dynamodb_quota import QuotaWriter
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.core.errors import (
    EntitlementsUnavailableError,
    QuotaDeniedError,
    TelemetryQueryError,
)
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService

__all__ = ["app", "create_app", "dynamodb_client_kwargs"]

_LOGGER = logging.getLogger(__name__)
_PROVISIONING_SQS_CONFIG = Config(
    connect_timeout=3, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 2}
)
_DYNAMODB_CONFIG = Config(
    connect_timeout=1, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 4}
)
_BILLING_SQS_CONFIG = Config(
    connect_timeout=2, read_timeout=3, retries={"mode": "standard", "total_max_attempts": 2}
)
_COGNITO_CONFIG = Config(
    connect_timeout=0.5, read_timeout=1, retries={"mode": "standard", "total_max_attempts": 2}
)


def _notification_credentials(settings: Settings) -> tuple[str, str] | None:
    secret_key = settings.novu_secret_key
    application_identifier = settings.novu_application_identifier
    if secret_key is None and application_identifier is None:
        return None
    if secret_key is not None and application_identifier is not None:
        credentials = (secret_key.get_secret_value(), application_identifier)
        if all(value.isascii() and value.isprintable() for value in credentials):
            return credentials
    _LOGGER.warning(
        "notification inbox disabled: NOVU_SECRET_KEY and NOVU_APPLICATION_IDENTIFIER "
        "must both be set to printable ASCII"
    )
    return None


def _billing_repository(settings: Settings, client: Any) -> DynamoBillingRequestRepository:
    return DynamoBillingRequestRepository(
        settings.dynamodb_domain_table, client, audit_table_name=settings.dynamodb_audit_table
    )


def _cognito_client_kwargs(settings: Settings) -> AwsClientKwargs:
    kwargs: AwsClientKwargs = {"region_name": settings.aws_region}
    if settings.app_env in {"local", "test"}:
        kwargs["aws_access_key_id"] = "local"
        kwargs["aws_secret_access_key"] = "local"
    return kwargs


async def _handle_infrastructure_error(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "service unavailable"})


async def _handle_quota_denied(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=402, content={"detail": str(exc)})


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved_settings = settings or get_settings()
    print_billing_metrics()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if any(
            hasattr(app.state, attribute_name)
            for attribute_name in (
                "domain_repository",
                "alert_rule_repository",
                "alert_event_repository",
                "cognito_identity_verifier",
                "cognito_client",
                "membership_service",
                "auth_provider",
                "cache_repository",
                "redis_client",
                "influxdb_client",
                "site_asset_repository",
                "device_component_repository",
                "calibration_repository",
                "integration_repository",
                "deployment_repository",
                "health_evidence_reader",
                "observation_reader",
                "observation_writer",
                "observation_write_service",
                "integration_lifecycle_repository",
                "device_provisioning_repository",
                "provider_identity_naming",
                "provisioning_command_publisher",
                "subscriber_directory",
                "history_gate",
                "billing_store",
                "billing_gateway",
                "billing_event_intake",
            )
        ):
            yield
            return

        redis_client = redis.from_url(resolved_settings.redis_url)
        app.state.redis_client = redis_client
        app.state.cache_repository = RedisCacheRepository(redis_client)
        dynamodb_client = boto3.client(
            "dynamodb",
            **dynamodb_client_kwargs(resolved_settings),
            config=_DYNAMODB_CONFIG,
        )
        billing = _billing_repository(resolved_settings, dynamodb_client)
        app.state.billing_store = billing
        quotas = QuotaWriter(
            resolved_settings.dynamodb_domain_table,
            store=billing,
            mode=resolved_settings.billing_enforcement,
        )
        app.state.history_gate = EntitlementHistoryGate(
            billing, resolved_settings.billing_enforcement
        )
        app.state.domain_repository = DynamoDomainRepository(
            table_name=resolved_settings.dynamodb_domain_table,
            client=dynamodb_client,
            quotas=quotas,
        )
        app.state.lead_repository = DynamoLeadRepository(
            resolved_settings.dynamodb_domain_table, dynamodb_client
        )
        app.state.alert_rule_repository = DynamoAlertRuleRepository(
            domain_table_name=resolved_settings.dynamodb_domain_table,
            audit_table_name=resolved_settings.dynamodb_audit_table,
            client=dynamodb_client,
            quotas=quotas,
        )
        app.state.alert_event_repository = DynamoAlertEventRepository(
            domain_table_name=resolved_settings.dynamodb_domain_table,
            audit_table_name=resolved_settings.dynamodb_audit_table,
            client=dynamodb_client,
        )
        app.state.site_asset_repository = DynamoSiteAssetRepository(
            resolved_settings.dynamodb_domain_table, dynamodb_client, quotas=quotas
        )
        app.state.device_component_repository = DynamoDeviceComponentRepository(
            resolved_settings.dynamodb_domain_table, dynamodb_client, quotas=quotas
        )
        app.state.calibration_repository = DynamoCalibrationRepository(
            resolved_settings.dynamodb_domain_table,
            dynamodb_client,
            audit_table_name=resolved_settings.dynamodb_audit_table,
        )
        app.state.integration_repository = DynamoIntegrationRepository(
            resolved_settings.dynamodb_domain_table, dynamodb_client, quotas=quotas
        )
        app.state.deployment_repository = DynamoDeploymentRepository(
            resolved_settings.dynamodb_domain_table, dynamodb_client
        )
        app.state.health_evidence_reader = DynamoHealthEvidenceReader(
            resolved_settings.dynamodb_domain_table, dynamodb_client
        )
        app.state.integration_lifecycle_repository = DynamoIntegrationRepository(
            resolved_settings.dynamodb_domain_table,
            dynamodb_client,
            audit_table_name=resolved_settings.dynamodb_audit_table,
            quotas=quotas,
        )
        app.state.device_provisioning_repository = DynamoDeviceProvisioningRepository(
            resolved_settings.dynamodb_domain_table,
            dynamodb_client,
            audit_table_name=resolved_settings.dynamodb_audit_table,
        )
        app.state.provider_identity_naming = AwsIotThingNaming(resolved_settings.environment_name)
        if resolved_settings.provisioning_commands_queue_url:
            sqs_client = boto3.client(
                "sqs",
                **sqs_client_kwargs(resolved_settings),
                config=_PROVISIONING_SQS_CONFIG,
            )
            app.state.provisioning_command_publisher = SqsProvisioningCommandPublisher(
                client=sqs_client,
                queue_url=resolved_settings.provisioning_commands_queue_url,
            )
        composed = compose_billing(resolved_settings)
        if composed is not None:
            app.state.billing_gateway = composed.gateway
            billing_sqs_client = boto3.client(
                "sqs", **sqs_client_kwargs(resolved_settings), config=_BILLING_SQS_CONFIG
            )
            app.state.billing_event_intake = BillingEventIntake(
                composed.provider,
                SqsBillingEventPublisher(
                    client=billing_sqs_client, queue_url=composed.events_queue_url
                ),
            )
        if resolved_settings.auth_mode == "dev":
            app.state.cognito_identity_verifier = DevIdentityVerifier()
        else:
            cognito_client = boto3.client(
                "cognito-idp",
                **_cognito_client_kwargs(resolved_settings),
                config=_COGNITO_CONFIG,
            )
            app.state.cognito_client = cognito_client
            app.state.cognito_identity_verifier = CognitoIdentityVerifier(cognito_client)
        app.state.membership_service = MembershipService(
            domain_repository=app.state.domain_repository,
            cache=app.state.cache_repository,
            membership_ttl_seconds=resolved_settings.membership_cache_ttl_seconds,
        )
        app.state.auth_provider = build_auth_provider(
            resolved_settings,
            cache=app.state.cache_repository,
        )
        influxdb_client = InfluxDBClient(
            url=resolved_settings.influxdb_url,
            token=resolved_settings.influxdb_token,
            org=resolved_settings.influxdb_org,
        )
        app.state.influxdb_client = influxdb_client
        query_api = influxdb_client.query_api()
        influxdb_org = resolved_settings.influxdb_org
        influxdb_bucket = resolved_settings.influxdb_bucket_raw
        app.state.observation_reader = InfluxObservationReader(
            query_api=query_api, org=influxdb_org, bucket=influxdb_bucket
        )
        observation_writer = InfluxObservationWriter(
            write_api=influxdb_client.write_api(write_options=SYNCHRONOUS),
            bucket=influxdb_bucket,
            org=influxdb_org,
        )
        app.state.observation_writer = observation_writer
        app.state.observation_write_service = ObservationWriteService(writer=observation_writer)

        async with AsyncExitStack() as provider_clients:
            credentials = _notification_credentials(resolved_settings)
            if credentials is not None:
                secret_key, application_identifier = credentials
                app.state.subscriber_directory = NovuSubscriberDirectory(
                    await provider_clients.enter_async_context(novu_http_client()),
                    secret_key=secret_key,
                    application_identifier=application_identifier,
                )
            with closing(influxdb_client):
                try:
                    yield
                finally:
                    await redis_client.aclose()

    app = FastAPI(title="Limnopulse API", version="0.1.0", lifespan=lifespan)
    app.state.settings = resolved_settings
    app.add_exception_handler(BotoCoreError, _handle_infrastructure_error)
    app.add_exception_handler(ClientError, _handle_infrastructure_error)
    app.add_exception_handler(QuotaDeniedError, _handle_quota_denied)
    app.add_exception_handler(EntitlementsUnavailableError, _handle_infrastructure_error)
    app.add_exception_handler(TelemetryQueryError, _handle_infrastructure_error)
    app.exception_handler(RequestValidationError)(v2_safe_request_validation_exception_handler)
    app.include_router(build_api_router())
    return app


app = create_app()
