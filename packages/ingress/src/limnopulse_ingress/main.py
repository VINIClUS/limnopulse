import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TextIO

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI
from fastapi.requests import Request
from fastapi.responses import JSONResponse

from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_ingest_credentials import DynamoIngestCredentialRepository
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.sqs_ingestion import SqsIngressQueue
from limnopulse_core.adapters.telemetry_metrics_log import (
    METRICS_LOGGER,
    StructuredLogTelemetryMetrics,
)
from limnopulse_core.services.trusted_mapping import TrustedMappingService
from limnopulse_ingress.adapters.dynamodb_ingress_receipts import DynamoIngressReceiptRepository
from limnopulse_ingress.api import health, ingest_v2
from limnopulse_ingress.api.ingestion_dependencies import INGESTION_STATE_NAMES
from limnopulse_ingress.services.connector_auth import IngestCredentialAuthenticator
from limnopulse_ingress.services.ingress_entitlements import AllowDirectIngressEntitlements
from limnopulse_ingress.services.ingress_rate_limit import ingress_rate_limiters
from limnopulse_ingress.settings import (
    IngressSettings,
    dynamodb_client_kwargs,
    sqs_client_kwargs,
)

__all__ = ["create_app"]

_INGRESS_SQS_CONFIG = Config(
    connect_timeout=5, read_timeout=10, retries={"mode": "standard", "max_attempts": 1}
)


class _MetricsLineHandler(logging.StreamHandler[TextIO]):
    _limnopulse_metrics = True


def _enable_metrics_logging() -> None:
    metrics_logger = logging.getLogger(METRICS_LOGGER)
    metrics_logger.setLevel(logging.INFO)
    metrics_logger.propagate = False
    if not any(getattr(h, "_limnopulse_metrics", False) for h in metrics_logger.handlers):
        handler = _MetricsLineHandler()
        handler.setFormatter(logging.Formatter("%(message)s"))
        metrics_logger.addHandler(handler)


def _wire_ingestion(app: FastAPI, settings: IngressSettings) -> None:
    _enable_metrics_logging()
    table = settings.dynamodb_domain_table
    dynamodb_client = boto3.client("dynamodb", **dynamodb_client_kwargs(settings))
    credentials = DynamoIngestCredentialRepository(
        table, dynamodb_client, audit_table_name=settings.dynamodb_audit_table
    )
    integrations = DynamoIntegrationRepository(table, dynamodb_client)
    devices = DynamoDeviceComponentRepository(table, dynamodb_client)
    limiters = ingress_rate_limiters(
        preauth_global_per_minute=settings.ingest_preauth_global_per_minute,
        preauth_per_minute=settings.ingest_preauth_rate_limit_per_minute,
        account_per_minute=settings.ingest_rate_limit_per_minute,
        account_burst=settings.ingest_rate_limit_burst,
        max_keys=settings.ingest_rate_limiter_max_keys,
    )
    sqs_client = boto3.client("sqs", **sqs_client_kwargs(settings), config=_INGRESS_SQS_CONFIG)
    app.state.connector_authenticator = IngestCredentialAuthenticator(
        credentials=credentials, integrations=integrations
    )
    app.state.trusted_mapping = TrustedMappingService(
        resolver=integrations, integrations=integrations, devices=devices, components=devices
    )
    app.state.ingress_receipt_repository = DynamoIngressReceiptRepository(table, dynamodb_client)
    app.state.ingress_queue_producer = SqsIngressQueue(
        client=sqs_client, queue_url=settings.sqs_telemetry_ingress_queue_url
    )
    app.state.ingress_preauth_global_rate_limiter = limiters.preauth_global
    app.state.ingress_preauth_rate_limiter = limiters.preauth
    app.state.ingress_rate_limiter = limiters.account
    app.state.ingress_entitlement_check = AllowDirectIngressEntitlements()
    app.state.telemetry_metrics = StructuredLogTelemetryMetrics()


async def _handle_infrastructure_error(request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "service unavailable"})


def create_app(settings: IngressSettings | None = None) -> FastAPI:
    resolved_settings = settings or IngressSettings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if not any(hasattr(app.state, name) for name in INGESTION_STATE_NAMES):
            _wire_ingestion(app, resolved_settings)
        yield

    app = FastAPI(
        title="Limnopulse Ingress",
        version="0.1.0",
        lifespan=lifespan,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
    )
    app.state.settings = resolved_settings
    app.add_exception_handler(BotoCoreError, _handle_infrastructure_error)
    app.add_exception_handler(ClientError, _handle_infrastructure_error)
    app.include_router(health.router)
    app.include_router(ingest_v2.router)
    return app
