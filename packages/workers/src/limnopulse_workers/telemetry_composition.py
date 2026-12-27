from collections.abc import Callable
from contextlib import ExitStack
from typing import Any

import boto3
from botocore.config import Config
from influxdb_client.client.influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_deployments import DynamoDeploymentRepository
from limnopulse_core.adapters.dynamodb_devices_v2 import DynamoDeviceComponentRepository
from limnopulse_core.adapters.dynamodb_entitlements import DynamoEntitlementReader
from limnopulse_core.adapters.dynamodb_integrations import DynamoIntegrationRepository
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.adapters.influxdb_v2_writer import InfluxObservationWriter
from limnopulse_core.adapters.s3_telemetry_archive import S3TelemetryArchive
from limnopulse_core.adapters.telemetry_metrics_log import StructuredLogTelemetryMetrics
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService
from limnopulse_core.services.trusted_mapping import (
    ProviderIngressMapping,
    TrustedMappingService,
)
from limnopulse_workers.adapters.dynamodb_ingest_state import DynamoIngestStateRepository
from limnopulse_workers.adapters.dynamodb_quarantine import DynamoQuarantineRepository
from limnopulse_workers.services.ingest_processor import (
    IngestMessageProcessor,
    ProviderIngress,
    RetryPolicy,
)
from limnopulse_workers.services.ingest_state import IngestStateService
from limnopulse_workers.services.keyed_retry import KeyedRetryQueue
from limnopulse_workers.services.suspension_gate import SuspensionGate
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import TelemetryPipeline
from limnopulse_workers.settings import (
    WorkerSettings,
    dynamodb_client_kwargs,
    s3_client_kwargs,
)
from limnopulse_workers.telemetry_ingest_limits import provider_integration_limiter

CONNECT_TIMEOUT_SECONDS = 3
DYNAMODB_READ_TIMEOUT_SECONDS = 10
DYNAMODB_TOTAL_ATTEMPTS = 2
S3_READ_TIMEOUT_SECONDS = 10
S3_TOTAL_ATTEMPTS = 3
INFLUX_TIMEOUT_SECONDS = 10
SNAPSHOT_TIMEOUT_SECONDS = 1


def build_ingest_queue(
    settings: WorkerSettings,
    *,
    client_factory: Callable[..., Any] = boto3.client,
    influx_client_factory: Callable[..., Any] = InfluxDBClient,
    resources: ExitStack | None = None,
) -> KeyedRetryQueue:
    if not settings.telemetry_archive_bucket:
        raise ValueError("the telemetry stream needs the archive bucket for dead letters")
    dynamodb = client_factory(
        "dynamodb",
        **dynamodb_client_kwargs(settings),
        config=Config(
            connect_timeout=CONNECT_TIMEOUT_SECONDS,
            read_timeout=DYNAMODB_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": DYNAMODB_TOTAL_ATTEMPTS},
        ),
    )
    _own(resources, dynamodb)
    s3 = client_factory(
        "s3",
        **s3_client_kwargs(settings),
        config=Config(
            connect_timeout=CONNECT_TIMEOUT_SECONDS,
            read_timeout=S3_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": S3_TOTAL_ATTEMPTS},
        ),
    )
    _own(resources, s3)
    influxdb = influx_client_factory(
        url=settings.influxdb_url,
        token=settings.influxdb_token,
        org=settings.influxdb_org,
        timeout=INFLUX_TIMEOUT_SECONDS * 1000,
    )
    _own(resources, influxdb)
    writer = InfluxObservationWriter(
        write_api=influxdb.write_api(write_options=SYNCHRONOUS),
        bucket=settings.influxdb_bucket_raw,
        org=settings.influxdb_org,
    )
    snapshots = client_factory(
        "dynamodb",
        **dynamodb_client_kwargs(settings),
        config=Config(
            connect_timeout=SNAPSHOT_TIMEOUT_SECONDS,
            read_timeout=SNAPSHOT_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": DYNAMODB_TOTAL_ATTEMPTS},
        ),
    )
    _own(resources, snapshots)
    table = settings.dynamodb_domain_table
    devices = DynamoDeviceComponentRepository(table, dynamodb)
    integrations = DynamoIntegrationRepository(table, dynamodb)
    pipeline = TelemetryPipeline(
        normalizer=TelemetryNormalizer(
            components=devices,
            deployments=DynamoDeploymentRepository(table, dynamodb),
            clock=utc_now,
        ),
        write_service=ObservationWriteService(writer=writer),
    )
    metrics = StructuredLogTelemetryMetrics()
    state = DynamoIngestStateRepository(table, dynamodb)
    processor = IngestMessageProcessor(
        mapping=TrustedMappingService(
            resolver=integrations,
            integrations=integrations,
            devices=devices,
        ),
        pipeline=pipeline,
        quarantine=DynamoQuarantineRepository(table, dynamodb),
        state=IngestStateService(state),
        metrics=metrics,
        clock=utc_now,
        retry=RetryPolicy(
            base=settings.telemetry_ingest_retry_base_seconds,
            cap=settings.telemetry_ingest_retry_cap_seconds,
            max_attempts=settings.telemetry_ingest_retry_attempts,
        ),
        provider=ProviderIngress(
            mapping=ProviderIngressMapping(
                naming=AwsIotThingNaming(settings.environment_name),
                resolver=integrations,
                integrations=integrations,
                devices=devices,
                components=devices,
                bindings=state,
            ),
            limiter=provider_integration_limiter(),
        ),
        suspension=SuspensionGate(
            entitlements=DynamoEntitlementReader(table, snapshots),
            mode=settings.billing_enforcement,
        ),
    )
    return KeyedRetryQueue(
        processor=processor,
        dead_letters=S3TelemetryArchive(
            client=s3,
            bucket=settings.telemetry_archive_bucket,
            archive_prefix=settings.telemetry_archive_prefix,
            dead_letter_prefix=settings.telemetry_dead_letter_prefix,
        ),
        metrics=metrics,
        clock=utc_now,
        deadline_seconds=settings.telemetry_ingest_processing_deadline_seconds,
    )


def _own(resources: ExitStack | None, client: Any) -> None:
    if resources is not None:
        resources.callback(client.close)
