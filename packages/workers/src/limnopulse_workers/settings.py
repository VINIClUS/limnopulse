from typing import Literal

from pydantic import Field, ValidationError, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from limnopulse_core.adapters.aws_clients import AwsClientKwargs, aws_client_kwargs
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.services.provider_identity_naming import ENVIRONMENT_NAME_PATTERN

AppEnv = Literal["local", "test", "staging", "prod"]


class WorkerSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    app_env: AppEnv = "local"
    environment_name: str = Field(default="local", pattern=ENVIRONMENT_NAME_PATTERN)
    aws_region: str = "us-east-1"
    dynamodb_domain_table: str = "LimnopulseDomain"
    dynamodb_endpoint_url: str | None = None
    sqs_endpoint_url: str | None = None
    provisioning_commands_queue_url: str = ""
    device_connection_events_queue_url: str = ""
    billing_events_queue_url: str = ""
    influxdb_url: str = "http://localhost:8086"
    influxdb_token: str = "local-dev-token"
    influxdb_org: str = "limnopulse"
    influxdb_bucket_raw: str = "limnopulse_raw"
    telemetry_ingest_processing_deadline_seconds: int = Field(default=45, ge=5, le=900)
    telemetry_ingest_retry_base_seconds: int = Field(default=30, ge=1, le=900)
    telemetry_ingest_retry_cap_seconds: int = Field(default=900, ge=1, le=43_200)
    telemetry_ingest_retry_attempts: int = Field(default=8, ge=1, le=32)
    billing_enforcement: EnforcementMode = EnforcementMode.AUDIT
    telemetry_archive_bucket: str = ""
    telemetry_dead_letter_prefix: str = Field(default="deadletter/", pattern=r"^[a-z0-9-]+/$")
    telemetry_archive_prefix: str = Field(default="raw/", pattern=r"^[a-z0-9-]+/$")
    kinesis_endpoint_url: str | None = None
    s3_endpoint_url: str | None = None
    telemetry_stream_name: str = ""
    aws_account_id: str = Field(default="", pattern=r"^(?:[0-9]{12})?$")
    aws_iot_device_policy_name: str = Field(default="", pattern=r"^[\w+=,.@-]{0,128}$")
    aws_iot_provisioning_max_messages: int = Field(default=4, ge=1, le=10)
    aws_iot_provisioning_wait_seconds: int = Field(default=20, ge=0, le=20)
    aws_iot_provisioning_visibility_seconds: int = Field(default=120, ge=30, le=43_200)
    aws_iot_provisioning_processing_deadline_seconds: int = Field(default=90, ge=10, le=900)
    aws_iot_provisioning_retry_base_seconds: int = Field(default=30, ge=1, le=900)
    aws_iot_provisioning_retry_cap_seconds: int = Field(default=900, ge=1, le=43_200)
    aws_iot_provisioning_drain_seconds: int = Field(default=30, ge=1, le=300)
    aws_iot_provisioning_in_flight_timeout_seconds: int = Field(
        default=259_200, ge=21_600, le=1_209_600
    )
    aws_iot_reconcile_interval_seconds: int = Field(default=3_600, ge=300, le=86_400)
    aws_iot_reconcile_deadline_seconds: int = Field(default=300, ge=30, le=3_600)

    @field_validator("billing_enforcement", mode="before")
    @classmethod
    def read_blank_enforcement_as_audit(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip() or EnforcementMode.AUDIT
        return value

    @model_validator(mode="after")
    def validate_retry_base_within_cap(self) -> "WorkerSettings":
        if self.telemetry_ingest_retry_base_seconds > self.telemetry_ingest_retry_cap_seconds:
            raise ValueError(
                "TELEMETRY_INGEST_RETRY_BASE_SECONDS must not exceed "
                "TELEMETRY_INGEST_RETRY_CAP_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def validate_provisioning_retry_base_within_cap(self) -> "WorkerSettings":
        if (
            self.aws_iot_provisioning_retry_base_seconds
            > self.aws_iot_provisioning_retry_cap_seconds
        ):
            raise ValueError(
                "AWS_IOT_PROVISIONING_RETRY_BASE_SECONDS must not exceed "
                "AWS_IOT_PROVISIONING_RETRY_CAP_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def validate_distinct_archive_prefixes(self) -> "WorkerSettings":
        if self.telemetry_dead_letter_prefix == self.telemetry_archive_prefix:
            raise ValueError(
                "TELEMETRY_DEAD_LETTER_PREFIX must differ from TELEMETRY_ARCHIVE_PREFIX"
            )
        return self

    @model_validator(mode="after")
    def validate_environment_name_in_prod(self) -> "WorkerSettings":
        if self.app_env == "prod" and self.environment_name == "local":
            raise ValueError("ENVIRONMENT_NAME must name the deployment environment in prod")
        return self


def invalid_setting_names(error: ValidationError) -> list[str]:
    names = {
        str(found["loc"][0]).upper() if found["loc"] else found["msg"].removeprefix("Value error, ")
        for found in error.errors()
    }
    return sorted(names)


def dynamodb_client_kwargs(settings: WorkerSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.dynamodb_endpoint_url,
    )


def sqs_client_kwargs(settings: WorkerSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.sqs_endpoint_url,
    )


def cloudwatch_client_kwargs(settings: WorkerSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region, app_env=settings.app_env, endpoint_url=None
    )


def kinesis_client_kwargs(settings: WorkerSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.kinesis_endpoint_url,
    )


def s3_client_kwargs(settings: WorkerSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.s3_endpoint_url,
    )
