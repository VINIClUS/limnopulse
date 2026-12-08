from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from limnopulse_core.adapters.aws_clients import AwsClientKwargs, aws_client_kwargs

AppEnv = Literal["local", "test", "staging", "prod"]


class IngressSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    app_env: AppEnv = "local"
    aws_region: str = "us-east-1"
    dynamodb_domain_table: str = "LimnopulseDomain"
    dynamodb_audit_table: str = "LimnopulseAudit"
    dynamodb_endpoint_url: str | None = None
    sqs_endpoint_url: str | None = None
    sqs_telemetry_ingress_queue_url: str = Field(min_length=1)
    ingest_rate_limit_per_minute: int = Field(default=120, ge=1, le=6_000)
    ingest_rate_limit_burst: int = Field(default=20, ge=1, le=1_000)
    ingest_rate_limiter_max_keys: int = Field(default=10_000, ge=100, le=1_000_000)
    ingest_preauth_rate_limit_per_minute: int = Field(default=60, ge=1, le=6_000)
    ingest_preauth_global_per_minute: int = Field(default=600, ge=1, le=60_000)


def dynamodb_client_kwargs(settings: IngressSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.dynamodb_endpoint_url,
    )


def sqs_client_kwargs(settings: IngressSettings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.sqs_endpoint_url,
    )
