from functools import lru_cache
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from limnopulse_core.adapters.aws_clients import AwsClientKwargs, aws_client_kwargs
from limnopulse_core.services.provider_identity_naming import ENVIRONMENT_NAME_PATTERN

AppEnv = Literal["local", "test", "staging", "prod"]
AuthMode = Literal["dev", "cognito"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    app_env: AppEnv = "local"
    auth_mode: AuthMode = "dev"
    environment_name: str = Field(default="local", pattern=ENVIRONMENT_NAME_PATTERN)
    aws_region: str = "us-east-1"
    cognito_user_pool_id: str = ""
    cognito_client_id: str = ""
    cognito_issuer: str = ""
    dynamodb_domain_table: str = "LimnopulseDomain"
    dynamodb_audit_table: str = "LimnopulseAudit"
    dynamodb_endpoint_url: str | None = None
    sqs_endpoint_url: str | None = None
    provisioning_commands_queue_url: str = ""
    lead_rate_limit_per_minute: int = Field(default=5, ge=1, le=100)
    redis_url: str = "redis://localhost:6379/0"
    influxdb_url: str = "http://localhost:8086"
    influxdb_token: str = "local-dev-token"
    influxdb_org: str = "limnopulse"
    influxdb_bucket_raw: str = "limnopulse_raw"
    telemetry_default_range: str = "-1h"
    telemetry_max_limit: int = Field(default=1_000, ge=1, le=10_000)
    jwks_cache_ttl_seconds: int = Field(default=43_200, ge=21_600, le=86_400)
    membership_cache_ttl_seconds: int = Field(default=120, ge=60, le=300)
    telegram_webhook_enabled: bool = True
    telegram_bot_username: str = Field(
        default="limnopulse_local_bot",
        pattern=r"^[A-Za-z0-9_]{5,32}$",
    )
    telegram_webhook_secret: str | None = Field(
        default=None,
        min_length=1,
        max_length=256,
        pattern=r"^[A-Za-z0-9_-]+$",
    )
    telegram_webhook_secret_arn: str | None = None
    telegram_webhook_secret_cache_ttl_seconds: int = Field(default=60, ge=5, le=300)

    @model_validator(mode="after")
    def validate_auth_mode_for_environment(self) -> "Settings":
        if self.auth_mode == "dev" and self.app_env not in {"local", "test"}:
            raise ValueError("AUTH_MODE=dev is only allowed when APP_ENV is local or test")
        if self.app_env in {"staging", "prod"} and self.telegram_webhook_enabled:
            if self.telegram_webhook_secret is not None:
                raise ValueError(
                    "TELEGRAM_WEBHOOK_SECRET is only allowed when APP_ENV is local or test"
                )
            if not self.telegram_webhook_secret_arn:
                raise ValueError("TELEGRAM_WEBHOOK_SECRET_ARN is required")
            if self.telegram_bot_username == "limnopulse_local_bot":
                raise ValueError("TELEGRAM_BOT_USERNAME must be configured")
        return self

    @model_validator(mode="after")
    def validate_environment_name_in_prod(self) -> "Settings":
        if self.app_env == "prod" and self.environment_name == "local":
            raise ValueError("ENVIRONMENT_NAME must name the deployment environment in prod")
        return self

    @model_validator(mode="after")
    def validate_provisioning_queue_in_prod(self) -> "Settings":
        if self.app_env == "prod" and not self.provisioning_commands_queue_url.strip():
            raise ValueError("PROVISIONING_COMMANDS_QUEUE_URL is required in prod")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()


def dynamodb_client_kwargs(settings: Settings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.dynamodb_endpoint_url,
    )


def sqs_client_kwargs(settings: Settings) -> AwsClientKwargs:
    return aws_client_kwargs(
        region_name=settings.aws_region,
        app_env=settings.app_env,
        endpoint_url=settings.sqs_endpoint_url,
    )
