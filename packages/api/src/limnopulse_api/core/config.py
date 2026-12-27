from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from limnopulse_core.adapters.aws_clients import AwsClientKwargs, aws_client_kwargs
from limnopulse_core.domain.billing import EnforcementMode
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
    billing_enforcement: EnforcementMode = EnforcementMode.AUDIT
    stripe_secret_key: SecretStr = SecretStr("")
    stripe_webhook_secrets: SecretStr = SecretStr("")
    stripe_mode: str = ""
    stripe_portal_configuration_id: str = ""
    billing_price_catalog: str = ""
    billing_web_base_url: str = ""
    billing_events_queue_url: str = ""
    novu_secret_key: SecretStr | None = None
    novu_application_identifier: str | None = None

    @field_validator("novu_secret_key", "novu_application_identifier", mode="before")
    @classmethod
    def strip_blank_notification_settings(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip() or None
        return value

    @field_validator("billing_enforcement", mode="before")
    @classmethod
    def read_blank_enforcement_as_audit(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip() or EnforcementMode.AUDIT
        return value

    @model_validator(mode="after")
    def validate_auth_mode_for_environment(self) -> "Settings":
        if self.auth_mode == "dev" and self.app_env not in {"local", "test"}:
            raise ValueError("AUTH_MODE=dev is only allowed when APP_ENV is local or test")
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
