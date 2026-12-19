from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

InitialPosition = Literal["TRIM_HORIZON", "LATEST"]


class StreamSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    aws_region: str = "us-east-1"
    telemetry_stream_arn: str = Field(
        default="",
        pattern=r"^(?:arn:aws[a-z-]*:kinesis:[a-z0-9-]+:[0-9]{12}:stream/[A-Za-z0-9_.-]{1,128})?$",
    )
    kinesis_endpoint_url: str | None = None
    telemetry_stream_initial_position: InitialPosition = "TRIM_HORIZON"
    telemetry_stream_empty_fetch_interval_ms: int = Field(default=2_000, ge=1_000, le=60_000)
    telemetry_stream_checkpoint_dir: Path = Path("/var/lib/limnopulse/checkpoints")
    telemetry_stream_checkpoint_interval_seconds: int = Field(default=60, ge=5, le=3_600)
    telemetry_stream_checkpoint_timeout_seconds: int = Field(default=600, ge=60, le=3_600)
    telemetry_stream_connector_jar: Path = Path(
        "/opt/limnopulse/flink/flink-sql-connector-aws-kinesis-streams.jar"
    )
    telemetry_stream_status_poll_seconds: int = Field(default=10, ge=1, le=60)
    telemetry_stream_stall_after_seconds: int = Field(default=180, ge=30, le=3_600)
