import sys

from limnopulse_stream.checkpoints import latest_checkpoint
from limnopulse_stream.settings import StreamSettings


def job_options(settings: StreamSettings) -> dict[str, str]:
    options = {
        "execution.checkpointing.dir": settings.telemetry_stream_checkpoint_dir.as_uri(),
        "execution.checkpointing.interval": (
            f"{settings.telemetry_stream_checkpoint_interval_seconds} s"
        ),
        "execution.checkpointing.timeout": (
            f"{settings.telemetry_stream_checkpoint_timeout_seconds} s"
        ),
        "execution.checkpointing.externalized-checkpoint-retention": "RETAIN_ON_CANCELLATION",
        "execution.checkpointing.num-retained": "2",
        "restart-strategy.type": "exponential-delay",
        "python.execution-mode": "process",
        "python.fn-execution.bundle.size": "10",
        "python.fn-execution.bundle.time": "100",
        "python.executable": sys.executable,
        "python.client.executable": sys.executable,
    }
    restore = latest_checkpoint(settings.telemetry_stream_checkpoint_dir)
    if restore is not None:
        options["execution.state-recovery.path"] = str(restore)
        options["execution.state-recovery.claim-mode"] = "CLAIM"
    return options


def source_options(settings: StreamSettings) -> dict[str, str]:
    options = {
        "aws.region": settings.stream_region,
        "source.init.position": settings.telemetry_stream_initial_position,
        "source.reader.empty-records-fetch-interval": (
            f"{settings.telemetry_stream_empty_fetch_interval_ms} ms"
        ),
    }
    if settings.kinesis_endpoint_url:
        options["aws.endpoint"] = settings.kinesis_endpoint_url
    return options
