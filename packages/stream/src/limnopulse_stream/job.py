import logging
import signal
import threading
from types import FrameType
from typing import Any

from pydantic import ValidationError
from pyflink.common import Configuration, JobStatus, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import Source
from pyflink.java_gateway import get_gateway

from limnopulse_stream.checkpoints import prune_other_jobs
from limnopulse_stream.function import IngestRecordFunction
from limnopulse_stream.liveness import liveness_path, mark
from limnopulse_stream.options import job_options, source_options
from limnopulse_stream.settings import StreamSettings, invalid_settings
from limnopulse_workers.services.keyed_retry import record_key
from limnopulse_workers.settings import WorkerSettings

logger = logging.getLogger("limnopulse.telemetry.stream")

JOB_NAME = "limnopulse-telemetry-stream"
SOURCE_UID = "telemetry-stream-source"
INGEST_UID = "telemetry-ingest"
MAX_PARALLELISM = 128
EXIT_STOPPED = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 78


def flink_configuration(settings: StreamSettings) -> Configuration:
    config = Configuration()
    for key, value in job_options(settings).items():
        config.set_string(key, value)
    return config


def kinesis_source(settings: StreamSettings) -> Source:
    gateway = get_gateway()
    config = gateway.jvm.org.apache.flink.configuration.Configuration()
    for key, value in source_options(settings).items():
        config.setString(key, value)
    builder = gateway.jvm.org.apache.flink.connector.kinesis.source.KinesisStreamsSource.builder()
    source = (
        builder.setStreamArn(settings.telemetry_stream_arn)
        .setSourceConfig(config)
        .setDeserializationSchema(SimpleStringSchema()._j_deserialization_schema)
        .build()
    )
    return Source(source)


def build_environment(settings: StreamSettings) -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment(flink_configuration(settings))
    env.set_parallelism(1)
    env.set_max_parallelism(MAX_PARALLELISM)
    env.add_jars(settings.telemetry_stream_connector_jar.as_uri())
    records = env.from_source(
        kinesis_source(settings), WatermarkStrategy.no_watermarks(), SOURCE_UID, Types.STRING()
    ).uid(SOURCE_UID)
    records.key_by(record_key, key_type=Types.STRING()).process(
        IngestRecordFunction(), Types.STRING()
    ).uid(INGEST_UID).name(INGEST_UID)
    return env


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        settings = StreamSettings()
        WorkerSettings()
    except ValidationError as error:
        logger.error("telemetry stream settings are invalid: %s", invalid_settings(error))
        return EXIT_CONFIG
    if not settings.telemetry_stream_arn:
        logger.error("telemetry stream settings are invalid: no stream ARN")
        return EXIT_CONFIG
    stop = threading.Event()

    def request_stop(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    settings.telemetry_stream_checkpoint_dir.mkdir(parents=True, exist_ok=True)
    client = build_environment(settings).execute_async(JOB_NAME)
    job_id = str(client.get_job_id())
    logger.info("telemetry stream job started: job=%s", job_id)
    return supervise(client, settings, job_id, stop)


def supervise(client: Any, settings: StreamSettings, job_id: str, stop: threading.Event) -> int:
    stamp = liveness_path()
    while not stop.wait(settings.telemetry_stream_status_poll_seconds):
        status = client.get_job_status().result()
        if status in (JobStatus.FAILED, JobStatus.CANCELED, JobStatus.FINISHED):
            logger.error("telemetry stream job ended: status=%s", status.name)
            return EXIT_FAILURE
        if status is JobStatus.RUNNING:
            try:
                mark(stamp, stall_after_seconds=settings.telemetry_stream_stall_after_seconds)
            except OSError as error:
                logger.warning("telemetry stream liveness not written (%s)", type(error).__name__)
            prune_other_jobs(settings.telemetry_stream_checkpoint_dir, job_id)
    client.cancel().result()
    logger.info("telemetry stream job cancelled")
    return EXIT_STOPPED
