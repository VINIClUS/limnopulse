from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from tests.support.influx_harness import influx_settings
from tests.support.ingestion_harness import dynamodb_client, kinesis_client, s3_client
from tests.support.provider_ingress_world import ENVIRONMENT

JVM_ARGS = "-Xmx384m -XX:MaxMetaspaceSize=192m -XX:+UseSerialGC"
CHECKPOINT_INTERVAL_SECONDS = 5
STOP_GRACE_SECONDS = 30
POLL_SECONDS = 0.5


def wait_for(condition: Callable[[], bool], what: str, *, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out after {timeout:.0f}s waiting for {what}")
        time.sleep(POLL_SECONDS)


def completed_checkpoints(root: Path) -> list[Path]:
    return sorted(path.parent for path in root.glob("*/chk-*/_metadata"))


def newest_checkpoint_number(root: Path) -> int:
    return max(
        (int(path.name.removeprefix("chk-")) for path in completed_checkpoints(root)), default=0
    )


def session_rss_mib(session_id: int) -> float:
    total_kib = 0
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            fields = stat[stat.rindex(")") + 2 :].split()
            if int(fields[3]) != session_id:
                continue
            for line in (entry / "status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    total_kib += int(line.split()[1])
        except (OSError, ValueError):
            continue
    return total_kib / 1024


@dataclass
class StreamJob:
    process: subprocess.Popen[bytes]
    log: Path

    @property
    def session(self) -> int:
        return self.process.pid

    def rss_mib(self) -> float:
        return session_rss_mib(self.session)

    def alive(self) -> bool:
        return self.process.poll() is None

    def kill(self) -> None:
        try:
            os.killpg(self.session, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.process.wait(timeout=STOP_GRACE_SECONDS)

    def stop(self) -> int:
        self.process.send_signal(signal.SIGTERM)
        try:
            code = self.process.wait(timeout=STOP_GRACE_SECONDS)
        finally:
            try:
                os.killpg(self.session, signal.SIGKILL)
            except ProcessLookupError:
                pass
        return code

    def output(self) -> str:
        return self.log.read_text(errors="replace")


def job_environment(
    *,
    stream_arn: str,
    stream_name: str,
    archive_bucket: str,
    domain_table: str,
    influx_bucket: str,
    checkpoint_dir: Path,
    scratch: Path,
    initial_position: str,
    retry_attempts: int = 3,
    enforcement: str = "",
) -> dict[str, str]:
    influx = influx_settings()
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("TELEMETRY_", "AWS_", "INFLUX", "DYNAMODB_", "SQS_", "BILLING_"))
    }
    environment.update(
        {
            "APP_ENV": "test",
            "ENVIRONMENT_NAME": ENVIRONMENT,
            "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": "local",
            "AWS_SECRET_ACCESS_KEY": "local",
            "AWS_EC2_METADATA_DISABLED": "true",
            "DYNAMODB_ENDPOINT_URL": dynamodb_client().meta.endpoint_url,
            "DYNAMODB_DOMAIN_TABLE": domain_table,
            "KINESIS_ENDPOINT_URL": kinesis_client().meta.endpoint_url,
            "S3_ENDPOINT_URL": s3_client().meta.endpoint_url,
            "TELEMETRY_STREAM_CONNECTOR_JAR": os.environ["TELEMETRY_STREAM_CONNECTOR_JAR"],
            "TELEMETRY_STREAM_ARN": stream_arn,
            "TELEMETRY_STREAM_NAME": stream_name,
            "TELEMETRY_ARCHIVE_BUCKET": archive_bucket,
            "TELEMETRY_STREAM_INITIAL_POSITION": initial_position,
            "TELEMETRY_STREAM_CHECKPOINT_DIR": str(checkpoint_dir),
            "TELEMETRY_STREAM_CHECKPOINT_INTERVAL_SECONDS": str(CHECKPOINT_INTERVAL_SECONDS),
            "TELEMETRY_STREAM_EMPTY_FETCH_INTERVAL_MS": "1000",
            "TELEMETRY_STREAM_STATUS_POLL_SECONDS": "2",
            "TELEMETRY_INGEST_RETRY_BASE_SECONDS": "1",
            "TELEMETRY_INGEST_RETRY_CAP_SECONDS": "2",
            "TELEMETRY_INGEST_RETRY_ATTEMPTS": str(retry_attempts),
            "BILLING_ENFORCEMENT": enforcement,
            "INFLUXDB_URL": influx.url,
            "INFLUXDB_TOKEN": influx.token,
            "INFLUXDB_ORG": influx.org,
            "INFLUXDB_BUCKET_RAW": influx_bucket,
            "JVM_ARGS": JVM_ARGS,
            "TMPDIR": str(scratch),
        }
    )
    return environment


def start_job(environment: dict[str, str], log: Path) -> StreamJob:
    handle = log.open("ab")
    process = subprocess.Popen(
        [sys.executable, "-m", "limnopulse_stream"],
        env=environment,
        stdout=handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    handle.close()
    return StreamJob(process=process, log=log)
