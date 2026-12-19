from __future__ import annotations

import importlib.util
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.support.influx_harness import influx_bucket  # noqa: F401
from tests.support.ingestion_harness import (  # noqa: F401
    ensure_services_ready,
    ingestion_bucket,
    ingestion_stream,
    ingestion_tables,
)

RUN_ENV = "RUN_STREAM_INTEGRATION"
INFLUX_ENV = "RUN_INFLUX_INTEGRATION"
INGESTION_ENV = "RUN_INGESTION_INTEGRATION"
JAR_ENV = "TELEMETRY_STREAM_CONNECTOR_JAR"
MINIMUM_JAVA = 17
_HERE = Path(__file__).resolve().parent


def _in_this_directory(item: pytest.Item) -> bool:
    return _HERE in Path(item.path).resolve().parents


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get(RUN_ENV) == "1":
        return
    skip = pytest.mark.skip(reason=f"set {RUN_ENV}=1 to run tests/stream")
    for item in items:
        if _in_this_directory(item):
            item.add_marker(skip)


def java_major() -> int | None:
    java = shutil.which("java")
    if java is None:
        return None
    banner = subprocess.run(
        [java, "-version"], capture_output=True, text=True, check=False, timeout=30
    ).stderr
    match = re.search(r'version "(\d+)', banner)
    return int(match.group(1)) if match else None


def missing_prerequisites() -> list[str]:
    missing: list[str] = []
    for variable in (INFLUX_ENV, INGESTION_ENV):
        if os.environ.get(variable) != "1":
            missing.append(f"{variable}=1")
    if importlib.util.find_spec("pyflink") is None:
        missing.append("pyflink (run under the packages/stream environment)")
    major = java_major()
    if major is None or major < MINIMUM_JAVA:
        missing.append(f"java {MINIMUM_JAVA} or newer on PATH (found {major})")
    jar = os.environ.get(JAR_ENV)
    if not jar or not Path(jar).is_file():
        missing.append(f"{JAR_ENV} naming the connector jar (scripts/dev/fetch_flink_connector.sh)")
    return missing


@pytest.fixture(scope="session", autouse=True)
def stream_prerequisites() -> None:
    if os.environ.get(RUN_ENV) != "1":
        return
    missing = missing_prerequisites()
    if missing:
        pytest.fail(f"{RUN_ENV}=1 but the prerequisites are missing: {'; '.join(missing)}")
    ensure_services_ready()


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]):
    report = yield
    if report.skipped and os.environ.get(RUN_ENV) == "1" and _in_this_directory(item):
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else report.longrepr
        report.outcome = "failed"
        report.longrepr = f"tests/stream must not skip under {RUN_ENV}=1: {reason}"
    return report
