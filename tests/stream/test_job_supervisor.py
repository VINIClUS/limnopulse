from __future__ import annotations

import json
import logging
import threading
from pathlib import Path
from typing import Any

import pytest

from limnopulse_stream.settings import StreamSettings

JobStatus = pytest.importorskip("pyflink.common").JobStatus
job = pytest.importorskip("limnopulse_stream.job")

SECRET = "SENTINEL-stream-setting-must-not-leak"


class _Done:
    def __init__(self, value: Any = None) -> None:
        self.value = value

    def result(self) -> Any:
        return self.value


class FakeClient:
    def __init__(self, *statuses: Any) -> None:
        self.statuses = list(statuses)
        self.cancelled = 0

    def get_job_status(self) -> _Done:
        status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        return _Done(status)

    def cancel(self) -> _Done:
        self.cancelled += 1
        return _Done()


@pytest.fixture
def stamp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "liveness"
    monkeypatch.setattr(job, "liveness_path", lambda: path)
    return path


def fast_settings(tmp_path: Path) -> StreamSettings:
    return StreamSettings(
        _env_file=None,
        telemetry_stream_checkpoint_dir=tmp_path / "checkpoints",
        telemetry_stream_status_poll_seconds=1,
        telemetry_stream_stall_after_seconds=30,
    )


@pytest.mark.parametrize("status", [JobStatus.FAILED, JobStatus.CANCELED, JobStatus.FINISHED])
def test_a_job_that_ends_on_its_own_exits_1_without_cancelling(
    tmp_path: Path, stamp: Path, status: Any
) -> None:
    client = FakeClient(status)

    code = job.supervise(client, fast_settings(tmp_path), "a" * 32, threading.Event())

    assert code == job.EXIT_FAILURE
    assert client.cancelled == 0
    assert not stamp.exists()


def test_a_stop_request_cancels_the_running_job_and_exits_0(tmp_path: Path, stamp: Path) -> None:
    client = FakeClient(JobStatus.RUNNING)
    stop = threading.Event()
    timer = threading.Timer(1.5, stop.set)
    timer.start()

    try:
        code = job.supervise(client, fast_settings(tmp_path), "a" * 32, stop)
    finally:
        timer.cancel()

    assert code == job.EXIT_STOPPED
    assert client.cancelled == 1
    assert json.loads(stamp.read_text())["stall_after_seconds"] == 30


def test_a_stop_requested_before_the_first_poll_still_cancels(tmp_path: Path, stamp: Path) -> None:
    client = FakeClient(JobStatus.RUNNING)
    stop = threading.Event()
    stop.set()

    assert job.supervise(client, fast_settings(tmp_path), "a" * 32, stop) == job.EXIT_STOPPED
    assert client.cancelled == 1
    assert not stamp.exists()


def test_a_job_that_is_not_running_yet_is_not_marked_alive(tmp_path: Path, stamp: Path) -> None:
    client = FakeClient(JobStatus.RESTARTING)
    stop = threading.Event()
    timer = threading.Timer(1.5, stop.set)
    timer.start()

    try:
        job.supervise(client, fast_settings(tmp_path), "a" * 32, stop)
    finally:
        timer.cancel()

    assert not stamp.exists()


@pytest.mark.parametrize(
    "environment",
    [
        {"TELEMETRY_STREAM_ARN": SECRET},
        {"TELEMETRY_STREAM_ARN": ""},
        {
            "TELEMETRY_STREAM_ARN": "arn:aws:kinesis:us-east-1:000000000000:stream/s",
            "TELEMETRY_STREAM_STATUS_POLL_SECONDS": "60",
            "TELEMETRY_STREAM_STALL_AFTER_SECONDS": SECRET,
        },
        {
            "TELEMETRY_STREAM_ARN": "arn:aws:kinesis:us-east-1:000000000000:stream/s",
            "BILLING_ENFORCEMENT": SECRET,
        },
    ],
    ids=["malformed-arn", "no-arn", "malformed-stall", "unknown-enforcement"],
)
def test_invalid_settings_exit_78_before_submitting_and_echo_no_value(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    environment: dict[str, str],
) -> None:
    monkeypatch.chdir(tmp_path)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    def refuse(settings: StreamSettings) -> Any:
        raise AssertionError("the job must not be built")

    monkeypatch.setattr(job, "build_environment", refuse)

    with caplog.at_level(logging.INFO):
        code = job.main()

    assert code == job.EXIT_CONFIG
    assert SECRET not in caplog.text
    refused = [name for name, value in environment.items() if value == SECRET]
    assert all(name in caplog.text for name in refused)
