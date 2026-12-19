"""ADR-020 S3: local runs build and run the worker executables directly against the
emulators (`scripts/dev/run_worker.sh`); Compose runs no Go worker."""

from __future__ import annotations

import os
import stat
import subprocess
import sys

import pytest
import yaml

from limnopulse_stream.settings import StreamSettings
from limnopulse_workers.settings import WorkerSettings
from tests.support.local_workers import LOCAL_ENV_DIR, ROOT, RUN_WORKER, local_env
from tests.support.worker_roles import load_roles, roles_by_name

# worker-monitor reads the Kubernetes API and publishes to CloudWatch; it has nothing to do locally.
LOCAL_ROLES = (
    "alert-evaluator",
    "notification-relay",
    "email-worker",
    "ses-feedback-worker",
    "telegram-worker",
    "limnopulse-admin",
)
SUPERVISION = (
    "NOTIFY_SOCKET",
    "WATCHDOG_USEC",
    "WATCHDOG_PID",
    "CREDENTIALS_DIRECTORY",
    "LIMNOPULSE_SUPERVISOR",
)
PYTHON_LOCAL_ROLES = ("telemetry-stream",)
CONNECTOR_JAR = "/opt/connector/flink-sql-connector-aws-kinesis-streams.jar"
COMPOSE_HOSTS = (
    "dynamodb-local",
    "elasticmq",
    "influxdb",
    "redis:",
    "telegram-bot-api-fake",
    "kinesis-mock",
    "s3-emulator",
)
AWS_SDK_VARIABLES = {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED"}


def test_compose_runs_no_go_worker():
    services = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))["services"]
    go_roles = {role["name"] for role in load_roles()["roles"] if role["lifecycle"] != "python"}
    for name, service in services.items():
        assert name not in go_roles, name
        assert "notifications" not in str(service.get("build", "")), name
        assert service.get("command") not in (["run"], ["relay"], ["worker"]), name


def test_each_local_role_has_local_settings_on_the_emulator_host_ports():
    assert sorted(path.stem for path in LOCAL_ENV_DIR.iterdir()) == sorted(
        LOCAL_ROLES + PYTHON_LOCAL_ROLES
    )
    roles = load_roles()["roles"]
    go_roles = {role["name"] for role in roles if role["lifecycle"] != "python"}
    compose_roles = {role["name"] for role in roles if role["lifecycle"] == "python"}
    assert set(LOCAL_ROLES) <= go_roles
    assert set(PYTHON_LOCAL_ROLES) <= compose_roles
    for role in LOCAL_ROLES + PYTHON_LOCAL_ROLES:
        values = local_env(role)
        assert not set(values) & set(SUPERVISION), role
        assert values["AWS_EC2_METADATA_DISABLED"] == "true", role
        assert values.get("APP_ENV", "local") == "local", role
        for key, value in values.items():
            assert not any(host in value for host in COMPOSE_HOSTS), (role, key)
            if key.endswith("_URL") and value.startswith("http"):
                assert value.startswith(("http://127.0.0.1:", "http://localhost:")), (role, key)


def _fake_go(tmp_path):
    record = tmp_path / "go-call"
    go = tmp_path / "go"
    go.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "args = sys.argv[1:]\n"
        f"open({str(record)!r}, 'w').write(os.getcwd() + '\\n' + '\\n'.join(args))\n"
        "out = args[args.index('-o') + 1]\n"
        "with open(out, 'w') as binary:\n"
        '    binary.write(\'#!/bin/sh\\nprintf "%s\\\\n" "$@"; env | sort\\n\')\n'
        "os.chmod(out, 0o755)\n"
    )
    go.chmod(0o755)
    return go, record


def _run(tmp_path, *args, **env):
    go, record = _fake_go(tmp_path)
    environment = {
        key: value
        for key, value in os.environ.items()
        if key not in SUPERVISION and not key.startswith(("SQS_", "AWS_", "DYNAMODB_"))
    }
    environment.update(GO=str(go), XDG_CACHE_HOME=str(tmp_path / "cache"), **env)
    result = subprocess.run(
        ["bash", str(RUN_WORKER), *args],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    return result, record


def test_run_worker_builds_the_role_and_runs_it_with_the_local_settings(tmp_path):
    result, record = _run(
        tmp_path,
        "email-worker",
        "--receive-wait=0s",
        NOTIFY_SOCKET="/run/systemd/notify",
        CREDENTIALS_DIRECTORY="/run/credentials/x",
        LIMNOPULSE_SUPERVISOR="kubernetes",
        SQS_NOTIFICATION_JOBS_URL="http://127.0.0.1:9324/000000000000/other-jobs",
    )
    assert result.returncode == 0, result.stderr
    cwd, *build = record.read_text().splitlines()
    binary = tmp_path / "cache/limnopulse/workers/bin/email-worker"
    assert cwd == str(ROOT)
    assert build == ["build", "-trimpath", "-o", str(binary), "./cmd/email-worker"]
    lines = result.stdout.splitlines()
    assert lines[0] == "--receive-wait=0s"
    environment = dict(line.split("=", 1) for line in lines[1:] if "=" in line)
    for key in SUPERVISION:
        assert key not in environment, key
    # The caller's value wins over the local setting; the rest come from the file.
    assert environment["SQS_NOTIFICATION_JOBS_URL"].endswith("/other-jobs")
    for key, value in local_env("email-worker").items():
        if key != "SQS_NOTIFICATION_JOBS_URL":
            assert environment[key] == value, key


@pytest.mark.parametrize("role", ["worker-monitor", "notifications", "../email-worker", ""])
def test_run_worker_refuses_a_role_without_local_settings(tmp_path, role):
    result, record = _run(tmp_path, role)
    assert result.returncode == 2
    assert "run_worker:" in result.stderr
    assert not record.exists()


def test_run_worker_is_an_executable_bash_script():
    assert RUN_WORKER.stat().st_mode & stat.S_IXUSR
    text = RUN_WORKER.read_text(encoding="utf-8")
    assert text.startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in text
    assert subprocess.run(["bash", "-n", str(RUN_WORKER)], check=False).returncode == 0


@pytest.mark.parametrize("role", PYTHON_LOCAL_ROLES)
def test_a_python_role_runs_its_roles_yaml_module_with_worker_and_stream_settings_only(role):
    entrypoint = roles_by_name(load_roles())[role]["entrypoint"]
    values = local_env(role)
    fields = {name.lower() for name in values} - {name.lower() for name in AWS_SDK_VARIABLES}

    assert entrypoint == f"python -m limnopulse_{role.removeprefix('telemetry-')}"
    assert fields <= set(WorkerSettings.model_fields) | set(StreamSettings.model_fields)
    worker_fields = fields & set(WorkerSettings.model_fields)
    settings = WorkerSettings(
        _env_file=None, **{name: values[name.upper()] for name in worker_fields}
    )
    stream = StreamSettings(
        _env_file=None,
        **{name: values[name.upper()] for name in fields & set(StreamSettings.model_fields)},
    )
    assert settings.app_env == "local"
    assert settings.kinesis_endpoint_url == "http://127.0.0.1:4568"
    assert settings.s3_endpoint_url == "http://127.0.0.1:5000"
    assert settings.telemetry_archive_bucket == "limnopulse-local-telemetry-archive"
    assert stream.telemetry_stream_arn.endswith(f":stream/{settings.telemetry_stream_name}")


def _fake_uv(tmp_path):
    record = tmp_path / "uv-call"
    uv = tmp_path / "uv"
    uv.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        f"open({str(record)!r}, 'w').write(os.getcwd() + '\\n' + '\\n'.join(sys.argv[1:]))\n"
        "print('\\n'.join(f'{key}={value}' for key, value in sorted(os.environ.items())))\n"
    )
    uv.chmod(0o755)
    return uv, record


def test_run_worker_runs_the_python_role_through_uv_with_the_local_settings(tmp_path):
    uv, uv_record = _fake_uv(tmp_path)
    result, go_record = _run(
        tmp_path,
        "telemetry-stream",
        "healthcheck",
        UV=str(uv),
        NOTIFY_SOCKET="/run/systemd/notify",
        CREDENTIALS_DIRECTORY="/run/credentials/x",
        TELEMETRY_STREAM_CONNECTOR_JAR=CONNECTOR_JAR,
        TELEMETRY_ARCHIVE_BUCKET="other-archive",
    )

    assert result.returncode == 0, result.stderr
    assert not go_record.exists()
    _, *argv = uv_record.read_text().splitlines()
    assert argv == [
        "run",
        "--locked",
        "--no-sync",
        "--project",
        str(ROOT / "packages/stream"),
        "python",
        "-m",
        "limnopulse_stream",
        "healthcheck",
    ]
    environment = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    for key in SUPERVISION:
        assert key not in environment, key
    assert environment["TELEMETRY_ARCHIVE_BUCKET"] == "other-archive"
    assert environment["TELEMETRY_STREAM_CONNECTOR_JAR"] == CONNECTOR_JAR
    assert environment["TELEMETRY_STREAM_CHECKPOINT_DIR"].endswith("/limnopulse/checkpoints")
    for key, value in local_env("telemetry-stream").items():
        if key != "TELEMETRY_ARCHIVE_BUCKET":
            assert environment[key] == value, key
