from __future__ import annotations

import os
import re
import stat
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
INFLUX_IMAGE = (
    "influxdb:2.7.11@sha256:d92a10e9e75aff18eca38ff3a8f0b4a800706a5dd44d1b0ece264af04458525b"
)
ELASTICMQ_IMAGE = (
    "softwaremill/elasticmq-native:1.6.16"
    "@sha256:8383f29ad746c12981ca2128f689a4b4a93815235f1a7851d2f165316503d132"
)
DYNAMODB_LOCAL_IMAGE = (
    "amazon/dynamodb-local:3.3.2"
    "@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86"
)
KINESIS_MOCK_IMAGE = (
    "ghcr.io/etspaceman/kinesis-mock:0.4.13"
    "@sha256:244b8b16b63a8d387c5aeb2b7cb7371d98dd42056c3c65b16f4417642bc34132"
)
MOTO_IMAGE = (
    "motoserver/moto:5.2.7@sha256:9d6a02f85c40484818cece7a5f54cb27ca4a5eabcfe395c8da1462dcd4997219"
)
FLINK_CONNECTOR_SHA256 = "204d13acc347dd70a385d2b0e384d7a2cdb3d7731ce31bfea5bd5f9b7466e515"
SETUP_JAVA = "actions/setup-java@d1374f8ac74474200d16ef8ecee22c7ae7a51880"
ELASTICMQ_JAR_SHA256 = "30a81f56a40b670fafc3f32b0f09f3baf59ad2645edaf17bc2e79170c75479f2"
DYNAMODB_LOCAL_SHA256 = "7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b"
REDIS_IMAGE = (
    "redis:7.4.12-alpine@sha256:8da19c7399dca900c6822a1cf30f9d2285585e2c4b457ff4095b0f4500054d3f"
)
WIREMOCK_IMAGE = (
    "wiremock/wiremock:3.13.1-alpine"
    "@sha256:59b04800ed8099194243f3dd1da728fd498df3ea9692a126de3ef9bf1c4aa9a2"
)
INFLUX_BACKED_JOBS = ("influx", "ingestion")
NOTIFICATIONS_RECIPE = [
    "uv sync --locked --extra dev",
    "RUN_NOTIFICATION_INTEGRATION=1 uv run --locked --no-sync python -m pytest -q "
    "tests/integration/test_notifications_local.py",
]
QUALITY_TARGETS = ("lint", "typecheck", "go-lint", "tla", "formal", "deadcode", "deps")
AGGREGATED_QUALITY_RECIPES = {
    "lint": ["uv sync --locked --extra dev", "uv run --locked --no-sync ruff check"],
    "formal": [
        "scripts/dev/tlc.sh formal/tla",
        "uv sync --locked --extra dev",
        "uv run --locked --no-sync python -m pytest -q tests/formal",
    ],
}
INGESTION_RECIPE = [
    "uv sync --locked --extra dev",
    "RUN_INGESTION_INTEGRATION=1 RUN_INFLUX_INTEGRATION=1 uv run --locked --no-sync python -m "
    "pytest -q tests/ingestion",
]
STREAM_RECIPE = [
    "uv lock --check --project packages/stream",
    "uv sync --locked --project packages/stream --extra dev",
    'jar="$(scripts/dev/fetch_flink_connector.sh)" && TELEMETRY_STREAM_CONNECTOR_JAR="$jar" '
    "RUN_STREAM_INTEGRATION=1 RUN_INGESTION_INTEGRATION=1 RUN_INFLUX_INTEGRATION=1 "
    "uv run --locked --no-sync --project packages/stream python -m pytest -q "
    "--confcutdir=tests/stream tests/stream",
]


def _workflow() -> tuple[str, dict[str, Any]]:
    text = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")
    return text, yaml.load(text, Loader=yaml.BaseLoader)


def _strings(node: Any) -> list[str]:
    if isinstance(node, dict):
        return [s for key, value in node.items() for s in (key, *_strings(value))]
    if isinstance(node, list):
        return [s for item in node for s in _strings(item)]
    return [node] if isinstance(node, str) else []


def test_verify_workflow_is_read_only_and_credential_free() -> None:
    text = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")

    assert "pull_request:" in text
    assert "branches: [main]" in text
    assert "contents: read" in text
    assert 'AWS_EC2_METADATA_DISABLED: "true"' in text

    lowered = text.lower()
    for forbidden in (
        "secrets.",
        "aws_access_key_id",
        "aws_secret_access_key",
        "tofu plan",
        "tofu apply",
        "docker compose up",
    ):
        assert forbidden not in lowered

    action_refs = re.findall(r"^\s*-\s+uses:\s+(\S+)", text, flags=re.MULTILINE)
    assert action_refs
    assert all(re.fullmatch(r"[^@\s]+@[0-9a-f]{40}", ref) for ref in action_refs)
    assert {ref.partition("@")[0] for ref in action_refs} == {
        "actions/cache",
        "actions/checkout",
        "actions/setup-java",
        "actions/setup-node",
        "actions/setup-go",
        "actions/setup-python",
        "astral-sh/setup-uv",
    }

    pins: dict[str, set[str]] = {}
    for ref in action_refs:
        name, _, sha = ref.partition("@")
        pins.setdefault(name, set()).add(sha)
    assert all(len(shas) == 1 for shas in pins.values()), pins

    workflow = yaml.load(text, Loader=yaml.BaseLoader)
    assert set(workflow["jobs"]) == {
        "python",
        "go",
        "compose",
        "frontend",
        "influx",
        "ingestion",
        "notifications",
        "lint",
        "typecheck",
        "go-lint",
        "formal",
        "deadcode",
        "deps",
    }
    expected_jobs = {
        "python": (
            ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv", "actions/cache"],
            "verify-python",
        ),
        "go": (["actions/checkout", "actions/setup-go"], "verify-go"),
        "compose": (["actions/checkout"], "verify-compose"),
        "influx": (
            [
                "actions/checkout",
                "actions/setup-python",
                "astral-sh/setup-uv",
                "actions/setup-go",
            ],
            "verify-influx",
        ),
        "ingestion": (
            [
                "actions/checkout",
                "actions/setup-python",
                "astral-sh/setup-uv",
                "actions/setup-java",
                "actions/cache",
            ],
            "verify-ingestion",
        ),
        "lint": (["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"], "lint"),
        "typecheck": (
            ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"],
            "typecheck",
        ),
        "go-lint": (["actions/checkout", "actions/setup-go"], "go-lint"),
        "deadcode": (
            [
                "actions/checkout",
                "actions/setup-python",
                "astral-sh/setup-uv",
                "actions/setup-go",
            ],
            "deadcode",
        ),
        "deps": (
            [
                "actions/checkout",
                "actions/setup-python",
                "astral-sh/setup-uv",
                "actions/setup-go",
            ],
            "deps",
        ),
        "formal": (
            [
                "actions/checkout",
                "actions/setup-java",
                "actions/cache",
                "actions/setup-python",
                "astral-sh/setup-uv",
            ],
            "formal",
        ),
    }
    for job_name, (expected_actions, target) in expected_jobs.items():
        steps = workflow["jobs"][job_name]["steps"]
        actions = [step["uses"].partition("@")[0] for step in steps if "uses" in step]
        runs = [step["run"] for step in steps if "run" in step]
        if job_name in INFLUX_BACKED_JOBS:
            # Setup order is not locked for the service-backed jobs; the action set is.
            assert sorted(actions) == sorted(expected_actions)
        else:
            assert actions == expected_actions
        assert runs == (
            ["make verify-ingestion", "make verify-stream"]
            if job_name == "ingestion"
            else [f"make {target}"]
        )

    frontend_steps = workflow["jobs"]["frontend"]["steps"]
    frontend_actions = [step["uses"].partition("@")[0] for step in frontend_steps if "uses" in step]
    frontend_runs = [step["run"] for step in frontend_steps if "run" in step]
    assert frontend_actions == ["actions/checkout", "actions/setup-node"]
    assert frontend_runs == [
        "npm ci",
        "npm test",
        "npm run typecheck",
        "npm run knip",
        "npm run build",
    ]

    assert [name for name, job in workflow["jobs"].items() if "services" in job] == [
        "influx",
        "ingestion",
        "notifications",
    ]


def test_influx_job_uses_a_throwaway_influxdb_service_with_the_harness_defaults() -> None:
    text = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")
    workflow = yaml.load(text, Loader=yaml.BaseLoader)
    job = workflow["jobs"]["influx"]

    services = list(job["services"].values())
    assert len(services) == 1
    service = services[0]
    # A digest-pinned true 2.7.11; the 2.7.11-alpine tag drifted to 2.7.12.
    assert service["image"] == (
        "influxdb:2.7.11@sha256:d92a10e9e75aff18eca38ff3a8f0b4a800706a5dd44d1b0ece264af04458525b"
    )
    assert service["ports"] in (["8086:8086"], ["127.0.0.1:8086:8086"])

    env = service["env"]
    assert env["DOCKER_INFLUXDB_INIT_MODE"] == "setup"
    assert env["DOCKER_INFLUXDB_INIT_ORG"] == "limnopulse"
    assert env["DOCKER_INFLUXDB_INIT_ADMIN_TOKEN"] == "local-dev-token"
    for required in (
        "DOCKER_INFLUXDB_INIT_USERNAME",
        "DOCKER_INFLUXDB_INIT_PASSWORD",
        "DOCKER_INFLUXDB_INIT_BUCKET",
    ):
        assert env[required]

    options = " ".join(service["options"].split())
    assert '--health-cmd "influx ping"' in options

    # Readiness comes from the service health check; the job runs nothing else.
    assert [step["run"] for step in job["steps"] if "run" in step] == ["make verify-influx"]
    # The harness defaults already match the service; no job-level overrides.
    assert "env" not in job
    for step in job["steps"]:
        assert "env" not in step

    # The dev token and password exist only in the throwaway service containers: exactly once
    # in each Influx-backed job and nowhere else.
    assert_once_per_influx_backed_job(text, workflow, "local-dev-token")
    assert_once_per_influx_backed_job(text, workflow, env["DOCKER_INFLUXDB_INIT_PASSWORD"])


def assert_once_per_influx_backed_job(text: str, workflow: dict[str, Any], value: str) -> None:
    for name, job in workflow["jobs"].items():
        expected = 1 if name in INFLUX_BACKED_JOBS else 0
        assert sum(s.count(value) for s in _strings(job)) == expected, (name, value)
    assert text.count(value) == len(INFLUX_BACKED_JOBS), value


def test_ingestion_job_runs_the_gate_against_pinned_emulators_and_influxdb() -> None:
    text, workflow = _workflow()
    job = workflow["jobs"]["ingestion"]

    services = {service["image"]: service for service in job["services"].values()}
    assert set(services) == {
        ELASTICMQ_IMAGE,
        DYNAMODB_LOCAL_IMAGE,
        INFLUX_IMAGE,
        KINESIS_MOCK_IMAGE,
        MOTO_IMAGE,
    }
    assert len(job["services"]) == 5

    assert services[ELASTICMQ_IMAGE]["ports"] in (["9324:9324"], ["127.0.0.1:9324:9324"])
    assert services[KINESIS_MOCK_IMAGE]["ports"] in (["4568:4568"], ["127.0.0.1:4568:4568"])
    assert services[MOTO_IMAGE]["ports"] in (["5000:5000"], ["127.0.0.1:5000:5000"])
    for emulator in (KINESIS_MOCK_IMAGE, MOTO_IMAGE):
        assert "--health-cmd" in services[emulator]["options"]
    # DynamoDB Local listens on 8000 in the container; the harness default is 8001.
    assert services[DYNAMODB_LOCAL_IMAGE]["ports"] in (["8001:8000"], ["127.0.0.1:8001:8000"])

    # The InfluxDB service is the influx job's service: same digest, onboarding and health.
    influx = services[INFLUX_IMAGE]
    influx_job_service = next(iter(workflow["jobs"]["influx"]["services"].values()))
    assert influx["ports"] in (["8086:8086"], ["127.0.0.1:8086:8086"])
    assert influx["env"] == influx_job_service["env"]
    assert " ".join(influx["options"].split()) == " ".join(influx_job_service["options"].split())

    for service in services.values():
        image, _, digest = service["image"].partition("@")
        assert ":" in image and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        assert "credentials" not in service
        assert "volumes" not in service

    assert [step["run"] for step in job["steps"] if "run" in step] == [
        "make verify-ingestion",
        "make verify-stream",
    ]
    java = next(step for step in job["steps"] if step.get("uses", "").startswith(SETUP_JAVA))
    assert java["with"] == {"distribution": "temurin", "java-version": "21"}
    # The harness defaults (endpoints, dummy credentials) already match the services.
    assert "env" not in job
    for step in job["steps"]:
        assert "env" not in step
    for name in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token"):
        assert name not in text.lower()


def test_workspace_root_is_virtual_and_installs_every_member_package() -> None:
    root = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert "build-system" not in root
    assert root["project"]["name"] == "limnopulse"
    assert root["tool"]["uv"]["package"] is False
    assert root["tool"]["uv"]["workspace"] == {
        "members": ["packages/*"],
        "exclude": ["packages/stream"],
    }
    assert not (ROOT / "src").exists()

    members = {
        tomllib.loads(path.read_text(encoding="utf-8"))["project"]["name"]: path.parent
        for path in sorted((ROOT / "packages").glob("*/pyproject.toml"))
        if f"packages/{path.parent.name}" not in root["tool"]["uv"]["workspace"]["exclude"]
    }
    assert (ROOT / "packages/stream/uv.lock").is_file()
    assert (ROOT / "packages/stream/src/limnopulse_stream/job.py").is_file()
    assert members["limnopulse-api"] == ROOT / "packages/api"
    assert (ROOT / "packages/api/src/limnopulse_api/main.py").is_file()
    assert members["limnopulse-workers"] == ROOT / "packages/workers"
    assert (ROOT / "packages/workers/src/limnopulse_workers/telemetry_composition.py").is_file()
    assert not (ROOT / "packages/api/src/limnopulse_api/workers").exists()
    assert sorted(root["project"]["dependencies"]) == sorted(members)
    assert root["tool"]["uv"]["sources"] == {name: {"workspace": True} for name in members}


def test_makefile_exposes_safe_reproducible_targets() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    expected = {
        "verify-python": [
            "uv lock --check",
            "uv lock --check --project packages/stream",
            "uv sync --locked --extra dev",
            'jar="$(scripts/dev/fetch_flink_connector.sh)" && '
            'TELEMETRY_STREAM_CONNECTOR_JAR="$jar" '
            "uv run --locked --no-sync python -m pytest -q",
        ],
        "verify-go": ["go test -race ./..."],
        "verify-compose": ["docker compose config --quiet"],
    }
    influx_recipe = [
        "uv sync --locked --extra dev",
        "RUN_INFLUX_INTEGRATION=1 uv run --locked --no-sync python -m pytest -q tests/influx",
        "RUN_INFLUX_INTEGRATION=1 go test -race -count=1 -run 'TestInfluxIntegration' ./...",
    ]

    phony_match = re.search(r"^\.PHONY:\s+(.+)$", makefile, flags=re.MULTILINE)
    assert phony_match is not None
    assert set(phony_match.group(1).split()) == {
        "verify",
        "verify-influx",
        "verify-ingestion",
        "verify-stream",
        *expected,
        *QUALITY_TARGETS,
    }

    verify_rule = re.search(r"^verify:(.*)$", makefile, flags=re.MULTILINE)
    assert verify_rule is not None
    assert verify_rule.group(1).split() == [*expected, *AGGREGATED_QUALITY_RECIPES]

    for target, commands in {
        **expected,
        "verify-influx": influx_recipe,
        "verify-ingestion": INGESTION_RECIPE,
        "verify-stream": STREAM_RECIPE,
    }.items():
        result = subprocess.run(
            ["make", "--no-print-directory", "-n", "UV=uv", target],
            cwd=ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines() == commands

    aggregate = subprocess.run(
        ["make", "--no-print-directory", "-n", "UV=uv", "verify"],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert aggregate.returncode == 0, aggregate.stderr
    assert aggregate.stdout.splitlines() == [
        command
        for commands in (*expected.values(), *AGGREGATED_QUALITY_RECIPES.values())
        for command in commands
    ]

    lowered = makefile.lower()
    for forbidden in ("tofu plan", "tofu apply", "docker compose up", "local-dev-token"):
        assert forbidden not in lowered


def test_verification_docs_define_the_non_production_boundary() -> None:
    text = (ROOT / "docs/verification.md").read_text(encoding="utf-8")
    lowered = text.lower()

    for target in (
        "make verify-python",
        "make verify-go",
        "make verify-compose",
        "make verify",
    ):
        assert f"`{target}`" in text

    assert "tests/integration/test_notifications_local.py" in text
    assert "RUN_NOTIFICATION_INTEGRATION=1" in text
    assert "compose" in lowered and "parse" in lowered
    assert "does not start" in lowered
    assert "aws credentials" in lowered
    assert "sandbox" in lowered
    assert "production readiness" in lowered
    assert "later gate" in lowered


def test_verify_ingestion_help_text_says_to_start_the_local_runners_first() -> None:
    lines = (ROOT / "Makefile").read_text(encoding="utf-8").splitlines()
    target = lines.index(next(line for line in lines if line.startswith("verify-ingestion:")))
    comments: list[str] = []
    for line in reversed(lines[:target]):
        if not line.startswith("#"):
            break
        comments.insert(0, line)
    help_text = " ".join(comments)

    for runner in (
        "scripts/dev/run_local_kinesis.sh",
        "scripts/dev/run_local_s3.sh",
        "scripts/dev/run_local_dynamodb.sh",
        "scripts/dev/run_local_influxd.sh",
    ):
        assert runner in help_text
    assert "scripts/dev/run_local_elasticmq.sh" in help_text

    # Like verify-influx, the gate needs services and stays out of the aggregate target.
    verify_rule = re.search(r"^verify:(.*)$", "\n".join(lines), flags=re.MULTILINE)
    assert verify_rule is not None
    assert "verify-ingestion" not in verify_rule.group(1).split()


def test_verify_stream_help_text_names_its_environment_and_stays_out_of_the_aggregate() -> None:
    lines = (ROOT / "Makefile").read_text(encoding="utf-8").splitlines()
    target = lines.index(next(line for line in lines if line.startswith("verify-stream:")))
    comments: list[str] = []
    for line in reversed(lines[:target]):
        if not line.startswith("#"):
            break
        comments.insert(0, line)
    help_text = " ".join(comments)

    assert "packages/stream" in help_text and "Java" in help_text
    verify_rule = re.search(r"^verify:(.*)$", "\n".join(lines), flags=re.MULTILINE)
    assert verify_rule is not None
    assert "verify-stream" not in verify_rule.group(1).split()


def test_stream_emulator_runners_and_the_connector_fetch_pin_their_artifacts() -> None:
    kinesis = ROOT / "scripts/dev/run_local_kinesis.sh"
    s3 = ROOT / "scripts/dev/run_local_s3.sh"
    fetch = ROOT / "scripts/dev/fetch_flink_connector.sh"

    for script in (kinesis, s3, fetch):
        assert script.stat().st_mode & stat.S_IXUSR, f"{script.name} must be executable"
        text = script.read_text(encoding="utf-8")
        assert text.startswith("#!/usr/bin/env bash\n")
        assert "set -euo pipefail" in text
        assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0
    assert KINESIS_MOCK_IMAGE in kinesis.read_text(encoding="utf-8")
    assert "127.0.0.1:${PORT}:4568" in kinesis.read_text(encoding="utf-8")
    assert MOTO_IMAGE in s3.read_text(encoding="utf-8")
    assert "127.0.0.1:${PORT}:5000" in s3.read_text(encoding="utf-8")
    fetch_text = fetch.read_text(encoding="utf-8")
    assert FLINK_CONNECTOR_SHA256 in fetch_text and "sha256sum -c" in fetch_text
    assert "XDG_CACHE_HOME" in fetch_text
    assert "--retry-all-errors" in fetch_text
    dockerfile = (ROOT / "Dockerfile.telemetry-stream").read_text(encoding="utf-8")
    assert f"--checksum=sha256:{FLINK_CONNECTOR_SHA256}" in dockerfile


def test_local_ingestion_runners_pin_their_artifacts_and_bind_loopback() -> None:
    elasticmq = ROOT / "scripts/dev/run_local_elasticmq.sh"
    dynamodb = ROOT / "scripts/dev/run_local_dynamodb.sh"

    for script in (elasticmq, dynamodb):
        assert script.stat().st_mode & stat.S_IXUSR, f"{script.name} must be executable"
        text = script.read_text(encoding="utf-8")
        assert text.startswith("#!/usr/bin/env bash\n")
        assert "set -euo pipefail" in text
        assert "sha256sum -c" in text
        assert "XDG_CACHE_HOME" in text
        result = subprocess.run(["bash", "-n", str(script)], check=False, capture_output=True)
        assert result.returncode == 0, result.stderr

    elasticmq_text = elasticmq.read_text(encoding="utf-8")
    assert "elasticmq-server-1.6.16.jar" in elasticmq_text
    assert ELASTICMQ_JAR_SHA256 in elasticmq_text
    assert "${ELASTICMQ_PORT:-9324}" in elasticmq_text
    # Both the advertised queue URLs and the REST listener stay on loopback.
    # A block body may contain ${...} substitutions (for example the port) before the key.
    block = r"(?:[^{}]|\$\{[^}]*\})*?"
    assert re.search(rf'node-address\s*\{{{block}\bhost\s*=\s*"127\.0\.0\.1"', elasticmq_text)
    assert re.search(rf'rest-sqs\s*\{{{block}\bbind-hostname\s*=\s*"127\.0\.0\.1"', elasticmq_text)
    assert re.search(r"sqs-limits\s*=\s*strict", elasticmq_text)
    assert "ListQueues" in elasticmq_text
    # No pre-declared queues: each test creates and deletes its own.
    assert not re.search(r"^\s*queues\s*\{", elasticmq_text, flags=re.MULTILINE)

    dynamodb_text = dynamodb.read_text(encoding="utf-8")
    assert "v2.x/dynamodb_local_latest.tar.gz" in dynamodb_text
    assert DYNAMODB_LOCAL_SHA256 in dynamodb_text
    assert "-inMemory" in dynamodb_text
    assert "${DYNAMODB_LOCAL_PORT:-8001}" in dynamodb_text
    # The download URL is mutable: a checksum mismatch must tell the operator to re-pin.
    assert "re-pin" in dynamodb_text.lower()


def _run_ingestion_suite(
    *, set_flags: dict[str, str], extra_args: tuple[str, ...] = ()
) -> tuple[int, str]:
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in {"RUN_INGESTION_INTEGRATION", "RUN_INFLUX_INTEGRATION"}
    }
    env.update(set_flags)
    # Unreachable endpoints: a test that did not skip would fail instead of passing silently.
    env.update(
        INGESTION_SQS_URL="http://127.0.0.1:9",
        INGESTION_DYNAMODB_URL="http://127.0.0.1:9",
        INGESTION_KINESIS_URL="http://127.0.0.1:9",
        INGESTION_S3_URL="http://127.0.0.1:9",
        INFLUX_INTEGRATION_URL="http://127.0.0.1:9",
    )
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-rs",
            "-p",
            "no:cacheprovider",
            "tests/ingestion",
            *extra_args,
        ],
        cwd=ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=300,
    )
    return result.returncode, result.stdout + result.stderr


# The ingestion flag alone gates tests/ingestion: the Influx flag does not open it.
@pytest.mark.parametrize("set_flags", [{}, {"RUN_INFLUX_INTEGRATION": "1"}])
def test_ingestion_tests_skip_cleanly_without_the_integration_flag(
    set_flags: dict[str, str],
) -> None:
    returncode, output = _run_ingestion_suite(set_flags=set_flags)

    assert returncode == 0, output
    summary = output.strip().splitlines()[-1]
    assert re.fullmatch(r"\d+ skipped(, \d+ warnings?)? in [\d.]+s( \([^)]*\))?", summary), summary
    assert int(summary.split()[0]) >= 10
    assert "RUN_INGESTION_INTEGRATION=1" in output


def test_ingestion_tests_fail_instead_of_skipping_under_the_integration_flag() -> None:
    # Without RUN_INFLUX_INTEGRATION the reused influx_bucket fixture skips; under
    # RUN_INGESTION_INTEGRATION=1 that skip must fail the run, never pass it silently.
    returncode, output = _run_ingestion_suite(
        set_flags={"RUN_INGESTION_INTEGRATION": "1"},
        extra_args=("-k", "test_proxy_down_makes_influx_writes_retryable"),
    )

    assert returncode != 0, output
    summary = output.strip().splitlines()[-1]
    # A setup-time skip turned into a failure is reported as an error; either is acceptable.
    assert re.search(r"\b1 (failed|error)\b", summary), output
    assert "skipped" not in summary
    assert "must not skip under RUN_INGESTION_INTEGRATION=1" in output
    assert "RUN_INFLUX_INTEGRATION" in output


def test_verification_docs_document_the_ingestion_gate() -> None:
    text = (ROOT / "docs/verification.md").read_text(encoding="utf-8")

    for required in (
        "`make verify-ingestion`",
        "scripts/dev/run_local_elasticmq.sh",
        "scripts/dev/run_local_dynamodb.sh",
        "scripts/dev/run_local_influxd.sh",
        "tests/support/ingestion_harness.py",
        "RUN_INGESTION_INTEGRATION=1",
        "RUN_INFLUX_INTEGRATION=1",
        "INGESTION_SQS_URL",
        "INGESTION_DYNAMODB_URL",
        "INGESTION_KINESIS_URL",
        "INGESTION_S3_URL",
        "ELASTICMQ_PORT",
        "DYNAMODB_LOCAL_PORT",
        "`make verify-stream`",
        "scripts/dev/run_local_kinesis.sh",
        "scripts/dev/run_local_s3.sh",
        "scripts/dev/fetch_flink_connector.sh",
        "RUN_STREAM_INTEGRATION=1",
        ELASTICMQ_JAR_SHA256,
        DYNAMODB_LOCAL_SHA256,
        FLINK_CONNECTOR_SHA256,
        ELASTICMQ_IMAGE,
        DYNAMODB_LOCAL_IMAGE,
        KINESIS_MOCK_IMAGE,
        MOTO_IMAGE,
        "8001:8000",
        "ToggleableTcpProxy",
    ):
        assert required in text, required

    assert "## Ingestion integration gate" in text
    section = text.split("## Ingestion integration gate", 1)[1].split("\n## ", 1)[0]
    assert "not part of `make verify`" in section
    assert "ttl" in section.lower()


def test_notifications_job_drains_the_role_executables_against_pinned_emulators() -> None:
    text, workflow = _workflow()
    job = workflow["jobs"]["notifications"]

    services = {service["image"]: service for service in job["services"].values()}
    assert set(services) == {ELASTICMQ_IMAGE, DYNAMODB_LOCAL_IMAGE, REDIS_IMAGE, WIREMOCK_IMAGE}
    assert len(job["services"]) == 4
    assert services[ELASTICMQ_IMAGE]["ports"] in (["9324:9324"], ["127.0.0.1:9324:9324"])
    assert services[DYNAMODB_LOCAL_IMAGE]["ports"] in (["8001:8000"], ["127.0.0.1:8001:8000"])
    assert services[REDIS_IMAGE]["ports"] in (["6379:6379"], ["127.0.0.1:6379:6379"])
    # WireMock listens on 8080 in the container; the harness's Telegram fake is 8089.
    assert services[WIREMOCK_IMAGE]["ports"] in (["8089:8080"], ["127.0.0.1:8089:8080"])
    for service in services.values():
        image, _, digest = service["image"].partition("@")
        assert ":" in image and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        assert "credentials" not in service
        assert "volumes" not in service
        assert "env" not in service

    steps = job["steps"]
    actions = sorted(step["uses"].partition("@")[0] for step in steps if "uses" in step)
    assert actions == sorted(
        ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv", "actions/setup-go"]
    )
    assert [step["run"] for step in steps if "run" in step] == NOTIFICATIONS_RECIPE
    # The harness sets its own dummy credentials and strips any systemd supervision variables.
    assert "env" not in job
    for step in steps:
        assert "env" not in step
    for name in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token"):
        assert name not in text.lower()


def test_every_connector_jar_cache_is_keyed_by_the_pinned_sha256() -> None:
    keys = []
    for name in ("verify.yml", "sonar.yml"):
        workflow = yaml.safe_load((ROOT / ".github/workflows" / name).read_text(encoding="utf-8"))
        for job in workflow["jobs"].values():
            for step in job.get("steps", []):
                if step.get("with", {}).get("path") == "~/.cache/limnopulse/flink":
                    keys.append(step["with"]["key"])
    assert len(keys) == 3
    assert set(keys) == {f"flink-connector-{FLINK_CONNECTOR_SHA256}"}
