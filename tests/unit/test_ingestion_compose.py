"""Compose and configuration: the profile-gated telemetry stream job and its emulators in the
local compose file, and the telemetry stream entries of the env example."""

import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from limnopulse_api.core.config import Settings
from limnopulse_stream.settings import StreamSettings
from limnopulse_workers.billing import BillingWorkerSettings
from limnopulse_workers.settings import WorkerSettings

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "compose.yaml"
ENV_EXAMPLE = ROOT / ".env.example"
WORKER = "telemetry-stream"
PROVISIONING_WORKER = "aws-iot-provisioning-worker"
BILLING_WORKER = "billing-worker"
PROFILE = "ingestion"
RUNBOOK_LINK = "docs/runbooks/telemetry-ingest.md"
REMOVED_FLAG = "INGEST_V2_ENABLED"
REMOVED_WRITE_SWITCHES = frozenset(
    {"TELEMETRY_V2_WRITE_ENABLED", "TELEMETRY_LEGACY_DUAL_WRITE_ENABLED"}
)
ENTRYPOINT = ["tini", "-s", "--", "python", "-m", "limnopulse_stream"]
WORKER_DOCKERFILE = "Dockerfile.telemetry-stream"
STREAM_EMULATORS = ("kinesis-mock", "s3-emulator", "s3-emulator-bucket")
STREAM_ONLY_SETTINGS = frozenset(
    {
        "TELEMETRY_STREAM_ARN",
        "TELEMETRY_STREAM_INITIAL_POSITION",
        "TELEMETRY_STREAM_CHECKPOINT_DIR",
        "TELEMETRY_STREAM_CONNECTOR_JAR",
        "JVM_ARGS",
    }
)
AWS_SDK_VARIABLES = frozenset(
    {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED"}
)
API_ONLY_SETTINGS = frozenset({"AUTH_MODE", "DYNAMODB_AUDIT_TABLE"})
WORKER_PLACEHOLDERS = (
    "TELEMETRY_INGEST_AWS_ACCESS_KEY_ID",
    "TELEMETRY_INGEST_AWS_SECRET_ACCESS_KEY",
    "TELEMETRY_INGEST_INFLUXDB_TOKEN",
)
LOCAL_SERVICES_BESIDES_THE_WORKER = {
    "redis",
    "dynamodb-local",
    "elasticmq",
    "influxdb",
    "novu-fake",
}
# env name -> WorkerSettings field for every telemetry stream setting the env example documents.
P3_SETTINGS = {
    "TELEMETRY_STREAM_NAME": "telemetry_stream_name",
    "TELEMETRY_ARCHIVE_BUCKET": "telemetry_archive_bucket",
    "TELEMETRY_ARCHIVE_PREFIX": "telemetry_archive_prefix",
    "TELEMETRY_DEAD_LETTER_PREFIX": "telemetry_dead_letter_prefix",
    "TELEMETRY_INGEST_PROCESSING_DEADLINE_SECONDS": "telemetry_ingest_processing_deadline_seconds",
    "TELEMETRY_INGEST_RETRY_BASE_SECONDS": "telemetry_ingest_retry_base_seconds",
    "TELEMETRY_INGEST_RETRY_CAP_SECONDS": "telemetry_ingest_retry_cap_seconds",
    "TELEMETRY_INGEST_RETRY_ATTEMPTS": "telemetry_ingest_retry_attempts",
}
EMPTY_BY_DEFAULT = (
    "TELEMETRY_STREAM_NAME",
    "TELEMETRY_ARCHIVE_BUCKET",
)


def _docker_compose_available() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        result = subprocess.run(
            ["docker", "compose", "version"], capture_output=True, check=False, timeout=30
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


requires_docker = pytest.mark.skipif(
    not _docker_compose_available(), reason="the docker compose CLI renders compose files"
)


def _compose_environment(**extra: str) -> dict[str, str]:
    """The process environment without ambient `COMPOSE_*` (e.g. `COMPOSE_PROFILES`)."""
    environment = {k: v for k, v in os.environ.items() if not k.startswith("COMPOSE_")}
    environment.update(extra)
    return environment


@pytest.fixture(autouse=True)
def _isolate_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """No setting leaks in from a developer shell: every name either example or the
    Settings model knows is cleared."""
    names = set(_assignments(ENV_EXAMPLE))
    names |= {field.upper() for field in Settings.model_fields}
    names |= {field.upper() for field in WorkerSettings.model_fields}
    names |= {field.upper() for field in StreamSettings.model_fields}
    for name in names:
        monkeypatch.delenv(name, raising=False)


def _load(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _services(path: Path) -> dict[str, Any]:
    return _load(path)["services"]


def _assignments(path: Path) -> dict[str, str]:
    assignments: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        name, value = stripped.split("=", 1)
        assert name not in assignments, f"duplicate {path.name} entry: {name}"
        assignments[name] = value
    return assignments


def _environment(service: dict[str, Any]) -> dict[str, str]:
    environment = service.get("environment") or {}
    if isinstance(environment, list):
        environment = dict(item.split("=", 1) for item in environment)
    return {str(key): str(value) for key, value in environment.items()}


def _settings_from(environment: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> WorkerSettings:
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    return WorkerSettings(_env_file=None)


def _depends_on(service: dict[str, Any]) -> dict[str, dict[str, Any]]:
    depends = service.get("depends_on") or {}
    if isinstance(depends, list):
        return {name: {} for name in depends}
    return depends


# --- Local compose -----------------------------------------------------------------------------


def test_local_worker_is_profile_gated_and_built_from_the_telemetry_stream_dockerfile() -> None:
    worker = _services(COMPOSE)[WORKER]

    assert worker["profiles"] == [PROFILE]
    assert worker["build"] == {"context": ".", "dockerfile": WORKER_DOCKERFILE}
    assert "image" not in worker
    assert "entrypoint" not in worker
    entrypoint = re.search(
        r"^ENTRYPOINT (\[.*\])$", (ROOT / WORKER_DOCKERFILE).read_text(encoding="utf-8"), re.M
    )
    assert entrypoint is not None and json.loads(entrypoint.group(1)) == ENTRYPOINT
    assert worker["restart"] == "no"
    assert "ports" not in worker


def test_local_worker_depends_on_the_stream_the_bucket_dynamodb_and_influxdb() -> None:
    depends = _depends_on(_services(COMPOSE)[WORKER])

    assert set(depends) == {"kinesis-mock", "s3-emulator-bucket", "dynamodb-local", "influxdb"}
    assert depends["kinesis-mock"].get("condition") == "service_healthy"
    assert depends["s3-emulator-bucket"].get("condition") == "service_completed_successfully"


def test_local_compose_only_adds_the_workers_and_the_stream_emulators() -> None:
    services = _services(COMPOSE)

    expected = (
        LOCAL_SERVICES_BESIDES_THE_WORKER
        | {WORKER, PROVISIONING_WORKER, BILLING_WORKER}
        | set(STREAM_EMULATORS)
    )
    assert set(services) == expected
    for name, service in services.items():
        if name not in {WORKER, *STREAM_EMULATORS}:
            assert PROFILE not in (service.get("profiles") or []), name
    for name in (WORKER, *STREAM_EMULATORS):
        assert services[name]["profiles"] == [PROFILE], name


def test_the_local_billing_worker_starts_only_with_its_profile_and_reads_its_own_queue() -> None:
    service = _services(COMPOSE)[BILLING_WORKER]
    environment = service["environment"]
    known = {name.upper() for name in BillingWorkerSettings.model_fields}

    assert service["profiles"] == ["billing"]
    assert service["entrypoint"] == ["python", "-m", "limnopulse_workers.billing"]
    assert set(environment) - AWS_SDK_VARIABLES <= known
    assert environment["BILLING_EVENTS_QUEUE_URL"].endswith("/limnopulse-billing-events")
    for name in (
        "STRIPE_SECRET_KEY",
        "STRIPE_MODE",
        "BILLING_PRICE_CATALOG",
        "BILLING_ENFORCEMENT",
    ):
        assert environment[name] == f"${{{name}:-}}"


def test_local_emulator_images_are_pinned_by_digest_and_bound_to_loopback() -> None:
    services = _services(COMPOSE)

    for name in ("kinesis-mock", "s3-emulator"):
        assert re.search(r"@sha256:[0-9a-f]{64}$", services[name]["image"]), name
        assert all(port.startswith("127.0.0.1:") for port in services[name]["ports"]), name
    assert services["kinesis-mock"]["environment"]["INITIALIZE_STREAMS"].startswith(
        "lp-local-telemetry:"
    )


def test_local_worker_uses_dummy_credentials_and_the_local_endpoints() -> None:
    environment = _environment(_services(COMPOSE)[WORKER])

    assert environment["AWS_ACCESS_KEY_ID"] == "local"
    assert environment["AWS_SECRET_ACCESS_KEY"] == "local"
    assert environment["AWS_EC2_METADATA_DISABLED"] == "true"
    assert environment["APP_ENV"] == "local"
    assert environment["KINESIS_ENDPOINT_URL"] == "http://kinesis-mock:4568"
    assert environment["S3_ENDPOINT_URL"] == "http://s3-emulator:5000"
    assert environment["TELEMETRY_STREAM_ARN"].endswith(":stream/lp-local-telemetry")
    assert "SQS_ENDPOINT_URL" not in environment
    assert environment["DYNAMODB_ENDPOINT_URL"] == "http://dynamodb-local:8000"
    assert environment["INFLUXDB_URL"] == "http://influxdb:8086"


def test_local_worker_environment_passes_the_worker_start_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment = _environment(_services(COMPOSE)[WORKER])
    for name in STREAM_ONLY_SETTINGS & environment.keys():
        monkeypatch.setenv(name, environment[name])

    settings = _settings_from(environment, monkeypatch)
    stream = StreamSettings(_env_file=None)

    assert settings.telemetry_archive_bucket == "limnopulse-local-telemetry-archive"
    assert stream.telemetry_stream_arn == environment["TELEMETRY_STREAM_ARN"]
    assert settings.dynamodb_endpoint_url == "http://dynamodb-local:8000"
    assert settings.kinesis_endpoint_url == "http://kinesis-mock:4568"
    assert settings.s3_endpoint_url == "http://s3-emulator:5000"


def test_the_local_bucket_and_stream_exist_before_the_worker_starts() -> None:
    services = _services(COMPOSE)
    bucket = " ".join(str(item) for item in services["s3-emulator-bucket"]["entrypoint"])
    environment = _environment(services[WORKER])

    assert environment["TELEMETRY_ARCHIVE_BUCKET"] in bucket
    assert (
        environment["TELEMETRY_STREAM_ARN"].rsplit("/", 1)[1]
        in services["kinesis-mock"]["environment"]["INITIALIZE_STREAMS"]
    )


def test_the_stream_job_keeps_its_checkpoints_on_a_named_volume() -> None:
    compose = _load(COMPOSE)
    worker = compose["services"][WORKER]
    checkpoint_dir = StreamSettings(_env_file=None).telemetry_stream_checkpoint_dir

    assert f"telemetry_stream_checkpoints:{checkpoint_dir}" in worker["volumes"]
    assert "telemetry_stream_checkpoints" in compose["volumes"]


@requires_docker
def test_local_compose_config_parses_with_and_without_the_ingestion_profile(
    tmp_path: Path,
) -> None:
    empty = tmp_path / "empty.env"  # never a developer's repo-root `.env`
    empty.write_text("", encoding="utf-8")
    base = ["docker", "compose", "--env-file", str(empty), "-f", str(COMPOSE)]

    default = subprocess.run(
        [*base, "config", "--services"],
        capture_output=True,
        text=True,
        check=True,
        env=_compose_environment(),
        timeout=60,
    )
    profiled = subprocess.run(
        [*base, "--profile", PROFILE, "config", "--services"],
        capture_output=True,
        text=True,
        check=True,
        env=_compose_environment(),
        timeout=60,
    )

    for name in (WORKER, *STREAM_EMULATORS):
        assert name not in default.stdout.split()
        assert name in profiled.stdout.split()
    assert "ingress" not in profiled.stdout.split()


@pytest.mark.parametrize("path", [COMPOSE, ENV_EXAMPLE], ids=lambda p: p.name)
def test_the_removed_ingest_flag_is_gone_from_compose_and_the_env_examples(path: Path) -> None:
    assert REMOVED_FLAG not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_worker_environment_holds_only_worker_settings(compose: Path) -> None:
    environment = _environment(_services(compose)[WORKER])
    worker_names = {field.upper() for field in WorkerSettings.model_fields}
    stream_names = {field.upper() for field in StreamSettings.model_fields}

    assert not API_ONLY_SETTINGS & environment.keys()
    assert set(environment) <= worker_names | stream_names | AWS_SDK_VARIABLES
    assert set(environment) - AWS_SDK_VARIABLES


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_worker_receives_no_removed_write_switch(compose: Path) -> None:
    environment = _environment(_services(compose)[WORKER])

    assert not REMOVED_WRITE_SWITCHES & environment.keys()


def _seconds(duration: str) -> float:
    match = re.fullmatch(r"(?:(?P<m>[0-9]+)m)?(?:(?P<s>[0-9]+)s)?", str(duration))
    assert match is not None and duration, duration
    return int(match.group("m") or 0) * 60 + int(match.group("s") or 0)


def test_worker_stop_grace_outlasts_the_job_cancel_and_the_status_poll() -> None:
    worker = _services(COMPOSE)[WORKER]
    stream = StreamSettings(_env_file=None)

    assert _seconds(worker["stop_grace_period"]) > stream.telemetry_stream_status_poll_seconds + 30


def test_worker_memory_limit_fits_the_production_pod_budget() -> None:
    worker = _services(COMPOSE)[WORKER]

    assert worker["mem_limit"] == "1536m"


# --- Env examples --------------------------------------------------------------------------------


def _p3_defaults() -> dict[str, Any]:
    return {
        **WorkerSettings(_env_file=None, app_env="test").model_dump(),
    }


def test_env_example_lists_every_p3_setting_once_at_its_default() -> None:
    assignments = _assignments(ENV_EXAMPLE)
    defaults = _p3_defaults()

    for env_name, field in P3_SETTINGS.items():
        assert env_name in assignments, env_name
        default = defaults[field]
        if isinstance(default, bool):
            assert assignments[env_name] == str(default).lower(), env_name
        else:
            assert assignments[env_name] == str(default), env_name
    assert REMOVED_FLAG not in assignments
    for env_name in EMPTY_BY_DEFAULT:
        assert assignments[env_name] == "", env_name


def test_env_example_documents_the_stream_settings_and_no_sqs_telemetry_queue() -> None:
    assignments = _assignments(ENV_EXAMPLE)

    assert not {name for name in assignments if name.startswith(("INGEST_", "SQS_TELEMETRY_"))}
    assert set(P3_SETTINGS) <= assignments.keys()
    for name in STREAM_ONLY_SETTINGS:
        assert name in assignments, name
    stream_defaults = StreamSettings(_env_file=None)
    assert assignments["TELEMETRY_STREAM_INITIAL_POSITION"] == (
        stream_defaults.telemetry_stream_initial_position
    )
    assert assignments["TELEMETRY_STREAM_CHECKPOINT_DIR"] == str(
        stream_defaults.telemetry_stream_checkpoint_dir
    )
    assert assignments["TELEMETRY_STREAM_CONNECTOR_JAR"] == str(
        stream_defaults.telemetry_stream_connector_jar
    )
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    for name in WORKER_PLACEHOLDERS:
        assert name not in text, name


def test_env_example_keeps_a_single_sqs_endpoint_line() -> None:
    lines = [
        line
        for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith("SQS_ENDPOINT_URL=")
    ]

    assert lines == ["SQS_ENDPOINT_URL=http://localhost:9324"]


def test_env_example_loads_with_ingestion_dark(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    for name in _assignments(ENV_EXAMPLE):
        monkeypatch.delenv(name, raising=False)

    Settings(_env_file=ENV_EXAMPLE)
    StreamSettings(_env_file=ENV_EXAMPLE)
    worker = WorkerSettings(_env_file=ENV_EXAMPLE)
    loaded = worker.model_dump()
    defaults = _p3_defaults()

    for field in P3_SETTINGS.values():
        assert loaded[field] == defaults[field], field


# --- README and architecture wiring ------------------------------------------------------------

README = ROOT / "README.md"
ARCHITECTURE = ROOT / "docs/architecture.md"
P3_HEADING = re.compile(r"^(?P<level>#{2,3}) .*\bV4 P3\b.*$", re.MULTILINE)
ARCHITECTURE_HEADINGS_BEFORE_P3_10 = (
    "## V4 architecture baseline",
    "## Delivery status",
    "## System view",
    "## Canonical names",
    "## M1 v2 domain foundation",
    "## P2 canonical telemetry",
    "## Authentication and tenant authorization",
    "## Phase 3A: Alert Rule configuration",
    "## Phase 3B: evaluation",
    "## Phase 3C: notification handoff to Novu",
    "## Security boundaries",
)


def _p3_section(text: str) -> str:
    match = P3_HEADING.search(text)
    assert match is not None, "missing a `V4 P3` section heading"
    level = len(match.group("level"))
    following = re.search(rf"^#{{1,{level}}} ", text[match.end() :], flags=re.MULTILINE)
    end = match.end() + following.start() if following else len(text)
    return text[match.start() : end]


def _assert_documents_p3_wiring(section: str) -> None:
    assert REMOVED_FLAG not in section
    for needle in ("limnopulse-gitops", "ADR-022", "ADR-023", WORKER):
        assert needle in section, needle
    lowered = section.lower()
    assert "rollback" in lowered
    assert "exit 78" in lowered or "exits 78" in lowered or "exit code 78" in lowered
    assert "exits 2" not in lowered and "exit 2 " not in lowered
    assert "/ingest/v2" not in section


def test_readme_documents_the_p3_wiring() -> None:
    section = _p3_section(README.read_text(encoding="utf-8"))

    _assert_documents_p3_wiring(section)
    assert "TELEMETRY_STREAM_ARN" in section
    assert "SQS_TELEMETRY_INGRESS_QUEUE_URL" not in section
    assert "scripts/dev/seed_ingest_local.py" in section
    assert "sensor_sim.py" in section
    assert "--stream-name" in section and "--queue-url" not in section
    assert RUNBOOK_LINK in section
    assert (ROOT / RUNBOOK_LINK).is_file()
    assert "p3-ingestion-rollout-runbook" not in section


def test_architecture_documents_the_p3_wiring_and_keeps_its_pins_and_sections() -> None:
    architecture = ARCHITECTURE.read_text(encoding="utf-8")

    assert "**Version:** 1.4" in architecture
    assert "**Updated:** 2026-08-25" in architecture
    _assert_documents_p3_wiring(_p3_section(architecture))
    headings = re.findall(r"^## .+$", architecture, flags=re.MULTILINE)
    remaining = iter(headings)
    for expected in ARCHITECTURE_HEADINGS_BEFORE_P3_10:
        assert expected in remaining, f"existing section missing or reordered: {expected}"
