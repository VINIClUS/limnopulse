"""P3-10 compose and configuration (D7, D16, D21): the profile-gated telemetry ingest worker in
the local compose file and the P3 entries of the env example."""

import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from limnopulse_api.core.config import Settings
from limnopulse_ingress.settings import IngressSettings
from limnopulse_workers.settings import WorkerSettings

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "compose.yaml"
ENV_EXAMPLE = ROOT / ".env.example"
WORKER = "telemetry-ingest-worker"
INGRESS = "ingress"
PROVISIONING_WORKER = "aws-iot-provisioning-worker"
PROFILE = "ingestion"
INGRESS_PROFILE = "ingress"
INGRESS_SWITCH = "INGRESS_ENABLED"
INGRESS_DOCKERFILE = "Dockerfile.ingress"
HEALTH_PROBE = "import urllib.request as u; u.urlopen('http://127.0.0.1:8000/health', timeout=3)"
REMOVED_FLAG = "INGEST_V2_ENABLED"
REMOVED_WRITE_SWITCHES = frozenset(
    {"TELEMETRY_V2_WRITE_ENABLED", "TELEMETRY_LEGACY_DUAL_WRITE_ENABLED"}
)
ENTRYPOINT = ["python", "-m", "limnopulse_workers.telemetry_ingest"]
IMAGE_TAG = "main-0000000000000000000000000000000000000000"
WORKER_DOCKERFILE = "Dockerfile.python-workers"
AWS_SDK_VARIABLES = frozenset(
    {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_EC2_METADATA_DISABLED"}
)
API_ONLY_SETTINGS = frozenset({"AUTH_MODE", "TELEGRAM_WEBHOOK_ENABLED", "DYNAMODB_AUDIT_TABLE"})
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
    "telegram-bot-api-fake",
}
# env name -> Settings or WorkerSettings field for every P3 setting (P3-10 documents them).
P3_SETTINGS = {
    "SQS_TELEMETRY_INGRESS_QUEUE_URL": "sqs_telemetry_ingress_queue_url",
    "SQS_TELEMETRY_INGRESS_DLQ_URL": "sqs_telemetry_ingress_dlq_url",
    "INGEST_RATE_LIMIT_PER_MINUTE": "ingest_rate_limit_per_minute",
    "INGEST_RATE_LIMIT_BURST": "ingest_rate_limit_burst",
    "INGEST_RATE_LIMITER_MAX_KEYS": "ingest_rate_limiter_max_keys",
    "INGEST_PREAUTH_RATE_LIMIT_PER_MINUTE": "ingest_preauth_rate_limit_per_minute",
    "INGEST_PREAUTH_GLOBAL_PER_MINUTE": "ingest_preauth_global_per_minute",
    "TELEMETRY_INGEST_PROCESSING_DEADLINE_SECONDS": "telemetry_ingest_processing_deadline_seconds",
    "TELEMETRY_INGEST_WORKER_CONCURRENCY": "telemetry_ingest_worker_concurrency",
    "TELEMETRY_INGEST_WORKER_MAX_MESSAGES": "telemetry_ingest_worker_max_messages",
    "TELEMETRY_INGEST_WORKER_WAIT_SECONDS": "telemetry_ingest_worker_wait_seconds",
    "TELEMETRY_INGEST_WORKER_VISIBILITY_SECONDS": "telemetry_ingest_worker_visibility_seconds",
    "TELEMETRY_INGEST_RETRY_BASE_SECONDS": "telemetry_ingest_retry_base_seconds",
    "TELEMETRY_INGEST_RETRY_CAP_SECONDS": "telemetry_ingest_retry_cap_seconds",
    "TELEMETRY_INGEST_DRAIN_SECONDS": "telemetry_ingest_drain_seconds",
}
EMPTY_BY_DEFAULT = ("SQS_TELEMETRY_INGRESS_QUEUE_URL", "SQS_TELEMETRY_INGRESS_DLQ_URL")
INTERPOLATION = re.compile(r"\$\{(?P<name>[A-Z0-9_]+)(?:(?P<op>:?[-?])(?P<arg>[^}]*))?\}")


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
    names |= {field.upper() for field in IngressSettings.model_fields}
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


def _interpolate(value: str, variables: dict[str, str]) -> str:
    """Compose-style `${VAR}`, `${VAR:-default}` and `${VAR:?error}` interpolation."""

    def replace(match: re.Match[str]) -> str:
        name, op, arg = match.group("name"), match.group("op"), match.group("arg")
        current = variables.get(name)
        if op in (":-", "-") and (current is None or (op == ":-" and current == "")):
            return arg or ""
        if op in (":?", "?") and (current is None or (op == ":?" and current == "")):
            raise AssertionError(f"required variable {name} is unset")
        return current or ""

    return INTERPOLATION.sub(replace, value)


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


def test_local_worker_is_profile_gated_and_built_from_the_python_workers_dockerfile() -> None:
    worker = _services(COMPOSE)[WORKER]

    assert worker["profiles"] == [PROFILE]
    assert worker["build"] == {"context": ".", "dockerfile": WORKER_DOCKERFILE}
    assert "image" not in worker
    assert worker["entrypoint"] == ENTRYPOINT
    assert worker["restart"] == "no"
    assert "ports" not in worker


def test_local_worker_depends_on_healthy_elasticmq_dynamodb_and_influxdb() -> None:
    depends = _depends_on(_services(COMPOSE)[WORKER])

    assert set(depends) == {"elasticmq", "dynamodb-local", "influxdb"}
    assert depends["elasticmq"].get("condition") == "service_healthy"


def test_local_compose_only_adds_the_worker_and_the_ingress() -> None:
    services = _services(COMPOSE)

    expected = LOCAL_SERVICES_BESIDES_THE_WORKER | {WORKER, INGRESS, PROVISIONING_WORKER}
    assert set(services) == expected
    for name, service in services.items():
        if name not in {WORKER, INGRESS, PROVISIONING_WORKER}:
            assert PROFILE not in (service.get("profiles") or []), name


def test_local_worker_uses_dummy_credentials_and_the_local_endpoints() -> None:
    environment = _environment(_services(COMPOSE)[WORKER])

    assert environment["AWS_ACCESS_KEY_ID"] == "local"
    assert environment["AWS_SECRET_ACCESS_KEY"] == "local"
    assert environment["AWS_EC2_METADATA_DISABLED"] == "true"
    assert environment["APP_ENV"] == "local"
    assert environment["SQS_ENDPOINT_URL"] == "http://elasticmq:9324"
    assert environment["SQS_TELEMETRY_INGRESS_QUEUE_URL"] == (
        "http://elasticmq:9324/000000000000/limnopulse-telemetry-ingress"
    )
    assert environment["DYNAMODB_ENDPOINT_URL"] == "http://dynamodb-local:8000"
    assert environment["INFLUXDB_URL"] == "http://influxdb:8086"


def test_local_worker_environment_passes_the_worker_start_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment = _environment(_services(COMPOSE)[WORKER])

    settings = _settings_from(environment, monkeypatch)

    assert settings.sqs_telemetry_ingress_queue_url.endswith("/limnopulse-telemetry-ingress")
    assert settings.dynamodb_endpoint_url == "http://dynamodb-local:8000"
    assert settings.sqs_endpoint_url == "http://elasticmq:9324"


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

    assert WORKER not in default.stdout.split()
    assert WORKER in profiled.stdout.split()
    assert INGRESS not in default.stdout.split()
    assert INGRESS in profiled.stdout.split()


def _ingress_settings_from(
    environment: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> IngressSettings:
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    return IngressSettings(_env_file=None)


def test_local_ingress_is_built_from_its_dockerfile_in_the_ingestion_profile() -> None:
    ingress = _services(COMPOSE)[INGRESS]

    assert ingress["profiles"] == [PROFILE]
    assert ingress["build"] == {"context": ".", "dockerfile": INGRESS_DOCKERFILE}
    assert "image" not in ingress
    assert "entrypoint" not in ingress
    assert ingress["ports"] == ["127.0.0.1:8002:8000"]
    assert ingress["restart"] == "no"


def test_local_ingress_depends_on_healthy_elasticmq_and_dynamodb() -> None:
    depends = _depends_on(_services(COMPOSE)[INGRESS])

    assert set(depends) == {"elasticmq", "dynamodb-local"}
    assert depends["elasticmq"].get("condition") == "service_healthy"


def test_local_ingress_uses_dummy_credentials_and_validates_its_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment = _environment(_services(COMPOSE)[INGRESS])

    settings = _ingress_settings_from(environment, monkeypatch)

    assert environment["AWS_ACCESS_KEY_ID"] == "local"
    assert environment["AWS_SECRET_ACCESS_KEY"] == "local"
    assert environment["AWS_EC2_METADATA_DISABLED"] == "true"
    assert settings.app_env == "local"
    assert settings.sqs_endpoint_url == "http://elasticmq:9324"
    assert settings.dynamodb_endpoint_url == "http://dynamodb-local:8000"
    assert (
        settings.sqs_telemetry_ingress_queue_url
        == (_environment(_services(COMPOSE)[WORKER])["SQS_TELEMETRY_INGRESS_QUEUE_URL"])
    )


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_ingress_probes_its_health_route(compose: Path) -> None:
    healthcheck = _services(compose)[INGRESS]["healthcheck"]

    assert healthcheck["test"] == ["CMD", "python3", "-c", HEALTH_PROBE]
    interval, timeout = _seconds(healthcheck["interval"]), _seconds(healthcheck["timeout"])
    assert 0 < timeout < interval <= 30
    assert healthcheck["retries"] >= 3


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_ingress_environment_holds_only_ingress_settings(compose: Path) -> None:
    environment = _environment(_services(compose)[INGRESS])
    ingress_names = {field.upper() for field in IngressSettings.model_fields}

    assert set(environment) <= ingress_names | AWS_SDK_VARIABLES
    assert not {"AUTH_MODE", "REDIS_URL", "INFLUXDB_TOKEN", REMOVED_FLAG} & environment.keys()
    assert not [name for name in environment if name.startswith("TELEMETRY_INGEST_")]


@pytest.mark.parametrize("path", [COMPOSE, ENV_EXAMPLE], ids=lambda p: p.name)
def test_the_removed_ingest_flag_is_gone_from_compose_and_the_env_examples(path: Path) -> None:
    assert REMOVED_FLAG not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_worker_environment_holds_only_worker_settings(compose: Path) -> None:
    environment = _environment(_services(compose)[WORKER])
    worker_names = {field.upper() for field in WorkerSettings.model_fields}

    assert not API_ONLY_SETTINGS & environment.keys()
    assert set(environment) <= worker_names | AWS_SDK_VARIABLES
    assert set(environment) - AWS_SDK_VARIABLES


@pytest.mark.parametrize("compose", [COMPOSE], ids=lambda path: path.name)
def test_the_worker_receives_no_removed_write_switch(compose: Path) -> None:
    environment = _environment(_services(compose)[WORKER])

    assert not REMOVED_WRITE_SWITCHES & environment.keys()


def _seconds(duration: str) -> float:
    match = re.fullmatch(r"(?:(?P<m>[0-9]+)m)?(?:(?P<s>[0-9]+)s)?", str(duration))
    assert match is not None and duration, duration
    return int(match.group("m") or 0) * 60 + int(match.group("s") or 0)


# Mirrors `_POLL_GRACE_SECONDS` in `limnopulse_workers/telemetry_ingest_loop.py`: how long past
# `wait_seconds` a stop waits for an in-flight long poll before the drain starts.
POLL_GRACE_SECONDS = 5


@pytest.mark.parametrize("path", [COMPOSE], ids=["local"])
def test_worker_stop_grace_outlasts_the_poll_grace_plus_the_drain(path: Path) -> None:
    """A47: the P3-08 shutdown is sequential. An in-flight long poll may take up to
    `wait_seconds + POLL_GRACE_SECONDS`, then in-flight messages get `drain_seconds`; Docker's
    SIGKILL after `stop_grace_period` must come later (more than 55 s at the defaults)."""
    worker = _services(path)[WORKER]
    defaults = WorkerSettings(_env_file=None)
    bound = (
        defaults.telemetry_ingest_drain_seconds
        + defaults.telemetry_ingest_worker_wait_seconds
        + POLL_GRACE_SECONDS
    )

    assert _seconds(worker["stop_grace_period"]) > bound


# --- Env examples --------------------------------------------------------------------------------


def _p3_defaults() -> dict[str, Any]:
    return {
        **IngressSettings(
            _env_file=None, app_env="test", sqs_telemetry_ingress_queue_url="unused"
        ).model_dump(),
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


def test_env_example_adds_only_the_p3_settings_and_no_worker_credentials() -> None:
    assignments = _assignments(ENV_EXAMPLE)
    p3_names = {
        name
        for name in assignments
        if name.startswith(("INGEST_", "SQS_TELEMETRY_", "TELEMETRY_INGEST_"))
    }

    assert p3_names == set(P3_SETTINGS)
    # The worker credentials and write token are production-only placeholders.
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
    worker = WorkerSettings(_env_file=ENV_EXAMPLE)
    ingress = IngressSettings(_env_file=ENV_EXAMPLE, sqs_telemetry_ingress_queue_url="unused")
    loaded = {**ingress.model_dump(), **worker.model_dump()}
    defaults = _p3_defaults()

    with pytest.raises(ValidationError):
        IngressSettings(_env_file=ENV_EXAMPLE)
    for field in P3_SETTINGS.values():
        assert loaded[field] == defaults[field], field


# --- README and architecture wiring ------------------------------------------------------------

README = ROOT / "README.md"
ARCHITECTURE = ROOT / "docs/architecture.md"
P3_HEADING = re.compile(r"^(?P<level>#{2,3}) .*\bV4 P3\b.*$", re.MULTILINE)
RUNBOOK_LINK = "docs/p3-ingestion-rollout-runbook.md"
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
    "## Phase 3C-A: email delivery",
    "## Phase 3C-B: Telegram binding and delivery",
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
    for needle in (
        "limnopulse-gitops",
        "SQS_TELEMETRY_INGRESS_QUEUE_URL",
        "/ingest/v2/observations",
        WORKER,
        "telemetry_ingest",
    ):
        assert needle in section, needle
    lowered = section.lower()
    assert "ships dark" in lowered
    assert "rollback" in lowered
    assert "exit 78" in lowered or "exits 78" in lowered or "exit code 78" in lowered
    assert "exits 2" not in lowered and "exit 2 " not in lowered


def test_readme_documents_the_p3_wiring_and_links_the_runbook() -> None:
    section = _p3_section(README.read_text(encoding="utf-8"))

    _assert_documents_p3_wiring(section)
    assert "scripts/dev/seed_ingest_local.py" in section
    assert RUNBOOK_LINK in section


def test_architecture_documents_the_p3_wiring_and_keeps_its_pins_and_sections() -> None:
    architecture = ARCHITECTURE.read_text(encoding="utf-8")

    assert "**Version:** 1.4" in architecture
    assert "**Updated:** 2026-08-25" in architecture
    _assert_documents_p3_wiring(_p3_section(architecture))
    headings = re.findall(r"^## .+$", architecture, flags=re.MULTILINE)
    remaining = iter(headings)
    for expected in ARCHITECTURE_HEADINGS_BEFORE_P3_10:
        assert expected in remaining, f"existing section missing or reordered: {expected}"
