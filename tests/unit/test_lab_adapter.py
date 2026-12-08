from __future__ import annotations

import ast
import io
import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime
from email.message import Message
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request

import pytest
import yaml

from limnopulse_core.domain.ingestion import CONNECTOR_VERSION_PATTERN, IngestObservationBatch
from limnopulse_core.domain.metric_catalog import metric_definition
from ops.lab import smoke

ROOT = Path(__file__).resolve().parents[2]
LAB = ROOT / "ops" / "lab"
LAB_SERVICES = "redis dynamodb-local influxdb elasticmq"
LAB_API_URL = "http://lab.test:8000"
LOCAL_INGRESS_URL = "http://127.0.0.1:8002/ingest/v2/observations"
INGEST_TOKEN = "lpi_labsmoke_0123456789abcdef0123456789abcdef"
TOKEN_FILE_VARIABLE = "LIMNOPULSE_LAB_INGEST_TOKEN_FILE"
INGEST_URL_VARIABLE = "LIMNOPULSE_LAB_INGEST_URL"
EXTERNAL_DEVICE_VARIABLE = "LIMNOPULSE_LAB_EXTERNAL_DEVICE_ID"


def _write_lab_marker(path: Path) -> Path:
    path.write_text(
        "managed_by: debian-vps-lab\nenvironment: lab\ntarget: limnopulse\n", encoding="utf-8"
    )
    return path


def _write_logging_executable(path: Path, response: str = "") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "#!/usr/bin/env bash\n"
        'printf \'%s\\n\' "$0 $*" >> "$LAB_TEST_COMMAND_LOG"\n' + response + "exit 0\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _run_hook(tmp_path: Path, name: str) -> subprocess.CompletedProcess[str]:
    marker = _write_lab_marker(tmp_path / "vinisantana-lab")
    command_log = tmp_path / "commands.log"
    bin_dir = tmp_path / "bin"
    for command in ("docker", "curl", "systemctl", "install", "sha256sum", "tar", "sleep"):
        response = ""
        if command == "docker":
            response = (
                "if [[ \"$*\" == *'compose ps --status running --services'* ]]; then\n"
                f"  printf '%s\\n' {LAB_SERVICES}\n"
                "fi\n"
            )
        _write_logging_executable(bin_dir / command, response)
    sudo = bin_dir / "sudo"
    sudo.write_text(
        '#!/usr/bin/env bash\nprintf \'%s\\n\' "sudo $*" >> "$LAB_TEST_COMMAND_LOG"\nexit 0\n',
        encoding="utf-8",
    )
    sudo.chmod(0o755)
    source_root = tmp_path / "source"
    source_root.mkdir()
    (source_root / ".env.example").write_text("APP_ENV=local\n", encoding="utf-8")
    (source_root / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    _write_logging_executable(source_root / ".venv" / "bin" / "python")
    uv_bin = bin_dir / "lab-uv"
    _write_logging_executable(uv_bin)
    go_bin = bin_dir / "lab-go"
    _write_logging_executable(go_bin)
    environment = os.environ | {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "LAB_MARKER_PATH": str(marker),
        "LAB_ROOT": str(source_root),
        "LAB_ENV_FILE": str(source_root / ".env"),
        "LIMNOPULSE_LAB_UV": str(uv_bin),
        "LIMNOPULSE_LAB_GO": str(go_bin),
        "LAB_TEST_COMMAND_LOG": str(command_log),
    }
    test_env_file = Path(environment["LAB_ENV_FILE"])
    try:
        completed = subprocess.run(
            [str(LAB / name)],
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        completed.command_log = command_log.read_text(encoding="utf-8")  # type: ignore[attr-defined]
    finally:
        test_env_file.unlink(missing_ok=True)
    return completed


class _FakeResponse:
    def __init__(self, status: int, body: dict[str, object]) -> None:
        self.status = status
        self._body = json.dumps(body).encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def _fake_lab_api(
    monkeypatch: pytest.MonkeyPatch,
    *,
    ingest_status: int = 202,
    accepted_observations: int | None = None,
) -> list[Request]:
    requests: list[Request] = []

    def fake_urlopen(request: Request, timeout: float) -> _FakeResponse:
        requests.append(request)
        if request.full_url.endswith("/healthz"):
            return _FakeResponse(200, {"status": "ok"})
        if ingest_status != 202:
            raise HTTPError(
                request.full_url,
                ingest_status,
                "rejected",
                Message(),
                io.BytesIO(b'{"detail":"invalid credential"}'),
            )
        batch = json.loads(request.data)  # type: ignore[arg-type]
        accepted = (
            len(batch["observations"]) if accepted_observations is None else accepted_observations
        )
        return _FakeResponse(
            202, {"ingress_id": "ing_lab_1", "accepted_observations": accepted, "replayed": False}
        )

    monkeypatch.setattr(smoke, "urlopen", fake_urlopen)
    return requests


@pytest.fixture
def lab_guest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("LAB_MARKER_PATH", str(_write_lab_marker(tmp_path / "vinisantana-lab")))
    monkeypatch.setenv("LIMNOPULSE_LAB_API_URL", LAB_API_URL)
    for variable in (TOKEN_FILE_VARIABLE, INGEST_URL_VARIABLE, EXTERNAL_DEVICE_VARIABLE):
        monkeypatch.delenv(variable, raising=False)
    return tmp_path


def _configure_ingest_token(
    monkeypatch: pytest.MonkeyPatch, directory: Path, content: str = INGEST_TOKEN
) -> None:
    token_file = directory / "ingest-token"
    token_file.write_text(f"{content}\n", encoding="utf-8")
    monkeypatch.setenv(TOKEN_FILE_VARIABLE, str(token_file))


def _headers(request: Request) -> dict[str, str]:
    return {name.lower(): value for name, value in request.header_items()}


def test_lab_target_declares_only_the_local_limnopulse_contract() -> None:
    target = yaml.safe_load((LAB / "target.yaml").read_text(encoding="utf-8"))

    assert target == {
        "apiVersion": "lab.vinisantana.dev/v1alpha1",
        "kind": "LabTarget",
        "metadata": {"name": "limnopulse", "ownerRepository": "limnopulse"},
        "spec": {
            "guestProfile": "limnopulse-medium",
            "baseline": {"capability": "debian-container-host"},
            "hooks": {
                "deploy": {"path": "ops/lab/deploy", "timeoutSeconds": 1200},
                "verify": {"path": "ops/lab/verify", "timeoutSeconds": 300},
                "reset": {"path": "ops/lab/reset", "timeoutSeconds": 300},
            },
            "services": [
                {
                    "name": "api",
                    "guestPort": 8000,
                    "preferredHostPort": 18000,
                    "health": {"type": "http", "path": "/healthz", "expectedStatus": 200},
                }
            ],
            "dataPolicy": {
                "productionDataAllowed": False,
                "syntheticFixturesOnly": True,
                "emulatedCapabilities": ["dynamodb", "sqs", "email-sender"],
                "omittedCapabilities": ["cognito", "ses", "eventbridge", "production-mqtt"],
            },
        },
    }


def test_lab_hooks_refuse_to_run_without_the_guest_marker(tmp_path: Path) -> None:
    for name in ("deploy", "verify", "reset"):
        path = LAB / name
        assert os.access(path, os.X_OK)
        completed = subprocess.run(
            [str(path)],
            cwd=ROOT,
            env=os.environ | {"LAB_MARKER_PATH": str(tmp_path / "missing-marker")},
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 9
        assert "lab marker" in completed.stderr.lower()


def test_lab_smoke_runs_as_a_script_from_the_product_root(tmp_path: Path) -> None:
    completed = subprocess.run(
        [sys.executable, str(LAB / "smoke.py")],
        cwd=ROOT,
        env=os.environ | {"LAB_MARKER_PATH": str(tmp_path / "missing-marker")},
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 7
    assert "lab marker" in completed.stderr.lower()


def test_lab_deploy_uses_only_local_runtime_commands(tmp_path: Path) -> None:
    completed = _run_hook(tmp_path, "deploy")

    assert completed.returncode == 0, completed.stderr
    command_log = completed.command_log  # type: ignore[attr-defined]
    assert "sync --locked --no-dev" in command_log
    assert f"docker compose up -d {LAB_SERVICES}\n" in command_log
    assert "run --locked python scripts/dev/init_dynamodb.py" in command_log
    assert "run --locked python scripts/dev/seed_local.py" in command_log
    assert "systemctl enable --now limnopulse-lab-api.service" in command_log
    assert "lab-go build -trimpath -o /dev/null ./cmd/alert-evaluator" in command_log
    assert "compose build" not in command_log
    assert "aws " not in command_log.lower()
    assert "infisical" not in command_log.lower()


def test_lab_verify_checks_the_lab_services_and_runs_the_smoke(tmp_path: Path) -> None:
    completed = _run_hook(tmp_path, "verify")

    assert completed.returncode == 0, completed.stderr
    command_log = completed.command_log  # type: ignore[attr-defined]
    assert command_log.count("compose ps --status running --services") == len(LAB_SERVICES.split())
    assert "sudo systemctl is-active --quiet limnopulse-lab-api.service" in command_log
    assert "/.venv/bin/python ops/lab/smoke.py\n" in command_log


def test_lab_hooks_and_smoke_do_not_reference_the_removed_mqtt_stack() -> None:
    removed_stack = re.compile(
        r"mqtt|telegraf|mosquitto|1883|publish_sample_reading", re.IGNORECASE
    )

    for name in ("deploy", "verify", "reset", "lib.sh", "smoke.py"):
        assert removed_stack.search((LAB / name).read_text(encoding="utf-8")) is None, name


def test_lab_reset_stops_only_limnopulse_services(tmp_path: Path) -> None:
    completed = _run_hook(tmp_path, "reset")

    assert completed.returncode == 0, completed.stderr
    command_log = completed.command_log  # type: ignore[attr-defined]
    assert "systemctl disable --now limnopulse-lab-api.service" in command_log
    assert "docker compose down --volumes --remove-orphans" in command_log


def test_lab_hooks_refuse_a_marker_without_lab_identity(tmp_path: Path) -> None:
    marker = tmp_path / "marker"
    marker.write_text("environment: production\ntarget: limnopulse\n", encoding="utf-8")
    completed = subprocess.run(
        [str(LAB / "reset")],
        cwd=ROOT,
        env=os.environ | {"LAB_MARKER_PATH": str(marker)},
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 9
    assert "lab marker" in completed.stderr.lower()


def test_lab_smoke_imports_only_the_standard_library() -> None:
    tree = ast.parse((LAB / "smoke.py").read_text(encoding="utf-8"))
    imported = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    } | {
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    }

    assert imported
    assert imported <= set(sys.stdlib_module_names) | {"__future__"}


def test_lab_smoke_without_an_ingest_credential_checks_health_only(
    lab_guest: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    requests = _fake_lab_api(monkeypatch)

    assert smoke.main() == 0
    assert [(request.get_method(), request.full_url) for request in requests] == [
        ("GET", f"{LAB_API_URL}/healthz")
    ]
    assert "no ingest credential" in capsys.readouterr().out


def test_lab_smoke_posts_one_batch_with_the_ingest_credential(
    lab_guest: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _configure_ingest_token(monkeypatch, lab_guest)
    requests = _fake_lab_api(monkeypatch)

    assert smoke.main() == 0
    health, ingest = requests
    assert (health.get_method(), health.full_url) == ("GET", f"{LAB_API_URL}/healthz")
    assert (ingest.get_method(), ingest.full_url) == ("POST", LOCAL_INGRESS_URL)
    headers = _headers(ingest)
    assert headers["authorization"] == f"Bearer {INGEST_TOKEN}"
    assert headers["content-type"] == "application/json"
    assert 8 <= len(headers["idempotency-key"]) <= 128
    assert re.fullmatch(CONNECTOR_VERSION_PATTERN, headers["x-connector-version"])
    batch = IngestObservationBatch.model_validate_json(ingest.data)  # type: ignore[arg-type]
    assert batch.external_device_id == "local-device-001"
    output = capsys.readouterr()
    assert "ing_lab_1" in output.out
    assert INGEST_TOKEN not in output.out + output.err


def test_lab_smoke_sends_the_batch_to_the_configured_ingress_and_device(
    lab_guest: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _configure_ingest_token(monkeypatch, lab_guest)
    monkeypatch.setenv(INGEST_URL_VARIABLE, "http://ingress.lab.test:8100/ingest/v2/observations")
    monkeypatch.setenv(EXTERNAL_DEVICE_VARIABLE, "lab-device-007")
    requests = _fake_lab_api(monkeypatch)

    assert smoke.main() == 0
    ingest = requests[-1]
    assert ingest.full_url == "http://ingress.lab.test:8100/ingest/v2/observations"
    assert json.loads(ingest.data)["external_device_id"] == "lab-device-007"  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("ingest_status", "accepted_observations"),
    [(401, None), (422, None), (202, 0)],
)
def test_lab_smoke_fails_when_the_batch_is_not_accepted_in_full(
    lab_guest: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    ingest_status: int,
    accepted_observations: int | None,
) -> None:
    _configure_ingest_token(monkeypatch, lab_guest)
    _fake_lab_api(
        monkeypatch, ingest_status=ingest_status, accepted_observations=accepted_observations
    )

    assert smoke.main() == 7
    output = capsys.readouterr()
    assert "limnopulse lab smoke:" in output.err
    assert INGEST_TOKEN not in output.out + output.err


@pytest.mark.parametrize("token_content", ["not-an-ingest-token", ""])
def test_lab_smoke_fails_on_a_configured_token_file_without_an_ingest_token(
    lab_guest: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    token_content: str,
) -> None:
    _configure_ingest_token(monkeypatch, lab_guest, token_content)
    requests = _fake_lab_api(monkeypatch)

    assert smoke.main() == 7
    assert [request.get_method() for request in requests] == []
    assert "ingest token" in capsys.readouterr().err


def test_lab_smoke_fails_on_a_configured_token_file_that_cannot_be_read(
    lab_guest: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv(TOKEN_FILE_VARIABLE, str(lab_guest / "missing-token"))
    requests = _fake_lab_api(monkeypatch)

    assert smoke.main() == 7
    assert requests == []
    assert "ingest token" in capsys.readouterr().err


def test_lab_smoke_batch_matches_the_ingest_contract_and_the_metric_catalog() -> None:
    observed_at = datetime(2026, 12, 8, 12, 0, 5, 250000, tzinfo=UTC)

    batch = IngestObservationBatch.model_validate(
        smoke.build_batch("local-device-001", observed_at)
    )

    assert batch.external_device_id == "local-device-001"
    assert {observation.metric_key for observation in batch.observations} == {
        "water.temperature",
        "water.ph",
        "water.dissolved_oxygen",
    }
    for observation in batch.observations:
        definition = metric_definition(observation.metric_key)
        assert definition is not None
        assert observation.source_unit == definition.canonical_unit
        assert definition.plausible_min <= observation.value <= definition.plausible_max
        assert observation.observed_at == observed_at


def test_lab_pins_the_go_toolchain_of_go_mods_minor_by_checksum() -> None:
    lib = (LAB / "lib.sh").read_text(encoding="utf-8")
    version = re.search(r'^GO_VERSION="(\d+\.\d+)\.\d+"$', lib, re.MULTILINE)
    assert version
    go_mod = (ROOT / "go.mod").read_text(encoding="utf-8")
    assert re.search(rf"^go {re.escape(version.group(1))}\.\d+$", go_mod, re.MULTILINE)
    assert re.search(r'^GO_ARCHIVE_SHA256="[0-9a-f]{64}"$', lib, re.MULTILINE)
    assert "sha256sum --check" in lib.split("ensure_lab_go()", 1)[1]
    assert '"$(lab_go)" build -trimpath' in (LAB / "deploy").read_text(encoding="utf-8")
