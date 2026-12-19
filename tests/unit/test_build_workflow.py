from __future__ import annotations

import re
import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
IMAGE_APPS = {"api", "frontend", "python-workers", "go-workers", "telemetry-stream"}
WORKER_SYNCS = [
    "RUN uv sync --locked --no-dev --no-install-workspace --package limnopulse-workers",
    "RUN uv sync --locked --no-dev --no-editable --package limnopulse-workers",
]
WORKER_ENTRYPOINT = 'ENTRYPOINT ["python", "-m", "limnopulse_workers.aws_iot_provisioning"]'
STREAM_ENTRYPOINT = 'ENTRYPOINT ["tini", "-s", "--", "python", "-m", "limnopulse_stream"]'
DIGEST = re.compile(r"@sha256:[0-9a-f]{64}")
GO_BINARIES = {
    "alert-evaluator",
    "notification-relay",
    "email-worker",
    "ses-feedback-worker",
    "telegram-worker",
    "worker-monitor",
    "limnopulse-admin",
}


def _workflow(name: str) -> dict:
    return yaml.load((ROOT / ".github/workflows" / name).read_text(), Loader=yaml.BaseLoader)


def test_the_build_workflow_runs_on_pull_requests_only():
    workflow = _workflow("build.yml")
    assert set(workflow["on"]) == {"pull_request"}
    assert set(workflow["jobs"]) == {"image"}
    assert workflow["jobs"]["image"]["strategy"]["matrix"]["app"] == [
        "api",
        "frontend",
        "python-workers",
        "go-workers",
        "telemetry-stream",
    ]


def test_the_pr_build_never_publishes_or_persists_credentials():
    workflow = _workflow("build.yml")
    assert workflow["permissions"] == {"contents": "read"}
    job = workflow["jobs"]["image"]
    assert "permissions" not in job
    assert "if" not in job
    for step in job["steps"]:
        uses = step.get("uses", "")
        if uses.startswith("actions/checkout@"):
            assert step["with"]["persist-credentials"] == "false"
        assert not uses.startswith("docker/login-action@")
    builder = next(
        step
        for step in job["steps"]
        if step.get("uses", "").startswith("docker/build-push-action@")
    )
    assert builder["with"]["push"] == "false"
    assert builder["with"]["file"] == "Dockerfile.${{ matrix.app }}"
    text = (ROOT / ".github/workflows/build.yml").read_text()
    for forbidden in ("secrets.", "packages: write", "id-token", "attestations", "login"):
        assert forbidden not in text


def test_the_retired_delivery_path_is_gone():
    for path in (
        ".github/workflows/deploy.yml",
        "compose.production.yaml",
        ".env.production.example",
        "ops/vps",
        "ops/lab",
        "infra",
        "ops/workers/systemd",
        "scripts/workers/build_bundle.py",
    ):
        assert not (ROOT / path).exists(), path


def test_api_image_installs_the_api_member_non_editable_over_cached_dependencies():
    lines = [line.strip() for line in (ROOT / "Dockerfile.api").read_text().splitlines()]
    syncs = [index for index, line in enumerate(lines) if line.startswith("RUN uv sync")]
    assert [lines[index] for index in syncs] == [
        "RUN uv sync --locked --no-dev --no-install-workspace --package limnopulse-api",
        "RUN uv sync --locked --no-dev --no-editable --package limnopulse-api",
    ]
    copied_before_dependencies = {
        token for line in lines[: syncs[0]] if line.startswith("COPY ") for token in line.split()
    }
    member_manifests = _member_manifests()
    assert "packages/api/pyproject.toml" in member_manifests
    for manifest in ("pyproject.toml", "uv.lock", *member_manifests):
        assert manifest in copied_before_dependencies, manifest
    assert lines[syncs[0] + 1 : syncs[1]] == ["", "COPY packages ./packages"]
    assert [line for line in lines if line.startswith("COPY --from=build")] == [
        "COPY --from=build /app/.venv /app/.venv"
    ]
    text = "\n".join(lines)
    assert "PYTHONPATH" not in text
    assert "/app/src" not in text and "COPY src" not in text
    assert lines[-1] == (
        'ENTRYPOINT ["uvicorn", "limnopulse_api.main:app", "--host", "0.0.0.0", "--port", "8000"]'
    )


def test_go_workers_image_is_a_static_non_root_distroless_build_of_every_command():
    lines = [line.strip() for line in (ROOT / "Dockerfile.go-workers").read_text().splitlines()]
    froms = [line for line in lines if line.startswith("FROM ")]
    assert len(froms) == 2
    go_minor = next(
        ".".join(line.split()[1].split(".")[:2])
        for line in (ROOT / "go.mod").read_text().splitlines()
        if line.startswith("go ")
    )
    assert froms[0].startswith(f"FROM golang:{go_minor}")
    assert froms[0].endswith(" AS build")
    assert froms[1].startswith("FROM gcr.io/distroless/static-debian")
    assert ":nonroot@" in froms[1]
    for line in froms:
        assert DIGEST.search(line), line
    build = next(line for line in lines if line.startswith("RUN ") and "go build" in line)
    assert "CGO_ENABLED=0" in build and "-trimpath" in build and "-ldflags" in build
    assert "./cmd/..." in build
    assert "USER 65532:65532" in lines
    assert not any(line.startswith(("ENTRYPOINT", "CMD", "SHELL")) for line in lines)
    assert not any(line.startswith("RUN ") for line in lines[lines.index(froms[1]) :])
    commands = {path.name for path in (ROOT / "cmd").iterdir() if path.is_dir()}
    assert commands == GO_BINARIES


def test_the_pr_build_and_the_trivy_scan_cover_every_image():
    assert set(_workflow("trivy.yml")["jobs"]["image"]["strategy"]["matrix"]["app"]) == IMAGE_APPS
    for app in IMAGE_APPS:
        assert (ROOT / f"Dockerfile.{app}").is_file(), app
    trivy = (ROOT / ".github/workflows/trivy.yml").read_text()
    for retired in ("compose.production", "workers-binaries", "dist/workers", "rootfs"):
        assert retired not in trivy
    scan = next(
        step
        for step in _workflow("trivy.yml")["jobs"]["image"]["steps"]
        if step.get("uses", "").startswith("docker/build-push-action@")
    )
    assert scan["with"]["push"] == "false"


def _excluded_members() -> set[str]:
    workspace = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["uv"]["workspace"]
    return {Path(item).name for item in workspace["exclude"]}


def _member_manifests() -> list[str]:
    return sorted(
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "packages").glob("*/pyproject.toml")
        if path.parent.name not in _excluded_members()
    )


def test_the_stream_package_is_outside_the_workspace_with_its_own_lock():
    assert _excluded_members() == {"stream"}
    assert (ROOT / "packages/stream/uv.lock").is_file()
    assert "packages/stream/pyproject.toml" not in _member_manifests()
    stream = tomllib.loads((ROOT / "packages/stream/pyproject.toml").read_text())
    assert "apache-flink" in " ".join(stream["project"]["dependencies"])


def test_python_workers_image_installs_only_the_workers_member_as_a_non_root_user():
    lines = [line.strip() for line in (ROOT / "Dockerfile.python-workers").read_text().splitlines()]
    api = [line.strip() for line in (ROOT / "Dockerfile.api").read_text().splitlines()]
    syncs = [index for index, line in enumerate(lines) if line.startswith("RUN uv sync")]

    assert [lines[index] for index in syncs] == WORKER_SYNCS
    copied_before_dependencies = {
        token for line in lines[: syncs[0]] if line.startswith("COPY ") for token in line.split()
    }
    assert "packages/workers/pyproject.toml" in _member_manifests()
    for manifest in ("pyproject.toml", "uv.lock", *_member_manifests()):
        assert manifest in copied_before_dependencies, manifest
    assert lines[syncs[0] + 1 : syncs[1]] == [
        "",
        "COPY packages/core ./packages/core",
        "COPY packages/workers ./packages/workers",
    ]
    assert [line for line in lines if line.startswith("FROM ")] == [
        line for line in api if line.startswith("FROM ")
    ]
    assert [line for line in lines if line.startswith("COPY --from=build")] == [
        "COPY --from=build /app/.venv /app/.venv"
    ]
    assert "USER nonroot:nonroot" in lines
    assert lines.index("USER nonroot:nonroot") < lines.index(WORKER_ENTRYPOINT)
    assert not any(line.startswith("EXPOSE") for line in lines)
    assert "STOPSIGNAL SIGTERM" in lines
    assert lines[-1] == WORKER_ENTRYPOINT


def test_the_telemetry_stream_image_runs_non_root_from_its_own_lock():
    lines = [
        line.strip() for line in (ROOT / "Dockerfile.telemetry-stream").read_text().splitlines()
    ]
    syncs = [line for line in lines if line.startswith("RUN uv sync")]

    assert syncs
    assert all("--project packages/stream" in line and "--locked" in line for line in syncs)
    assert "COPY packages/stream/pyproject.toml packages/stream/uv.lock ./packages/stream/" in lines
    assert not any("packages/api" in line for line in lines)
    assert lines.index("USER nonroot:nonroot") < lines.index(STREAM_ENTRYPOINT)
    assert not any(line.startswith("EXPOSE") for line in lines)
    assert "STOPSIGNAL SIGTERM" in lines
    assert lines[-1] == STREAM_ENTRYPOINT
    assert all(DIGEST.search(line) for line in lines if line.startswith("FROM "))


def test_there_is_no_ingress_image():
    assert not (ROOT / "Dockerfile.ingress").exists()
    assert "packages/ingress/pyproject.toml" not in _member_manifests()


def test_sonar_covers_every_python_member():
    sonar = _workflow("sonar.yml")
    coverage = next(
        step["run"]
        for job in sonar["jobs"].values()
        for step in job["steps"]
        if "--cov=" in step.get("run", "")
    )
    members = {Path(manifest).parent.name for manifest in _member_manifests()}
    for member in sorted(members | _excluded_members()):
        assert f"--cov=packages/{member}/src/limnopulse_{member}" in coverage, member


def test_sonar_skips_coverage_only_for_the_stream_modules_that_need_pyflink():
    properties = (ROOT / "sonar-project.properties").read_text(encoding="utf-8")
    match = re.search(r"^sonar\.coverage\.exclusions=(.*)$", properties, re.MULTILINE)
    assert match is not None
    excluded = {item for item in match.group(1).split(",") if item.startswith("packages/")}
    needs_pyflink = {
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "packages/stream/src/limnopulse_stream").glob("*.py")
        if re.search(r"^(?:from|import) pyflink\b", path.read_text(encoding="utf-8"), re.MULTILINE)
    }
    assert needs_pyflink
    assert excluded == needs_pyflink


def test_the_stream_image_installs_tini_and_logs_flink_to_the_console():
    dockerfile = (ROOT / "Dockerfile.telemetry-stream").read_text(encoding="utf-8")
    assert re.search(r"apt-get install[^\n]*\btini\b", dockerfile)
    assert STREAM_ENTRYPOINT in dockerfile
    assert "FLINK_LOG_DIR=/tmp" in dockerfile
    assert "pyflink/conf/log4j-console.properties" in dockerfile
