from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
IMAGE_APPS = {"api", "frontend", "ingress", "python-workers", "go-workers"}
WORKER_SYNCS = [
    "RUN uv sync --locked --no-dev --no-install-workspace --package limnopulse-workers",
    "RUN uv sync --locked --no-dev --no-editable --package limnopulse-workers",
]
WORKER_ENTRYPOINT = 'ENTRYPOINT ["python", "-m", "limnopulse_workers.telemetry_ingest"]'
INGRESS_SYNCS = [
    "RUN uv sync --locked --no-dev --no-install-workspace --package limnopulse-ingress",
    "RUN uv sync --locked --no-dev --no-editable --package limnopulse-ingress",
]
INGRESS_ENTRYPOINT = (
    'ENTRYPOINT ["uvicorn", "--factory", "limnopulse_ingress.main:create_app", '
    '"--host", "0.0.0.0", "--port", "8000"]'
)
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
        "ingress",
        "python-workers",
        "go-workers",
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
        "ops/vps/limnopulse-deploy.sh",
        "ops/vps/limnopulse-workers-activate",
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
    member_manifests = sorted(
        path.relative_to(ROOT).as_posix() for path in (ROOT / "packages").glob("*/pyproject.toml")
    )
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


def _member_manifests() -> list[str]:
    return sorted(
        path.relative_to(ROOT).as_posix() for path in (ROOT / "packages").glob("*/pyproject.toml")
    )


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


def test_ingress_image_installs_only_the_ingress_member_as_a_non_root_user():
    lines = [line.strip() for line in (ROOT / "Dockerfile.ingress").read_text().splitlines()]
    api = [line.strip() for line in (ROOT / "Dockerfile.api").read_text().splitlines()]
    syncs = [index for index, line in enumerate(lines) if line.startswith("RUN uv sync")]

    assert [lines[index] for index in syncs] == INGRESS_SYNCS
    copied_before_dependencies = {
        token for line in lines[: syncs[0]] if line.startswith("COPY ") for token in line.split()
    }
    assert "packages/ingress/pyproject.toml" in _member_manifests()
    for manifest in ("pyproject.toml", "uv.lock", *_member_manifests()):
        assert manifest in copied_before_dependencies, manifest
    assert lines[syncs[0] + 1 : syncs[1]] == [
        "",
        "COPY packages/core ./packages/core",
        "COPY packages/ingress ./packages/ingress",
    ]
    assert [line for line in lines if line.startswith("FROM ")] == [
        line for line in api if line.startswith("FROM ")
    ]
    assert [line for line in lines if line.startswith("COPY --from=build")] == [
        "COPY --from=build /app/.venv /app/.venv"
    ]
    assert "USER nonroot:nonroot" in lines
    assert lines.index("USER nonroot:nonroot") < lines.index(INGRESS_ENTRYPOINT)
    assert "EXPOSE 8000" in lines
    assert "STOPSIGNAL SIGTERM" in lines
    assert "HEALTHCHECK NONE" in lines
    assert lines[-1] == INGRESS_ENTRYPOINT


def test_sonar_covers_every_python_member():
    sonar = _workflow("sonar.yml")
    coverage = next(
        step["run"]
        for job in sonar["jobs"].values()
        for step in job["steps"]
        if "--cov=" in step.get("run", "")
    )
    for member in sorted(path.parent.name for path in (ROOT / "packages").glob("*/pyproject.toml")):
        assert f"--cov=packages/{member}/src/limnopulse_{member}" in coverage, member
