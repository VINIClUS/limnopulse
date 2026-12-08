from __future__ import annotations

import os
import stat
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml
from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[2]
TLC_SCRIPT = ROOT / "scripts/dev/tlc.sh"
TLA_DIR = ROOT / "formal/tla"
TLA2TOOLS_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
TLA2TOOLS_SHA256 = "28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"
TLC_PASS_MARKER = "Model checking completed. No error has been found."
STATICCHECK = "honnef.co/go/tools/cmd/staticcheck@2026.2.2"
REQUIRED_TLA_MODULES = ["IngestIdempotency", "CredentialLifecycle", "DecommissionFence"]
UV_SYNC = "uv sync --locked --extra dev"
TLA_RECIPE = ["scripts/dev/tlc.sh formal/tla"]
QUALITY_RECIPES = {
    "lint": [UV_SYNC, "uv run --locked --no-sync ruff check"],
    "typecheck": [UV_SYNC, "uv run --locked --no-sync mypy"],
    "go-lint": ["go vet ./...", f"go run {STATICCHECK} ./..."],
    "tla": TLA_RECIPE,
    "formal": [*TLA_RECIPE, UV_SYNC, "uv run --locked --no-sync python -m pytest -q tests/formal"],
}
AGGREGATED_TARGETS = ("lint", "formal")
NON_BLOCKING_JOBS = {
    "lint": ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"],
    "typecheck": ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"],
    "go-lint": ["actions/checkout", "actions/setup-go"],
}
FORMAL_JOB_ACTIONS = [
    "actions/checkout",
    "actions/setup-java",
    "actions/cache",
    "actions/setup-python",
    "astral-sh/setup-uv",
]
RUFF_RULES = {"E", "F", "I", "B", "UP", "SIM", "RUF"}
TYPE_STUB_SERVICES = {"dynamodb", "sqs", "cognito-idp", "iot"}


def _workflow_jobs() -> dict[str, Any]:
    text = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")
    jobs: dict[str, Any] = yaml.load(text, Loader=yaml.BaseLoader)["jobs"]
    return jobs


def _actions(job: dict[str, Any]) -> list[str]:
    return [step["uses"].partition("@")[0] for step in job["steps"] if "uses" in step]


def _step(job: dict[str, Any], action: str) -> dict[str, Any]:
    return next(
        step for step in job["steps"] if step.get("uses", "").partition("@")[0] == action
    )


def _make_dry_run(target: str) -> list[str]:
    result = subprocess.run(
        ["make", "--no-print-directory", "-n", "UV=uv", target],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


@pytest.mark.parametrize("target", sorted(QUALITY_RECIPES))
def test_makefile_quality_targets_run_the_pinned_tools(target: str) -> None:
    assert _make_dry_run(target) == QUALITY_RECIPES[target]


def test_verify_aggregate_runs_lint_and_formal_but_not_typecheck_or_go_lint() -> None:
    aggregate = _make_dry_run("verify")
    tail = [command for target in AGGREGATED_TARGETS for command in QUALITY_RECIPES[target]]
    assert aggregate[-len(tail) :] == tail
    for target in sorted(set(QUALITY_RECIPES) - {*AGGREGATED_TARGETS, "tla"}):
        for command in QUALITY_RECIPES[target]:
            if command != UV_SYNC:
                assert command not in aggregate


@pytest.mark.parametrize("name", sorted(NON_BLOCKING_JOBS))
def test_lint_typecheck_and_go_lint_jobs_report_without_blocking(name: str) -> None:
    job = _workflow_jobs()[name]

    assert job["continue-on-error"] == "true"
    assert _actions(job) == NON_BLOCKING_JOBS[name]
    assert [step["run"] for step in job["steps"] if "run" in step] == [f"make {name}"]
    for step in job["steps"]:
        assert "continue-on-error" not in step


def test_formal_job_blocks_and_caches_the_pinned_tla2tools_jar() -> None:
    job = _workflow_jobs()["formal"]

    assert "continue-on-error" not in job
    for step in job["steps"]:
        assert "continue-on-error" not in step
    assert _actions(job) == FORMAL_JOB_ACTIONS
    assert [step["run"] for step in job["steps"] if "run" in step] == ["make formal"]

    java = _step(job, "actions/setup-java")["with"]
    assert java["distribution"] == "temurin"
    assert java["java-version"] == "21"

    cache = _step(job, "actions/cache")["with"]
    assert cache["path"] == "~/.cache/limnopulse/tla2tools.jar"
    assert TLA2TOOLS_SHA256 in cache["key"]
    assert "restore-keys" not in cache


def test_quality_job_names_are_the_ones_p5_27_flips() -> None:
    jobs = _workflow_jobs()
    assert {"lint", "typecheck", "go-lint", "formal"} <= set(jobs)


def test_tlc_runner_pins_the_tla2tools_release_and_invocation() -> None:
    assert TLC_SCRIPT.stat().st_mode & stat.S_IXUSR
    text = TLC_SCRIPT.read_text(encoding="utf-8")
    assert text.startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in text
    syntax = subprocess.run(["bash", "-n", str(TLC_SCRIPT)], check=False, capture_output=True)
    assert syntax.returncode == 0, syntax.stderr

    assert TLA2TOOLS_URL in text
    assert TLA2TOOLS_SHA256 in text
    assert "sha256sum -c" in text
    assert '"${HOME}/.cache/limnopulse"' in text
    assert "--retry" in text
    assert "RUNNER_TEMP" in text
    assert TLC_PASS_MARKER in text
    for flag in (
        "-XX:+UseParallelGC",
        "tlc2.TLC",
        "-workers 1",
        "-metadir",
        "-noGenerateSpecTE",
        "-checkpoint 0",
    ):
        assert flag in text, flag
    assert "-deadlock" not in text
    assert "expect-fail" in text
    assert "11|12|13" in text


def _fake_toolchain(tmp_path: Path) -> tuple[dict[str, str], Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "calls.log"
    for tool in ("curl", "java"):
        fake = bin_dir / tool
        fake.write_text(f'#!/bin/sh\necho {tool} >> "{calls}"\nexit 97\n', encoding="utf-8")
        fake.chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    env = {name: value for name, value in os.environ.items() if name != "RUNNER_TEMP"}
    env.update(PATH=f"{bin_dir}{os.pathsep}{env['PATH']}", HOME=str(home))
    return env, calls


def _run_tlc(tla_dir: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(TLC_SCRIPT), str(tla_dir)],
        cwd=ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.mark.parametrize("create_dir", [False, True])
def test_tlc_runner_passes_without_configs_and_never_downloads(
    tmp_path: Path, create_dir: bool
) -> None:
    env, calls = _fake_toolchain(tmp_path)
    tla_dir = tmp_path / "formal/tla"
    if create_dir:
        (tla_dir / "expect-fail").mkdir(parents=True)

    result = _run_tlc(tla_dir, env)

    assert result.returncode == 0, result.stdout + result.stderr
    assert not calls.exists()
    assert not (tmp_path / "home/.cache/limnopulse/tla2tools.jar").exists()


@pytest.mark.parametrize(
    ("files", "culprit"),
    [
        (["Orphan.tla"], "Orphan"),
        (["Lonely.cfg"], "Lonely"),
        (["Spec.tla", "Spec.cfg", "Ghost.Liveness.cfg"], "Ghost"),
        (["Spec.tla", "Spec.cfg", "expect-fail/Ghost.Mutation.cfg"], "Ghost"),
        (["Spec.tla", "expect-fail/Spec.Mutation.cfg"], "Spec"),
    ],
)
def test_tlc_runner_rejects_a_broken_layout_before_running_tlc(
    tmp_path: Path, files: list[str], culprit: str
) -> None:
    env, calls = _fake_toolchain(tmp_path)
    tla_dir = tmp_path / "formal/tla"
    for name in files:
        path = tla_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")

    result = _run_tlc(tla_dir, env)

    assert result.returncode != 0
    assert culprit in result.stderr
    assert not calls.exists()


def test_required_tla_modules_have_specs_and_configs() -> None:
    if not TLA_DIR.is_dir():
        pytest.skip("formal/tla lands with P5-01 and P5-02")
    for module in REQUIRED_TLA_MODULES:
        assert (TLA_DIR / f"{module}.tla").is_file(), module
        assert (TLA_DIR / f"{module}.cfg").is_file(), module


def test_pyproject_configures_strict_typing_lint_and_solver_tooling() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dev = {
        requirement.name.lower(): requirement
        for requirement in map(Requirement, pyproject["project"]["optional-dependencies"]["dev"])
    }
    assert {"mypy", "ruff", "z3-solver", "types-boto3", "types-pyyaml"} <= set(dev)
    assert dev["types-boto3"].extras == TYPE_STUB_SERVICES

    mypy = pyproject["tool"]["mypy"]
    assert mypy["strict"] is True
    assert mypy["plugins"] == ["pydantic.mypy"]
    assert mypy["files"] == ["src", "scripts"]
    assert mypy["mypy_path"] == "src"
    assert mypy["explicit_package_bases"] is True
    assert mypy["overrides"] == [
        {"module": ["influxdb_client.*"], "ignore_missing_imports": True}
    ]
    assert pyproject["tool"]["pydantic-mypy"] == {
        "init_forbid_extra": True,
        "init_typed": True,
        "warn_required_dynamic_aliases": True,
    }

    lint = pyproject["tool"]["ruff"]["lint"]
    assert RUFF_RULES <= set(lint["select"])
    assert lint["per-file-ignores"] == {"tests/**": ["B", "SIM", "RUF"]}
