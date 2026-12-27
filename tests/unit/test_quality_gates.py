from __future__ import annotations

import contextlib
import os
import signal
import stat
import subprocess
import time
import tomllib
from collections.abc import Iterator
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
REQUIRED_TLA_MODULES = [
    "IngestIdempotency",
    "CredentialLifecycle",
    "DecommissionFence",
    "ReleasePromotion",
]
UV_SYNC = "uv sync --locked --extra dev"
TLA_RECIPE = ["scripts/dev/tlc.sh formal/tla"]
GO_DEADCODE_SCRIPT = ROOT / "scripts/dev/go_deadcode.sh"
GO_DEADCODE = "golang.org/x/tools/cmd/deadcode@v0.53.0"
WORKSPACE_MEMBERS = ("core", "api", "workers")
VULTURE_PATHS = [
    "packages/api/src",
    "packages/core/src",
    "packages/stream/src",
    "packages/workers/src",
    "scripts",
    "tests",
]
DEPTRY_RUNTIME_ENTRYPOINTS = {"api": ["uvicorn"]}
STREAM_DEPTRY = (
    "uv run --locked --no-sync deptry packages/stream/src --config packages/stream/pyproject.toml"
    " --package-module-name-map apache-flink=pyflink"
    " --optional-dependencies-dev-groups dev --per-rule-ignores 'DEP002=limnopulse-core'"
)
QUALITY_RECIPES = {
    "lint": [UV_SYNC, "uv run --locked --no-sync ruff check"],
    "typecheck": [UV_SYNC, "uv run --locked --no-sync mypy"],
    "go-lint": ["go vet ./...", f"go run {STATICCHECK} ./..."],
    "tla": TLA_RECIPE,
    "formal": [*TLA_RECIPE, UV_SYNC, "uv run --locked --no-sync python -m pytest -q tests/formal"],
    "deadcode": [UV_SYNC, "uv run --locked --no-sync vulture", "scripts/dev/go_deadcode.sh"],
    "deps": [
        UV_SYNC,
        *(
            f"uv run --locked --no-sync deptry packages/{member}/src"
            f" --config packages/{member}/pyproject.toml"
            for member in WORKSPACE_MEMBERS
        ),
        STREAM_DEPTRY,
        "go mod tidy -diff",
    ],
}
AGGREGATED_TARGETS = ("lint", "formal")
PYTHON_AND_GO_ACTIONS = [
    "actions/checkout",
    "actions/setup-python",
    "astral-sh/setup-uv",
    "actions/setup-go",
]
QUALITY_JOBS = {
    "lint": ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"],
    "typecheck": ["actions/checkout", "actions/setup-python", "astral-sh/setup-uv"],
    "go-lint": ["actions/checkout", "actions/setup-go"],
    "deadcode": PYTHON_AND_GO_ACTIONS,
    "deps": PYTHON_AND_GO_ACTIONS,
}
FORMAL_JOB_ACTIONS = [
    "actions/checkout",
    "actions/setup-java",
    "actions/cache",
    "actions/setup-python",
    "astral-sh/setup-uv",
]
RUFF_RULES = {"E", "F", "I", "B", "UP", "SIM", "RUF", "ERA"}
TYPE_STUB_SERVICES = {"dynamodb", "sqs", "cognito-idp", "iot"}


def _workflow_jobs() -> dict[str, Any]:
    text = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")
    jobs: dict[str, Any] = yaml.load(text, Loader=yaml.BaseLoader)["jobs"]
    return jobs


def _actions(job: dict[str, Any]) -> list[str]:
    return [step["uses"].partition("@")[0] for step in job["steps"] if "uses" in step]


def _step(job: dict[str, Any], action: str) -> dict[str, Any]:
    return next(step for step in job["steps"] if step.get("uses", "").partition("@")[0] == action)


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


@pytest.mark.parametrize("name", sorted(QUALITY_JOBS))
def test_quality_jobs_block_the_workflow(name: str) -> None:
    job = _workflow_jobs()[name]

    assert "continue-on-error" not in job
    assert _actions(job) == QUALITY_JOBS[name]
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
    assert job["env"] == {"TLC_JOBS": "4"}

    java = _step(job, "actions/setup-java")["with"]
    assert java["distribution"] == "temurin"
    assert java["java-version"] == "21"

    cache = _step(job, "actions/cache")["with"]
    assert cache["path"] == "~/.cache/limnopulse/tla2tools.jar"
    assert TLA2TOOLS_SHA256 in cache["key"]
    assert "restore-keys" not in cache


def test_quality_job_names_are_the_ones_p5_27_flips() -> None:
    jobs = _workflow_jobs()
    assert {"lint", "typecheck", "go-lint", "formal", "deadcode", "deps"} <= set(jobs)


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


FAKE_JAVA = """#!/bin/sh
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-config" ]; then cfg="$2"; fi
  shift
done
cat "${cfg}.out"
exit "$(cat "${cfg}.code")"
"""
CLEAN_RUN = (0, f"{TLC_PASS_MARKER}\n3 states generated, 3 distinct states found\n")
INVARIANT_VIOLATED = (12, "Error: Invariant Small is violated.\n")
INVARIANT_VIOLATED_INITIALLY = (12, "Error: Invariant Small is violated by the initial state:\n")
ACTION_VIOLATED = (13, "Error: Action property NeverMoves is violated.\n")
TEMPORAL_VIOLATED = (13, "Error: Temporal property Reaches was violated.\n")
PROPERTY_VIOLATED_INITIALLY = (13, "Error: Property Reaches is violated by the initial state:\n")
DEADLOCK = (11, "Error: Deadlock reached.\n")


def _scripted_tlc(tmp_path: Path, cfgs: dict[str, tuple[str, tuple[int, str]]]) -> Path:
    tla_dir = tmp_path / "formal/tla"
    (tla_dir / "expect-fail").mkdir(parents=True)
    (tla_dir / "Spec.tla").write_text("", encoding="utf-8")
    for name, (header, (code, output)) in {"Spec.cfg": ("", CLEAN_RUN), **cfgs}.items():
        cfg = tla_dir / name
        cfg.write_text(f"{header}SPECIFICATION Spec\n", encoding="utf-8")
        Path(f"{cfg}.code").write_text(str(code), encoding="utf-8")
        Path(f"{cfg}.out").write_text(output, encoding="utf-8")
    return tla_dir


def _scripted_toolchain(tmp_path: Path) -> dict[str, str]:
    env, _ = _fake_toolchain(tmp_path)
    bin_dir = tmp_path / "bin"
    scripts = {
        "java": FAKE_JAVA,
        "curl": '#!/bin/sh\nwhile [ "$#" -gt 0 ]; do\n  if [ "$1" = "-o" ]; then : > "$2"; fi\n'
        "  shift\ndone\n",
        "sha256sum": "#!/bin/sh\ncat > /dev/null\nexit 0\n",
    }
    for tool, script in scripts.items():
        (bin_dir / tool).write_text(script, encoding="utf-8")
        (bin_dir / tool).chmod(0o755)
    return env


@pytest.mark.parametrize(
    ("header", "outcome"),
    [
        ("", INVARIANT_VIOLATED),
        ("", INVARIANT_VIOLATED_INITIALLY),
        ("", DEADLOCK),
        ("\\* expect: Small\n", INVARIANT_VIOLATED),
        ("\\* expect: Small\n", INVARIANT_VIOLATED_INITIALLY),
        ("\\* expect: NeverMoves\n", ACTION_VIOLATED),
        ("\\* expect: Reaches\n", TEMPORAL_VIOLATED),
        ("\\* expect: Reaches\n", PROPERTY_VIOLATED_INITIALLY),
    ],
)
def test_tlc_runner_accepts_an_expect_fail_config_that_reports_its_violation(
    tmp_path: Path, header: str, outcome: tuple[int, str]
) -> None:
    tla_dir = _scripted_tlc(tmp_path, {"expect-fail/Spec.Mutation.cfg": (header, outcome)})

    result = _run_tlc(tla_dir, _scripted_toolchain(tmp_path))

    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("header", "outcome"),
    [
        ("", CLEAN_RUN),
        (
            "",
            (
                151,
                "Error: The invariant Missing is not defined.\n",
            ),
        ),
        ("", (150, "***Parse Error***\n")),
        ("", (12, "Error: something else entirely\n")),
        ("", (11, "3 distinct states found\n")),
        ("", (13, TLC_PASS_MARKER + "\n")),
        ("\\* expect: Small\n", DEADLOCK),
        ("\\* expect: Small\n", (12, "Error: Invariant SmallOther is violated.\n")),
        ("\\* expect: Small\n", (12, "Error: Invariant Other is violated.\n")),
        ("\\* expect: Reaches\n", ACTION_VIOLATED),
    ],
)
def test_tlc_runner_rejects_an_expect_fail_config_without_its_expected_violation(
    tmp_path: Path, header: str, outcome: tuple[int, str]
) -> None:
    tla_dir = _scripted_tlc(tmp_path, {"expect-fail/Spec.Mutation.cfg": (header, outcome)})

    result = _run_tlc(tla_dir, _scripted_toolchain(tmp_path))

    assert result.returncode != 0
    assert "expect-fail.Spec.Mutation" in result.stderr


@pytest.mark.parametrize("outcome", [(0, "3 distinct states found\n"), INVARIANT_VIOLATED])
def test_tlc_runner_requires_a_clean_completion_for_passing_configs(
    tmp_path: Path, outcome: tuple[int, str]
) -> None:
    tla_dir = _scripted_tlc(tmp_path, {"Spec.Variant.cfg": ("", outcome)})

    result = _run_tlc(tla_dir, _scripted_toolchain(tmp_path))

    assert result.returncode != 0
    assert "Spec.Variant" in result.stderr


def _verdicts(result: subprocess.CompletedProcess[str]) -> list[str]:
    lines = (result.stdout + result.stderr).splitlines()
    return sorted(line for line in lines if line.startswith(("tlc: PASS", "tlc: FAIL")))


@pytest.mark.parametrize("jobs", ["1", "2", "4", "99"])
def test_tlc_runner_judges_every_config_whatever_the_number_of_jobs(
    tmp_path: Path, jobs: str
) -> None:
    cfgs = {
        "Spec.Slow.cfg": ("", CLEAN_RUN),
        "Spec.Broken.cfg": ("", INVARIANT_VIOLATED),
        "expect-fail/Spec.Small.cfg": ("\\* expect: Small\n", INVARIANT_VIOLATED),
        "expect-fail/Spec.Reaches.cfg": ("\\* expect: Reaches\n", ACTION_VIOLATED),
        "expect-fail/Spec.Broken.cfg": ("", CLEAN_RUN),
    }
    tla_dir = _scripted_tlc(tmp_path, cfgs)

    result = _run_tlc(tla_dir, {**_scripted_toolchain(tmp_path), "TLC_JOBS": jobs})

    assert result.returncode == 1
    assert [verdict.split(" (")[0] for verdict in _verdicts(result)] == [
        "tlc: FAIL Spec.Broken",
        "tlc: FAIL expect-fail.Spec.Broken",
        "tlc: FAIL expect-fail.Spec.Reaches",
        "tlc: PASS Spec",
        "tlc: PASS Spec.Slow",
        "tlc: PASS expect-fail.Spec.Small",
    ]
    assert "tlc: 3 config(s) failed:" in result.stderr


@pytest.mark.parametrize(("jobs", "together"), [(None, 1), ("1", 1), ("3", 3)])
def test_tlc_runner_runs_as_many_configs_at_once_as_it_is_told(
    tmp_path: Path, jobs: str | None, together: int
) -> None:
    names = [f"Spec.V{number}.cfg" for number in range(5)]
    tla_dir = _scripted_tlc(tmp_path, dict.fromkeys(names, ("", CLEAN_RUN)))
    env = _scripted_toolchain(tmp_path)
    env.pop("TLC_JOBS", None)
    running, seen = tmp_path / "running", tmp_path / "seen"
    running.mkdir()
    (tmp_path / "bin/java").write_text(
        FAKE_JAVA.replace(
            'cat "${cfg}.out"',
            f'mark="{running}/$$"\n: > "$mark"\nsleep 0.3\nls "{running}" | wc -l >> "{seen}"\n'
            'sleep 0.1\nrm "$mark"\ncat "${cfg}.out"',
        ),
        encoding="utf-8",
    )

    result = _run_tlc(tla_dir, env if jobs is None else {**env, "TLC_JOBS": jobs})

    assert result.returncode == 0, result.stdout + result.stderr
    assert "tlc: all 6 config(s) passed" in result.stdout
    assert max(int(count) for count in seen.read_text(encoding="utf-8").split()) == together


@pytest.mark.parametrize("jobs", ["0", "-1", "two", "1 2", "100"])
def test_tlc_runner_refuses_a_wrong_number_of_jobs(tmp_path: Path, jobs: str) -> None:
    env, calls = _fake_toolchain(tmp_path)
    tla_dir = _scripted_tlc(tmp_path, {})

    result = _run_tlc(tla_dir, {**env, "TLC_JOBS": jobs})

    assert result.returncode == 1
    assert "TLC_JOBS" in result.stderr
    assert not calls.exists()


@contextlib.contextmanager
def _tlc_in_its_own_group(
    tla_dir: Path, env: dict[str, str], stdout: int = subprocess.DEVNULL
) -> Iterator[subprocess.Popen[bytes]]:
    runner = subprocess.Popen(
        ["bash", str(TLC_SCRIPT), str(tla_dir)],
        cwd=ROOT,
        env=env,
        stdout=stdout,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        yield runner
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(runner.pid, signal.SIGKILL)
        runner.wait()
        if runner.stdout is not None:
            runner.stdout.close()


def _alive_in_group(group: int) -> list[int]:
    alive = []
    for entry in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = entry.read_text(encoding="utf-8").rsplit(")", 1)[1].split()
        except OSError:
            continue
        if int(fields[2]) == group and fields[0] not in ("Z", "X"):
            alive.append(int(entry.parent.name))
    return alive


def test_tlc_runner_fails_a_killed_model_checker_and_judges_the_others(tmp_path: Path) -> None:
    names = ["expect-fail/Spec.Early.cfg", "expect-fail/Spec.Killed.cfg"]
    tla_dir = _scripted_tlc(tmp_path, dict.fromkeys(names, ("", INVARIANT_VIOLATED)))
    env = {**_scripted_toolchain(tmp_path), "TLC_JOBS": "4"}
    dying, judging = tmp_path / "dying", tmp_path / "judging"
    (tmp_path / "bin/java").write_text(
        FAKE_JAVA.replace(
            'cat "${cfg}.out"',
            f'case "$cfg" in *Killed*)\n  echo $$ > "{dying}"\n'
            f'  tries=0\n  while [ ! -e "{judging}" ] && [ "$tries" -lt 250 ]; do\n'
            "    tries=$((tries + 1))\n    sleep 0.02\n  done\n  kill -KILL $$;;\nesac\n"
            'cat "${cfg}.out"',
        ),
        encoding="utf-8",
    )
    logs = tmp_path / "logs"
    (tmp_path / "bin/cat").write_text(
        f'#!/bin/sh\ncase "$1" in *.log) echo >> "{logs}";; esac\n'
        f'case "$1:$(wc -l < "{logs}" 2>/dev/null)" in *.log:2)\n  : > "{judging}"\n  tries=0\n'
        f'  while [ ! -s "{dying}" ] || [ -e "/proc/$(/bin/cat "{dying}")" ]; do\n'
        '    tries=$((tries + 1))\n    [ "$tries" -lt 250 ] || break\n    sleep 0.02\n  done;;\n'
        'esac\nexec /bin/cat "$@"\n',
        encoding="utf-8",
    )
    (tmp_path / "bin/cat").chmod(0o755)

    result = _run_tlc(tla_dir, env)

    assert result.returncode == 1, result.stdout + result.stderr
    assert [verdict.split(" (")[0] for verdict in _verdicts(result)] == [
        "tlc: FAIL expect-fail.Spec.Killed",
        "tlc: PASS Spec",
        "tlc: PASS expect-fail.Spec.Early",
    ]
    assert "tlc: FAIL expect-fail.Spec.Killed (exit 137, " in result.stderr
    assert "tlc: 1 config(s) failed: expect-fail.Spec.Killed\n" in result.stderr


def test_tlc_runner_names_every_failure_and_prints_the_log_of_tlc(tmp_path: Path) -> None:
    broken = ("", (12, "Error: Invariant OnlyInTheLog is violated.\n"))
    tla_dir = _scripted_tlc(tmp_path, {"Spec.Broken.cfg": broken, "Spec.Wrong.cfg": broken})

    result = _run_tlc(tla_dir, _scripted_toolchain(tmp_path))

    assert result.returncode == 1
    assert "tlc: 2 config(s) failed: Spec.Broken Spec.Wrong\n" in result.stderr
    assert result.stdout.count("Error: Invariant OnlyInTheLog is violated.") == 2


def test_tlc_runner_removes_its_run_directory(tmp_path: Path) -> None:
    tla_dir = _scripted_tlc(tmp_path, {})
    run_root = tmp_path / "run-root"

    result = _run_tlc(tla_dir, {**_scripted_toolchain(tmp_path), "RUNNER_TEMP": str(run_root)})

    assert result.returncode == 0, result.stdout + result.stderr
    assert not list(run_root.iterdir())


def test_tlc_runner_runs_four_configs_at_once(tmp_path: Path) -> None:
    names = [f"Spec.V{number}.cfg" for number in range(3)]
    tla_dir = _scripted_tlc(tmp_path, dict.fromkeys(names, ("", CLEAN_RUN)))
    env = {**_scripted_toolchain(tmp_path), "TLC_JOBS": "4"}
    running = tmp_path / "running"
    running.mkdir()
    (tmp_path / "bin/java").write_text(
        FAKE_JAVA.replace(
            'cat "${cfg}.out"',
            f': > "{running}/$$"\ntries=0\nwhile [ "$(ls "{running}" | wc -l)" -lt 4 ]; do\n'
            '  tries=$((tries + 1))\n  [ "$tries" -lt 200 ] || exit 1\n  sleep 0.05\ndone\n'
            'cat "${cfg}.out"',
        ),
        encoding="utf-8",
    )

    result = _run_tlc(tla_dir, env)

    assert result.returncode == 0, result.stdout + result.stderr


def test_a_tlc_runner_stopped_right_after_a_launch_ends_and_cleans_up(tmp_path: Path) -> None:
    tla_dir = _scripted_tlc(tmp_path, {"Spec.Variant.cfg": ("", CLEAN_RUN)})
    run_root = tmp_path / "run-root"
    env = {**_scripted_toolchain(tmp_path), "TLC_JOBS": "2", "RUNNER_TEMP": str(run_root)}
    (tmp_path / "bin/java").write_text("#!/bin/sh\nexec sleep 30\n", encoding="utf-8")

    for delay in [0, 0.0002, 0.0005, 0.001, 0.002, 0.003, 0.005] * 3:
        with _tlc_in_its_own_group(tla_dir, env, stdout=subprocess.PIPE) as runner:
            assert runner.stdout is not None
            assert runner.stdout.readline().startswith(b"tlc: START ")
            time.sleep(delay)
            runner.terminate()
            assert runner.wait(timeout=10) != 0
            assert not _alive_in_group(runner.pid)
            assert not list(run_root.iterdir())


def test_a_stopped_tlc_runner_leaves_no_model_checker_behind(tmp_path: Path) -> None:
    tla_dir = _scripted_tlc(tmp_path, {"Spec.Variant.cfg": ("", CLEAN_RUN)})
    env = {**_scripted_toolchain(tmp_path), "TLC_JOBS": "2"}
    started = tmp_path / "started"
    (tmp_path / "bin/java").write_text(
        f'#!/bin/sh\necho $$ >> "{started}"\nexec sleep 30\n', encoding="utf-8"
    )
    with _tlc_in_its_own_group(tla_dir, env) as runner:
        deadline = time.monotonic() + 20
        while not started.exists() or len(started.read_text(encoding="utf-8").split()) < 2:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        runner.terminate()
        runner.wait(timeout=10)

    pids = [int(pid) for pid in started.read_text(encoding="utf-8").split()]
    assert runner.returncode != 0
    assert not [pid for pid in pids if Path(f"/proc/{pid}").exists()]


@pytest.mark.parametrize("header", ["\\* expect:\n", "\\* expect: Not-An-Identifier\n"])
def test_tlc_runner_rejects_a_malformed_expect_header_before_running_tlc(
    tmp_path: Path, header: str
) -> None:
    tla_dir = _scripted_tlc(
        tmp_path, {"expect-fail/Spec.Mutation.cfg": (header, INVARIANT_VIOLATED)}
    )
    env = _scripted_toolchain(tmp_path)
    calls = tmp_path / "java-calls.log"
    (tmp_path / "bin/java").write_text(
        f'#!/bin/sh\necho java >> "{calls}"\nexit 97\n', encoding="utf-8"
    )

    result = _run_tlc(tla_dir, env)

    assert result.returncode != 0
    assert "Spec.Mutation" in result.stderr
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
    assert mypy["files"] == [
        "packages/api/src",
        "packages/core/src",
        "packages/stream/src",
        "packages/workers/src",
        "scripts",
    ]
    assert mypy["mypy_path"] == (
        "packages/api/src:packages/core/src:packages/stream/src:packages/workers/src"
    )
    assert mypy["explicit_package_bases"] is True
    assert mypy["overrides"] == [
        {"module": ["influxdb_client.*"], "ignore_missing_imports": True},
        {"module": ["pyflink.*", "py4j.*"], "ignore_missing_imports": True},
        {"module": ["tests.*"], "follow_imports": "skip"},
    ]
    assert pyproject["tool"]["pydantic-mypy"] == {
        "init_forbid_extra": True,
        "init_typed": True,
        "warn_required_dynamic_aliases": True,
    }

    members = [".", "packages/api/src", "packages/core/src", "packages/stream/src"]
    members.append("packages/workers/src")
    assert pyproject["tool"]["ruff"]["src"] == members
    assert pyproject["tool"]["pytest"]["ini_options"]["pythonpath"] == members
    assert pyproject["tool"]["pytest"]["ini_options"]["testpaths"] == ["tests"]
    lint = pyproject["tool"]["ruff"]["lint"]
    assert RUFF_RULES <= set(lint["select"])
    assert lint["per-file-ignores"] == {"tests/**": ["B", "SIM", "RUF"]}


def test_dead_code_and_dependency_tools_are_pinned_and_configured() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dev = {
        requirement.name.lower(): requirement
        for requirement in map(Requirement, pyproject["project"]["optional-dependencies"]["dev"])
    }
    assert str(dev["vulture"].specifier) == "==2.16"
    assert str(dev["deptry"].specifier) == "==0.25.1"

    vulture = pyproject["tool"]["vulture"]
    assert vulture["paths"] == VULTURE_PATHS
    assert "min_confidence" not in vulture
    assert "exclude" not in vulture
    assert vulture["ignore_names"] == sorted(set(vulture["ignore_names"]))
    assert not [name for name in vulture["ignore_names"] if set(name) & set("*?[")]

    for member in WORKSPACE_MEMBERS:
        package = tomllib.loads(
            (ROOT / "packages" / member / "pyproject.toml").read_text(encoding="utf-8")
        )
        deptry = package.get("tool", {}).get("deptry")
        if member in DEPTRY_RUNTIME_ENTRYPOINTS:
            assert deptry == {"per_rule_ignores": {"DEP002": DEPTRY_RUNTIME_ENTRYPOINTS[member]}}
        else:
            assert deptry is None


def test_the_stream_package_declares_flink_and_deptry_maps_it_to_pyflink() -> None:
    package = tomllib.loads((ROOT / "packages/stream/pyproject.toml").read_text(encoding="utf-8"))
    declared = {Requirement(item).name for item in package["project"]["dependencies"]}

    assert "apache-flink" in declared
    assert "apache-flink=pyflink" in STREAM_DEPTRY
    assert "--package-module-name-map apache-flink=pyflink" in (ROOT / "Makefile").read_text(
        encoding="utf-8"
    )


def test_go_deadcode_runner_pins_the_tool_and_its_test_flag() -> None:
    assert GO_DEADCODE_SCRIPT.stat().st_mode & stat.S_IXUSR
    text = GO_DEADCODE_SCRIPT.read_text(encoding="utf-8")
    assert text.startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in text
    syntax = subprocess.run(
        ["bash", "-n", str(GO_DEADCODE_SCRIPT)], check=False, capture_output=True
    )
    assert syntax.returncode == 0, syntax.stderr
    assert f"go run {GO_DEADCODE} -test ./..." in text


@pytest.mark.parametrize(
    ("output", "code", "passes"),
    [
        ("", 0, True),
        ("internal/planted/planted.go:3:6: unreachable func: Planted\n", 0, False),
        ("", 2, False),
    ],
    ids=["clean", "dead-code", "tool-error"],
)
def test_go_deadcode_runner_fails_on_any_report_or_tool_error(
    tmp_path: Path, output: str, code: int, passes: bool
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "go-calls.log"
    report = tmp_path / "report.txt"
    report.write_text(output, encoding="utf-8")
    fake = bin_dir / "go"
    fake.write_text(
        f'#!/bin/sh\necho "$@" >> "{calls}"\ncat "{report}"\nexit {code}\n', encoding="utf-8"
    )
    fake.chmod(0o755)
    env = dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}")

    result = subprocess.run(
        ["bash", str(GO_DEADCODE_SCRIPT)],
        cwd=ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert calls.read_text(encoding="utf-8") == f"run {GO_DEADCODE} -test ./...\n"
    assert (result.returncode == 0) is passes, result.stdout + result.stderr
    assert result.stdout == output
