from __future__ import annotations

import re
import subprocess
from collections.abc import Iterable
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

ROOT = Path(__file__).resolve().parents[2]
AGENTS = ROOT / "AGENTS.md"
CLAUDE_FILE_NAMES = {"claude.md", "claude.local.md"}
DOCUMENTED_TARGETS = (
    "verify",
    "verify-python",
    "verify-go",
    "verify-ingestion",
    "verify-stream",
    "lint",
    "typecheck",
    "go-lint",
    "formal",
    "deadcode",
    "deps",
)
PRACTICE_HEADINGS = (
    "### Type-driven design",
    "### Architecture enforcement",
    "### Contract testing",
    "### Sensor simulation",
    "### Property-based testing",
    "### TLA+ and model checking",
)
TYPE_DRIVEN_TOPICS = ("**Import boundaries.**", "**Dead code.**", "**Unused dependencies.**")
REPO_ROOTS = (
    "packages",
    "cmd",
    "internal",
    "formal",
    "testdata",
    "tests",
    "frontend",
    "compose",
    "ops",
    "scripts",
    "docs",
    ".github",
)


def _agents() -> str:
    return AGENTS.read_text(encoding="utf-8")


def _phony_targets() -> set[str]:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    match = re.search(r"^\.PHONY:\s+(.+)$", makefile, flags=re.MULTILINE)
    assert match is not None
    return set(match.group(1).split())


def _section(text: str, heading: str) -> str:
    return text.split(heading, 1)[1].split("\n## ", 1)[0]


def _claude_files(tracked: Iterable[str]) -> list[str]:
    return sorted(path for path in tracked if Path(path).name.lower() in CLAUDE_FILE_NAMES)


def test_no_claude_md_replaces_the_agents_guide() -> None:
    listing = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, check=True, capture_output=True, text=True
    )
    tracked = [path for path in listing.stdout.split("\0") if path]
    assert "AGENTS.md" in tracked
    assert _claude_files(tracked) == []


def test_the_claude_md_check_catches_planted_files() -> None:
    planted = ["AGENTS.md", "CLAUDE.md", ".claude/CLAUDE.md", "docs/claude.local.md"]
    assert _claude_files(planted) == [".claude/CLAUDE.md", "CLAUDE.md", "docs/claude.local.md"]


PATH_NAMES = st.sampled_from(
    ["AGENTS.md", "README.md", "CLAUDE.md", "claude.md", "Claude.Local.MD", "claude.md.bak"]
)
PATHS = st.builds(
    lambda folders, name: "/".join([*folders, name]),
    st.lists(st.sampled_from(["docs", ".claude", "claude.md"]), max_size=2),
    PATH_NAMES,
)


@given(st.lists(PATHS, unique=True).flatmap(lambda p: st.tuples(st.just(p), st.permutations(p))))
def test_the_claude_md_check_depends_only_on_the_file_name(
    listings: tuple[list[str], list[str]],
) -> None:
    paths, shuffled = listings
    found = _claude_files(paths)
    assert found == _claude_files(shuffled) == _claude_files(found)
    assert set(found) == {
        path for path in paths if path.rsplit("/", 1)[-1].lower() in CLAUDE_FILE_NAMES
    }


@pytest.mark.parametrize("target", DOCUMENTED_TARGETS)
def test_agents_guide_names_each_gate_target_and_the_target_exists(target: str) -> None:
    assert target in _phony_targets()
    assert f"`make {target}`" in _agents()


def test_agents_guide_names_the_frontend_gates() -> None:
    text = _agents()
    for command in ("`npm test`", "`npm run typecheck`", "`npm run knip`"):
        assert command in text, command


def test_agents_guide_covers_every_shared_practice() -> None:
    text = _agents()
    for heading in PRACTICE_HEADINGS:
        assert heading in text, heading
    type_driven = text.split("### Type-driven design", 1)[1].split("\n### ", 1)[0]
    for topic in TYPE_DRIVEN_TOPICS:
        assert topic in type_driven, topic


def test_agents_guide_states_the_authoring_rules() -> None:
    rules = _section(_agents(), "## Authoring rules")
    lowered = rules.lower()
    assert "ai-written documents need the operator" in lowered
    assert "requested" in lowered and "approved" in lowered
    assert "no comments in code (soft rule)" in lowered
    assert "docstrings" in lowered


def test_agents_guide_ci_jobs_exist_in_the_verify_workflow() -> None:
    workflow = (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8")
    gates = _section(_agents(), "## Gates")
    rows = [line for line in gates.splitlines() if line.startswith("| ") and "---" not in line]
    jobs = {
        job
        for row in rows[1:]
        for job in re.findall(r"`([a-z-]+)`", row.rsplit("|", 2)[1])
    }
    assert jobs
    for job in sorted(jobs):
        assert re.search(rf"^  {re.escape(job)}:$", workflow, flags=re.MULTILINE), job


def test_agents_guide_repository_paths_exist() -> None:
    paths = {
        token
        for token in re.findall(r"`([^`\s]+)`", _agents())
        if token.split("/", 1)[0] in REPO_ROOTS
        and "/" in token
        and not set(token) & set("*{}<>$")
    }
    assert paths
    missing = sorted(path for path in paths if not (ROOT / path).exists())
    assert not missing, missing
