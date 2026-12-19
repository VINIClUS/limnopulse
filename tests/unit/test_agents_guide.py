from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
AGENTS = ROOT / "AGENTS.md"
CLAUDE = ROOT / "CLAUDE.md"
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


def test_claude_md_only_imports_the_agents_guide() -> None:
    assert CLAUDE.read_text(encoding="utf-8").strip() == "@AGENTS.md"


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
