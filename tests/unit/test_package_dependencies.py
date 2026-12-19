import json
import re
import sys
import tomllib
from importlib.metadata import packages_distributions
from pathlib import Path
from typing import Any

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from tests.support.package_imports import ROOT, package_imports, package_sources

SOURCES = package_sources()
SERVERS = {"limnopulse_api": "uvicorn"}
NOT_INSTALLED_HERE = {"pyflink": "apache-flink"}
DECLARED_FOR_THE_PATH_SOURCE = {"limnopulse_stream": {"limnopulse-core"}}
IMAGES = {"limnopulse_api": "Dockerfile.api"}
WEB_RUNTIME = frozenset({"fastapi", "starlette", "uvicorn", "redis"})
FORBIDDEN_DISTRIBUTIONS = {
    "limnopulse_core": WEB_RUNTIME | {"pydantic-settings"},
    "limnopulse_workers": WEB_RUNTIME,
}
LOCKED_PACKAGES = {
    package["name"]: package
    for package in tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))["package"]
}


def project(root: str) -> dict[str, Any]:
    pyproject = SOURCES[root].parents[1] / "pyproject.toml"
    project_table: dict[str, Any] = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]
    return project_table


def declared_distributions(root: str) -> set[str]:
    return {
        canonicalize_name(Requirement(requirement).name)
        for requirement in project(root)["dependencies"]
    }


def distribution_of(top_level: str) -> str:
    if top_level in SOURCES:
        return canonicalize_name(project(top_level)["name"])
    if top_level in NOT_INSTALLED_HERE:
        return NOT_INSTALLED_HERE[top_level]
    distributions = packages_distributions().get(top_level, [])
    assert len(distributions) == 1, f"{top_level} is provided by {distributions}"
    return canonicalize_name(distributions[0])


def third_party_imports(source: Path) -> set[str]:
    return (
        {
            found.target.split(".")[0]
            for found in package_imports(source)
            if found.target and not found.type_checking_only
        }
        - set(sys.stdlib_module_names)
        - {source.name}
    )


def imported_distributions(root: str) -> set[str]:
    return {distribution_of(name) for name in third_party_imports(SOURCES[root])}


def image_entrypoint(dockerfile: str) -> list[str]:
    text = (ROOT / dockerfile).read_text(encoding="utf-8")
    match = re.search(r"^ENTRYPOINT\s+(\[.*\])\s*$", text, re.MULTILINE)
    assert match, f"{dockerfile} has no exec-form ENTRYPOINT"
    entrypoint: list[str] = json.loads(match.group(1))
    return entrypoint


def locked_closure(root: str) -> set[str]:
    visited: set[tuple[str, str | None]] = set()
    pending: list[tuple[str, str | None]] = [(canonicalize_name(project(root)["name"]), None)]
    while pending:
        node = pending.pop()
        if node in visited:
            continue
        visited.add(node)
        name, extra = node
        package = LOCKED_PACKAGES[name]
        if extra is None:
            edges = package.get("dependencies", [])
        else:
            edges = package.get("optional-dependencies", {}).get(extra, [])
        for edge in edges:
            pending.append((edge["name"], None))
            pending.extend((edge["name"], requested) for requested in edge.get("extra", []))
    return {name for name, _ in visited}


def test_every_package_is_a_workspace_member_with_a_pyproject() -> None:
    assert sorted(SOURCES) == [
        "limnopulse_api",
        "limnopulse_core",
        "limnopulse_stream",
        "limnopulse_workers",
    ]
    for root in SOURCES:
        assert canonicalize_name(project(root)["name"]) == root.replace("_", "-")


@pytest.mark.parametrize("root", sorted(SOURCES))
def test_package_declares_exactly_the_distributions_it_imports(root: str) -> None:
    served_by = {SERVERS[root]} if root in SERVERS else set()

    assert imported_distributions(root)
    declared_for_source = DECLARED_FOR_THE_PATH_SOURCE.get(root, set())
    assert declared_distributions(root) == imported_distributions(root) | served_by | (
        declared_for_source
    )


@pytest.mark.parametrize("root", sorted(SERVERS))
def test_a_declared_server_is_what_the_image_runs(root: str) -> None:
    assert SERVERS[root] not in imported_distributions(root)
    assert image_entrypoint(IMAGES[root])[0] == SERVERS[root]


@pytest.mark.parametrize("root", sorted(FORBIDDEN_DISTRIBUTIONS))
def test_package_declares_no_forbidden_distribution(root: str) -> None:
    assert declared_distributions(root) & FORBIDDEN_DISTRIBUTIONS[root] == set()


@pytest.mark.parametrize("root", sorted(FORBIDDEN_DISTRIBUTIONS))
def test_package_locks_no_forbidden_distribution(root: str) -> None:
    assert locked_closure(root) & FORBIDDEN_DISTRIBUTIONS[root] == set()


def test_the_locked_closure_follows_extras_and_members() -> None:
    closure = locked_closure("limnopulse_api")

    assert WEB_RUNTIME | {"limnopulse-core", "cryptography", "uvloop"} <= closure


def test_type_checking_imports_need_no_runtime_distribution(tmp_path: Path) -> None:
    source = tmp_path / "limnopulse_probe"
    source.mkdir()
    (source / "__init__.py").write_text("", encoding="utf-8")
    (source / "probe.py").write_text(
        "from typing import TYPE_CHECKING\n\nimport boto3\n\nfrom limnopulse_probe import x\n\n"
        "if TYPE_CHECKING:\n    from types_boto3_sqs import SQSClient\n",
        encoding="utf-8",
    )

    assert third_party_imports(source) == {"boto3"}
