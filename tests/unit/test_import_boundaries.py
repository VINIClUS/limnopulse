import shutil
from pathlib import Path

import pytest

from limnopulse_workers.settings import WorkerSettings
from tests.support.package_imports import Import, imports_of, package_imports, package_sources

FORBIDDEN_IMPORTS = {
    "limnopulse_core": frozenset(
        {
            "limnopulse_stream",
            "limnopulse_workers",
            "limnopulse_workers",
            "fastapi",
            "starlette",
            "uvicorn",
            "redis",
            "pydantic_settings",
        }
    ),
    "limnopulse_workers": frozenset(
        {"limnopulse_api", "limnopulse_stream", "fastapi", "starlette", "uvicorn", "redis"}
    ),
    "limnopulse_api": frozenset({"limnopulse_stream", "limnopulse_workers"}),
    "limnopulse_stream": frozenset({"limnopulse_api", "fastapi", "starlette", "uvicorn", "redis"}),
}
HTTP_CLIENT_MODULES = ("httpx", "requests", "aiohttp", "urllib3", "http.client", "urllib.request")
SOURCES = package_sources()


def forbidden_imports(root: str, source: Path) -> list[str]:
    return [
        f"{found.importer}:{found.line}: {found.target}"
        for found in package_imports(source)
        if found.target is not None and found.target.split(".")[0] in FORBIDDEN_IMPORTS[root]
    ]


def unresolved_dynamic_imports(source: Path) -> list[str]:
    return [
        f"{found.importer}:{found.line}"
        for found in package_imports(source)
        if found.target is None
    ]


def resolved(tmp_path: Path, filename: str, text: str) -> set[tuple[str | None, bool]]:
    path = tmp_path / filename
    parts = Path(filename).with_suffix("").parts
    module = ".".join(parts[:-1] if parts[-1] == "__init__" else parts)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return {(found.target, found.type_checking_only) for found in imports_of(module, path)}


def test_every_package_has_a_boundary_rule() -> None:
    assert sorted(SOURCES) == sorted(FORBIDDEN_IMPORTS)


@pytest.mark.parametrize("root", sorted(FORBIDDEN_IMPORTS))
def test_package_imports_nothing_across_its_boundary(root: str) -> None:
    assert package_imports(SOURCES[root])
    assert forbidden_imports(root, SOURCES[root]) == []


@pytest.mark.parametrize("root", sorted(FORBIDDEN_IMPORTS))
def test_every_dynamic_import_names_a_literal_module(root: str) -> None:
    assert unresolved_dynamic_imports(SOURCES[root]) == []


def test_workers_build_no_http_client() -> None:
    offenders = [
        f"{found.importer}:{found.line}: {found.target}"
        for found in package_imports(SOURCES["limnopulse_workers"])
        if found.target is not None
        and any(
            found.target == client or found.target.startswith(f"{client}.")
            for client in HTTP_CLIENT_MODULES
        )
    ]

    assert offenders == []


def test_worker_settings_name_no_api_origin() -> None:
    fields = sorted(WorkerSettings.model_fields)

    assert fields
    assert [name for name in fields if "api" in name.split("_")] == []


@pytest.mark.parametrize("root", sorted(FORBIDDEN_IMPORTS))
def test_a_planted_forbidden_import_fails_the_boundary(root: str, tmp_path: Path) -> None:
    scratch = tmp_path / root
    shutil.copytree(SOURCES[root], scratch, ignore=shutil.ignore_patterns("__pycache__"))
    forbidden = sorted(FORBIDDEN_IMPORTS[root])[0]
    (scratch / "planted.py").write_text(
        f"from importlib import import_module\n\nimport {forbidden}\n\n"
        f'import_module("{forbidden}.planted")\n',
        encoding="utf-8",
    )

    assert forbidden_imports(root, SOURCES[root]) == []
    assert forbidden_imports(root, scratch) == [
        f"{root}.planted:3: {forbidden}",
        f"{root}.planted:5: {forbidden}.planted",
    ]


@pytest.mark.parametrize(
    ("filename", "text", "expected"),
    [
        ("pkg/mod.py", "import fastapi.routing\n", {("fastapi.routing", False)}),
        (
            "pkg/mod.py",
            "from fastapi import APIRouter\n",
            {("fastapi", False), ("fastapi.APIRouter", False)},
        ),
        (
            "pkg/sub/mod.py",
            "from .. import settings\n",
            {("pkg", False), ("pkg.settings", False)},
        ),
        (
            "pkg/sub/mod.py",
            "from ..api import routes\n",
            {("pkg.api", False), ("pkg.api.routes", False)},
        ),
        (
            "pkg/sub/__init__.py",
            "from .api import routes\n",
            {("pkg.sub.api", False), ("pkg.sub.api.routes", False)},
        ),
        (
            "pkg/mod.py",
            'import importlib\n\nimportlib.import_module("redis.asyncio")\n',
            {("importlib", False), ("redis.asyncio", False)},
        ),
        (
            "pkg/mod.py",
            'from importlib import import_module\n\nimport_module(".api", package="other")\n',
            {("importlib", False), ("importlib.import_module", False), ("other.api", False)},
        ),
        (
            "pkg/sub/mod.py",
            'import importlib\n\nimportlib.import_module("..api", __package__)\n',
            {("importlib", False), ("pkg.api", False)},
        ),
        ("pkg/mod.py", '__import__("uvicorn")\n', {("uvicorn", False)}),
        (
            "pkg/mod.py",
            "import importlib\n\nimportlib.import_module(name)\n",
            {("importlib", False), (None, False)},
        ),
        (
            "pkg/mod.py",
            'import importlib\n\nimportlib.import_module(".api")\n',
            {("importlib", False), (None, False)},
        ),
        (
            "pkg/mod.py",
            "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    import fastapi\n"
            "else:\n    import json\n",
            {
                ("typing", False),
                ("typing.TYPE_CHECKING", False),
                ("fastapi", True),
                ("json", False),
            },
        ),
        (
            "pkg/mod.py",
            "import typing\n\nif typing.TYPE_CHECKING:\n    from redis import Redis\n",
            {("typing", False), ("redis", True), ("redis.Redis", True)},
        ),
    ],
)
def test_the_walker_resolves_every_import_form(
    filename: str, text: str, expected: set[tuple[str | None, bool]], tmp_path: Path
) -> None:
    assert resolved(tmp_path, filename, text) == expected


def test_a_walked_import_records_where_it_is(tmp_path: Path) -> None:
    path = tmp_path / "mod.py"
    path.write_text("import json\n\n\nimport fastapi\n", encoding="utf-8")

    assert list(imports_of("pkg.mod", path)) == [
        Import("pkg.mod", "json", 1, False),
        Import("pkg.mod", "fastapi", 4, False),
    ]
