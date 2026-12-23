import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from pydantic import BaseModel, Field

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from tests.support.package_imports import package_sources

SOURCES = {
    root: source
    for root, source in package_sources().items()
    if root in {"limnopulse_api", "limnopulse_core"}
}
PROVIDER = "novu"
ALLOWED = {
    "limnopulse_api/adapters/novu.py",
    "limnopulse_api/core/config.py",
    "limnopulse_api/main.py",
}


def _names_provider(text: str) -> bool:
    return PROVIDER in text.casefold()


def _files(source: Path) -> Iterator[tuple[str, Path]]:
    for path in sorted(source.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            yield f"{source.name}/{path.relative_to(source).as_posix()}", path


def provider_file_names(source: Path) -> list[str]:
    return [name for name, _ in _files(source) if name not in ALLOWED and _names_provider(name)]


def provider_mentions(source: Path) -> list[str]:
    return [
        f"{name}:{number}"
        for name, path in _files(source)
        if name not in ALLOWED
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1)
        if _names_provider(line)
    ]


def _references(node: Any) -> Iterator[str]:
    if isinstance(node, dict):
        if isinstance(node.get("$ref"), str):
            yield node["$ref"]
        for value in node.values():
            yield from _references(value)
    elif isinstance(node, list):
        for value in node:
            yield from _references(value)


def v2_document(app: FastAPI) -> dict[str, Any]:
    document = app.openapi()
    reached: dict[str, Any] = {
        path: item for path, item in document["paths"].items() if path.startswith("/v2/")
    }
    pending = list(_references(reached))
    while pending:
        reference = pending.pop()
        if reference in reached:
            continue
        node: Any = document
        for part in reference.removeprefix("#/").split("/"):
            node = node[part]
        reached[reference] = node
        pending.extend(_references(node))
    return reached


def provider_in_v2_contract(app: FastAPI) -> list[str]:
    return sorted(
        key for key, value in v2_document(app).items() if _names_provider(key + json.dumps(value))
    )


def _app() -> FastAPI:
    return create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))


def test_the_scan_covers_the_api_and_core_and_every_allowed_file_exists() -> None:
    scanned = {name for source in SOURCES.values() for name, _ in _files(source)}

    assert sorted(SOURCES) == ["limnopulse_api", "limnopulse_core"]
    assert ALLOWED <= scanned


@pytest.mark.parametrize("root", sorted(SOURCES))
def test_only_the_adapter_and_composition_name_the_provider(root: str) -> None:
    assert provider_file_names(SOURCES[root]) == []
    assert provider_mentions(SOURCES[root]) == []


def test_the_v2_contract_never_names_the_provider() -> None:
    app = _app()

    assert "#/components/schemas/NotificationSessionResponse" in v2_document(app)
    assert provider_in_v2_contract(app) == []


def _planted(tmp_path: Path, root: str, name: str, text: str) -> Path:
    scratch = tmp_path / root
    shutil.copytree(SOURCES[root], scratch, ignore=shutil.ignore_patterns("__pycache__"))
    (scratch / name).write_text(text, encoding="utf-8")
    return scratch


@pytest.mark.parametrize("root", sorted(SOURCES))
def test_a_planted_source_mention_fails(tmp_path: Path, root: str) -> None:
    source = _planted(tmp_path, root, "planted.py", 'HOST = "api.NoVu.co"\n')

    assert provider_mentions(source) == [f"{root}/planted.py:1"]


@pytest.mark.parametrize("root", sorted(SOURCES))
def test_a_planted_module_name_fails(tmp_path: Path, root: str) -> None:
    source = _planted(tmp_path, root, "Novu_client.py", "")

    assert provider_file_names(source) == [f"{root}/Novu_client.py"]


class _Leaking(BaseModel):
    identifier: str = Field(description="Novu application identifier")


class _Wrapper(BaseModel):
    nested: _Leaking


def test_a_planted_route_fails() -> None:
    app = _app()
    app.add_api_route("/v2/novu", lambda: None)

    assert provider_in_v2_contract(app) == ["/v2/novu"]


def test_a_planted_nested_schema_fails() -> None:
    app = _app()
    app.add_api_route("/v2/planted", lambda: None, response_model=_Wrapper)

    assert provider_in_v2_contract(app) == ["#/components/schemas/_Leaking"]
