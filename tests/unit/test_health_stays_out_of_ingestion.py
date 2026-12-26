from pathlib import Path

import pytest

from tests.support.package_imports import imports_of, package_imports, package_sources

HEALTH = "limnopulse_core.domain.health"
WRITERS = ("limnopulse_workers", "limnopulse_stream")


def with_ancestors(module: str) -> set[str]:
    parts = module.split(".")
    return {".".join(parts[:length]) for length in range(1, len(parts) + 1)}


def modules_reached(sources: dict[str, Path], roots: tuple[str, ...]) -> set[str]:
    edges: dict[str, set[str]] = {}
    for source in sources.values():
        root = source / "__init__.py"
        root_imports = list(imports_of(source.name, root)) if root.exists() else []
        for found in [*root_imports, *package_imports(source)]:
            if found.target is not None:
                edges.setdefault(found.importer, set()).add(found.target)
    pending = [module for module in edges if module.split(".")[0] in roots]
    reached: set[str] = set()
    while pending:
        module = pending.pop()
        if module not in reached:
            reached.add(module)
            pending.extend(with_ancestors(module) - reached)
            pending.extend(edges.get(module, ()))
    return reached


def test_nothing_that_writes_telemetry_reaches_the_health_rules() -> None:
    reached = modules_reached(package_sources(), WRITERS)

    assert "limnopulse_core.domain.telemetry_v2" in reached
    assert HEALTH not in reached


@pytest.mark.parametrize("importer", ["bridge.py", "domain/__init__.py", "__init__.py"])
def test_an_indirect_import_of_the_health_rules_is_caught(tmp_path: Path, importer: str) -> None:
    core = tmp_path / "limnopulse_core"
    workers = tmp_path / "limnopulse_workers"
    (core / "domain").mkdir(parents=True)
    workers.mkdir()
    files = {
        core / "__init__.py": "",
        core / "bridge.py": "",
        core / "domain" / "__init__.py": "",
        core / "domain" / "health.py": "LIMIT = 1\n",
        core / "domain" / "other.py": "LIMIT = 2\n",
        workers / "ingest.py": "import limnopulse_core.bridge\n"
        "from limnopulse_core.domain.other import LIMIT\n",
    }
    sources = {source.name: source for source in (core, workers)}
    for path, text in files.items():
        path.write_text(text, encoding="utf-8")
    assert HEALTH not in modules_reached(sources, WRITERS)

    (core / importer).write_text("from limnopulse_core.domain import health\n", encoding="utf-8")

    assert HEALTH in modules_reached(sources, WRITERS)
