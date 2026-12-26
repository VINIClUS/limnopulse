from pathlib import Path

from tests.support.package_imports import package_imports, package_sources

HEALTH = "limnopulse_core.domain.health"
WRITERS = ("limnopulse_workers", "limnopulse_stream")


def modules_reached(sources: dict[str, Path], roots: tuple[str, ...]) -> set[str]:
    edges: dict[str, set[str]] = {}
    for source in sources.values():
        for found in package_imports(source):
            if found.target is not None:
                edges.setdefault(found.importer, set()).add(found.target)
    pending = [module for module in edges if module.split(".")[0] in roots]
    reached: set[str] = set()
    while pending:
        module = pending.pop()
        if module not in reached:
            reached.add(module)
            pending.extend(edges.get(module, ()))
    return reached


def test_nothing_that_writes_telemetry_reaches_the_health_rules() -> None:
    reached = modules_reached(package_sources(), WRITERS)

    assert "limnopulse_core.domain.telemetry_v2" in reached
    assert HEALTH not in reached


def test_an_indirect_import_of_the_health_rules_is_caught(tmp_path: Path) -> None:
    core = tmp_path / "limnopulse_core"
    workers = tmp_path / "limnopulse_workers"
    (core / "domain").mkdir(parents=True)
    workers.mkdir()
    (core / "domain" / "health.py").write_text("LIMIT = 1\n", encoding="utf-8")
    (core / "bridge.py").write_text("from limnopulse_core.domain import health\n", encoding="utf-8")
    (workers / "ingest.py").write_text("import limnopulse_core.bridge\n", encoding="utf-8")

    sources = {source.name: source for source in (core, workers)}

    assert HEALTH in modules_reached(sources, WRITERS)
