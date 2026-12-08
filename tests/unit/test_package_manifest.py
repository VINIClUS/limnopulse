import ast
import tomllib
from collections.abc import Iterator
from pathlib import Path

import pytest

from scripts.dev.package_manifest import MODULE_PACKAGES, Package

ROOT = Path(__file__).resolve().parents[2]
SOURCES = {
    "limnopulse_core": ROOT / "packages/core/src/limnopulse_core",
    "limnopulse_api": ROOT / "packages/api/src/limnopulse_api",
    "limnopulse_workers": ROOT / "packages/workers/src/limnopulse_workers",
}
HOMES = {
    Package.CORE: "limnopulse_core",
    Package.API: "limnopulse_api",
    Package.INGRESS_PENDING: "limnopulse_api",
    Package.WORKERS: "limnopulse_workers",
}
CORE_FORBIDDEN_IMPORTS = frozenset(
    {
        "fastapi",
        "starlette",
        "uvicorn",
        "redis",
        "pydantic_settings",
        "limnopulse_api",
        "limnopulse_ingress",
        "limnopulse_workers",
    }
)
CORE_FORBIDDEN_DISTRIBUTIONS = frozenset(
    {"fastapi", "starlette", "uvicorn", "redis", "pydantic-settings"}
)
WORKERS_FORBIDDEN_IMPORTS = frozenset(
    {"fastapi", "starlette", "uvicorn", "redis", "limnopulse_api", "limnopulse_ingress"}
)
WORKERS_DECLARED_DISTRIBUTIONS = frozenset({"limnopulse-core", "pydantic-settings"})
WORKER_RULE_RESULT = {
    "services.ingest_processor": Package.WORKERS,
    "services.ingest_state": Package.WORKERS,
    "services.telemetry_pipeline": Package.WORKERS,
    "settings": Package.WORKERS,
    "telemetry_ingest": Package.WORKERS,
    "telemetry_ingest_liveness": Package.WORKERS,
    "telemetry_ingest_loop": Package.WORKERS,
}
OPERATOR_TOOLS = ("admin.telemetry_dlq", "admin.telemetry_quarantine")
REQUIRED_INGRESS_PENDING = (
    "api.ingestion_dependencies",
    "api.redacted_validation",
    "services.ingress_rate_limit",
)
REQUIRED_CORE_CLASSES = {"Principal": "auth.models", "AuditContext": "domain.audit"}


def home_of(package: Package) -> str:
    return HOMES[package]


def modules_in(source: Path) -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for path in sorted(source.rglob("*.py")):
        parts = path.relative_to(source).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        if parts:
            modules[".".join(parts)] = path
    return modules


def is_package(path: Path) -> bool:
    return path.name == "__init__.py"


def is_empty(path: Path) -> bool:
    return not ast.parse(path.read_text(encoding="utf-8")).body


def imported_modules(root: str, module: str, path: Path) -> Iterator[str]:
    package = module.split(".") if is_package(path) else module.split(".")[:-1]
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = [root, *package[: len(package) - node.level + 1]]
                target = ".".join([*base, node.module] if node.module else base)
            else:
                target = node.module or ""
            yield target
            yield from (f"{target}.{alias.name}" for alias in node.names)


SOURCE_MODULES = {root: modules_in(source) for root, source in SOURCES.items()}


def test_every_module_is_classified() -> None:
    found = {module for modules in SOURCE_MODULES.values() for module in modules}

    assert found, "no module found under packages/*/src"
    assert sorted(found - MODULE_PACKAGES.keys()) == []


def test_no_classified_module_is_missing() -> None:
    found = {module for modules in SOURCE_MODULES.values() for module in modules}

    assert sorted(MODULE_PACKAGES.keys() - found) == []


@pytest.mark.parametrize("module", sorted(MODULE_PACKAGES))
def test_each_module_lives_in_the_package_its_class_names(module: str) -> None:
    home = home_of(MODULE_PACKAGES[module])
    elsewhere = [root for root in SOURCES if root != home and module in SOURCE_MODULES[root]]

    assert module in SOURCE_MODULES[home], f"{module} is not under {home}"
    for root in elsewhere:
        path = SOURCE_MODULES[root][module]
        assert is_package(path) and is_empty(path), f"{module} is also under {root}"


def test_core_imports_only_core_and_neutral_libraries() -> None:
    offenders = [
        f"{module}: {name}"
        for module, path in SOURCE_MODULES["limnopulse_core"].items()
        for name in imported_modules("limnopulse_core", module, path)
        if name.split(".")[0] in CORE_FORBIDDEN_IMPORTS
    ]

    assert SOURCE_MODULES["limnopulse_core"]
    assert offenders == []


def declared_distributions(member: str) -> tuple[str, set[str]]:
    manifest = tomllib.loads(
        (ROOT / "packages" / member / "pyproject.toml").read_text(encoding="utf-8")
    )
    project = manifest["project"]
    return project["name"], {
        requirement.split(">")[0].split("=")[0].split("[")[0].strip().lower()
        for requirement in project["dependencies"]
    }


def test_core_declares_no_web_framework_redis_or_settings_dependency() -> None:
    name, declared = declared_distributions("core")

    assert name == "limnopulse-core"
    assert declared & CORE_FORBIDDEN_DISTRIBUTIONS == set()


def test_workers_declare_only_core_and_pydantic_settings() -> None:
    name, declared = declared_distributions("workers")

    assert name == "limnopulse-workers"
    assert declared == WORKERS_DECLARED_DISTRIBUTIONS


def test_workers_import_only_core_workers_and_neutral_libraries() -> None:
    offenders = [
        f"{module}: {name}"
        for module, path in SOURCE_MODULES["limnopulse_workers"].items()
        for name in imported_modules("limnopulse_workers", module, path)
        if name.split(".")[0] in WORKERS_FORBIDDEN_IMPORTS
    ]

    assert SOURCE_MODULES["limnopulse_workers"]
    assert offenders == []


def test_only_the_workers_package_imports_worker_modules() -> None:
    offenders = [
        f"{root}.{module} -> {name}"
        for root, modules in SOURCE_MODULES.items()
        if root != "limnopulse_workers"
        for module, path in modules.items()
        for name in imported_modules(root, module, path)
        if name.split(".")[0] == "limnopulse_workers"
    ]

    assert offenders == []


def test_worker_modules_follow_the_two_runtime_rule() -> None:
    worker_modules = {
        module
        for module in SOURCE_MODULES["limnopulse_workers"]
        if module.startswith("telemetry_ingest")
    }

    assert worker_modules
    assert worker_modules <= WORKER_RULE_RESULT.keys()
    assert {module: MODULE_PACKAGES[module] for module in WORKER_RULE_RESULT} == WORKER_RULE_RESULT


@pytest.mark.parametrize("module", OPERATOR_TOOLS)
def test_the_operator_tools_live_in_the_workers_package(module: str) -> None:
    assert MODULE_PACKAGES[module] is Package.WORKERS
    assert module in SOURCE_MODULES["limnopulse_workers"]
    assert not (ROOT / "scripts/admin" / f"{module.rpartition('.')[2]}.py").exists()


def test_ingress_modules_stay_in_the_api_until_the_ingress_package_exists() -> None:
    for module in REQUIRED_INGRESS_PENDING:
        assert MODULE_PACKAGES[module] is Package.INGRESS_PENDING, module


@pytest.mark.parametrize(("class_name", "module"), sorted(REQUIRED_CORE_CLASSES.items()))
def test_shared_domain_classes_are_defined_once_in_core(class_name: str, module: str) -> None:
    definitions = [
        (root, name)
        for root, modules in SOURCE_MODULES.items()
        for name, path in modules.items()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.ClassDef) and node.name == class_name
    ]

    assert definitions == [("limnopulse_core", module)]
    assert MODULE_PACKAGES[module] is Package.CORE


@pytest.mark.parametrize("module", ["adapters.aws_clients", "services.ingress_rate_limit"])
def test_settings_free_modules_take_plain_arguments(module: str) -> None:
    root = home_of(MODULE_PACKAGES[module])
    path = SOURCE_MODULES[root][module]
    names = set(imported_modules(root, module, path))

    assert not any(name.startswith("limnopulse_api.core.config") for name in names)
    assert "pydantic_settings" not in {name.split(".")[0] for name in names}
