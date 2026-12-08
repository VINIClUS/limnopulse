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
    "limnopulse_ingress": ROOT / "packages/ingress/src/limnopulse_ingress",
    "limnopulse_workers": ROOT / "packages/workers/src/limnopulse_workers",
}
HOMES = {
    Package.CORE: "limnopulse_core",
    Package.API: "limnopulse_api",
    Package.INGRESS: "limnopulse_ingress",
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
INGRESS_FORBIDDEN_IMPORTS = frozenset({"redis", "limnopulse_api", "limnopulse_workers"})
INGRESS_DECLARED_DISTRIBUTIONS = frozenset(
    {"limnopulse-core", "fastapi", "uvicorn", "pydantic-settings"}
)
WORKER_RULE_RESULT = {
    "limnopulse_workers.services.ingest_processor": Package.WORKERS,
    "limnopulse_workers.services.ingest_state": Package.WORKERS,
    "limnopulse_workers.services.telemetry_pipeline": Package.WORKERS,
    "limnopulse_workers.settings": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest_liveness": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest_loop": Package.WORKERS,
}
OPERATOR_TOOLS = (
    "limnopulse_workers.admin.telemetry_dlq",
    "limnopulse_workers.admin.telemetry_quarantine",
)
REQUIRED_INGRESS = (
    "limnopulse_ingress.adapters.dynamodb_ingress_receipts",
    "limnopulse_ingress.api.health",
    "limnopulse_ingress.api.ingest_v2",
    "limnopulse_ingress.api.ingestion_dependencies",
    "limnopulse_ingress.api.redacted_validation",
    "limnopulse_ingress.main",
    "limnopulse_ingress.services.connector_auth",
    "limnopulse_ingress.services.ingestion",
    "limnopulse_ingress.services.ingress_entitlements",
    "limnopulse_ingress.services.ingress_rate_limit",
    "limnopulse_ingress.settings",
)
REMOVED_FROM_API = (
    "limnopulse_api.adapters.dynamodb_ingress_receipts",
    "limnopulse_api.api.ingest_v2",
    "limnopulse_api.api.ingestion_dependencies",
    "limnopulse_api.services.connector_auth",
    "limnopulse_api.services.ingestion",
    "limnopulse_api.services.ingress_entitlements",
    "limnopulse_api.services.ingress_rate_limit",
)
REQUIRED_CORE_CLASSES = {
    "Principal": "limnopulse_core.auth.models",
    "AuditContext": "limnopulse_core.domain.audit",
}


def home_of(package: Package) -> str:
    return HOMES[package]


def modules_in(source: Path) -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for path in sorted(source.rglob("*.py")):
        parts = path.relative_to(source).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        if parts:
            modules[".".join((source.name, *parts))] = path
    return modules


def is_package(path: Path) -> bool:
    return path.name == "__init__.py"


def imported_modules(module: str, path: Path) -> Iterator[str]:
    package = module.split(".") if is_package(path) else module.split(".")[:-1]
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package[: len(package) - node.level + 1]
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

    assert module.split(".")[0] == home, f"{module} is not under {home}"
    assert module in SOURCE_MODULES[home], f"{module} is not under {home}"


def test_core_imports_only_core_and_neutral_libraries() -> None:
    offenders = [
        f"{module}: {name}"
        for module, path in SOURCE_MODULES["limnopulse_core"].items()
        for name in imported_modules(module, path)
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
        for name in imported_modules(module, path)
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
        for name in imported_modules(module, path)
        if name.split(".")[0] == "limnopulse_workers"
    ]

    assert offenders == []


def test_ingress_declares_only_core_fastapi_uvicorn_and_pydantic_settings() -> None:
    name, declared = declared_distributions("ingress")

    assert name == "limnopulse-ingress"
    assert declared == INGRESS_DECLARED_DISTRIBUTIONS


def test_ingress_imports_no_api_workers_or_redis() -> None:
    offenders = [
        f"{module}: {name}"
        for module, path in SOURCE_MODULES["limnopulse_ingress"].items()
        for name in imported_modules(module, path)
        if name.split(".")[0] in INGRESS_FORBIDDEN_IMPORTS
    ]

    assert SOURCE_MODULES["limnopulse_ingress"]
    assert offenders == []


def test_only_the_ingress_package_imports_ingress_modules() -> None:
    offenders = [
        f"{module} -> {name}"
        for root, modules in SOURCE_MODULES.items()
        if root != "limnopulse_ingress"
        for module, path in modules.items()
        for name in imported_modules(module, path)
        if name.split(".")[0] == "limnopulse_ingress"
    ]

    assert offenders == []


@pytest.mark.parametrize("module", REQUIRED_INGRESS)
def test_the_ingress_data_plane_lives_in_the_ingress_package(module: str) -> None:
    assert MODULE_PACKAGES[module] is Package.INGRESS
    assert module in SOURCE_MODULES["limnopulse_ingress"]


@pytest.mark.parametrize("module", REMOVED_FROM_API)
def test_the_ingress_modules_left_the_api_package(module: str) -> None:
    assert module not in SOURCE_MODULES["limnopulse_api"]
    assert module not in MODULE_PACKAGES


def test_worker_modules_follow_the_two_runtime_rule() -> None:
    worker_modules = {
        module
        for module in SOURCE_MODULES["limnopulse_workers"]
        if module.startswith("limnopulse_workers.telemetry_ingest")
    }

    assert worker_modules
    assert worker_modules <= WORKER_RULE_RESULT.keys()
    assert {module: MODULE_PACKAGES[module] for module in WORKER_RULE_RESULT} == WORKER_RULE_RESULT


@pytest.mark.parametrize("module", OPERATOR_TOOLS)
def test_the_operator_tools_live_in_the_workers_package(module: str) -> None:
    assert MODULE_PACKAGES[module] is Package.WORKERS
    assert module in SOURCE_MODULES["limnopulse_workers"]
    assert not (ROOT / "scripts/admin" / f"{module.rpartition('.')[2]}.py").exists()


@pytest.mark.parametrize(("class_name", "module"), sorted(REQUIRED_CORE_CLASSES.items()))
def test_shared_domain_classes_are_defined_once_in_core(class_name: str, module: str) -> None:
    definitions = [
        name
        for modules in SOURCE_MODULES.values()
        for name, path in modules.items()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.ClassDef) and node.name == class_name
    ]

    assert definitions == [module]
    assert MODULE_PACKAGES[module] is Package.CORE


@pytest.mark.parametrize(
    "module",
    ["limnopulse_core.adapters.aws_clients", "limnopulse_ingress.services.ingress_rate_limit"],
)
def test_settings_free_modules_take_plain_arguments(module: str) -> None:
    path = SOURCE_MODULES[home_of(MODULE_PACKAGES[module])][module]
    names = set(imported_modules(module, path))

    assert not any(name.endswith((".config", ".settings")) for name in names)
    assert "pydantic_settings" not in {name.split(".")[0] for name in names}
