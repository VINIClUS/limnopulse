import ast

import pytest

from scripts.dev.package_manifest import MODULE_PACKAGES, Package
from tests.support.package_imports import ROOT, imported_modules, modules_in, package_sources

HOMES = {
    Package.CORE: "limnopulse_core",
    Package.API: "limnopulse_api",
    Package.INGRESS: "limnopulse_ingress",
    Package.WORKERS: "limnopulse_workers",
}
WORKER_RULE_RESULT = {
    "limnopulse_workers.services.ingest_processor": Package.WORKERS,
    "limnopulse_workers.services.ingest_state": Package.WORKERS,
    "limnopulse_workers.services.telemetry_pipeline": Package.WORKERS,
    "limnopulse_workers.settings": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest_liveness": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest_loop": Package.WORKERS,
    "limnopulse_workers.telemetry_ingest_limits": Package.WORKERS,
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


SOURCE_MODULES = {root: modules_in(source) for root, source in package_sources().items()}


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
