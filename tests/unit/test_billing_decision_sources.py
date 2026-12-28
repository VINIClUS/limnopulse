import ast
import shutil
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from tests.support.go_sources import MODULE, ROOT, closure_files, parse_go_file
from tests.support.package_imports import imported_modules, modules_in, package_sources

SOURCES = package_sources()
DECIDING_MODULES = (
    "limnopulse_core.domain.entitlement_decisions",
    "limnopulse_core.domain.sms_budget",
    "limnopulse_core.adapters.dynamodb_entitlements",
    "limnopulse_core.adapters.dynamodb_quota",
    "limnopulse_core.adapters.dynamodb_sms_budget",
    "limnopulse_core.adapters.entitlement_lookup",
    "limnopulse_workers.services.suspension_gate",
)
NETWORK_CLIENTS = frozenset(
    {"aiohttp", "http", "httpx", "requests", "socket", "stripe", "urllib", "urllib3", "websockets"}
)
CACHES = frozenset({"cachetools", "functools.cache", "functools.lru_cache", "redis"})
GO_HTTP_FILES = frozenset(
    {"internal/notifications/novu/client.go", "internal/workermonitor/kubernetes.go"}
)
BILLING_WORDS = ("billing", "entitle", "quota")
RECORD_MODULE_WORDS = ("billing", "entitle", "quota", "usage", "sms_budget", "plan_change")
DELETES = frozenset({"delete_item", "batch_write_item", "Delete", "DeleteRequest"})


def python_modules() -> dict[str, Path]:
    return {name: path for source in SOURCES.values() for name, path in modules_in(source).items()}


def reached(entry: str, modules: Mapping[str, Path]) -> set[str]:
    seen: set[str] = set()
    pending = [entry]
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        if name in modules:
            pending.extend(imported_modules(name, modules[name]))
    return seen


def reached_among(entry: str, modules: Mapping[str, Path], wanted: frozenset[str]) -> list[str]:
    return sorted(
        found
        for found in reached(entry, modules)
        if any(found == name or found.startswith(f"{name}.") for name in wanted)
    )


@pytest.mark.parametrize("entry", DECIDING_MODULES)
def test_no_entitlement_decision_reaches_a_network_client(entry: str) -> None:
    modules = python_modules()

    assert entry in modules
    assert reached_among(entry, modules, NETWORK_CLIENTS) == []


@pytest.mark.parametrize("entry", DECIDING_MODULES)
def test_no_entitlement_is_kept_in_a_cache(entry: str) -> None:
    assert reached_among(entry, python_modules(), CACHES) == []


@pytest.mark.parametrize(
    ("line", "wanted"),
    [("import httpx", NETWORK_CLIENTS), ("from functools import lru_cache", CACHES)],
)
def test_a_client_or_a_cache_planted_behind_a_decision_is_found(
    line: str, wanted: frozenset[str], tmp_path: Path
) -> None:
    modules = python_modules()
    planted = tmp_path / "plans.py"
    planted.write_text(f"{line}\n", encoding="utf-8")

    found = reached_among(
        "limnopulse_core.adapters.dynamodb_quota",
        {**modules, "limnopulse_core.domain.plans": planted},
        wanted,
    )

    assert found


def go_http_files(root: Path) -> set[str]:
    return {
        path.relative_to(root).as_posix()
        for directory in ("cmd", "internal")
        for path in sorted((root / directory).rglob("*.go"))
        if not path.name.endswith("_test.go")
        and "net/http" in parse_go_file(path, MODULE + directory).imports
    }


def test_the_dispatch_of_a_notification_calls_only_its_provider() -> None:
    assert go_http_files(ROOT) == GO_HTTP_FILES


def test_a_planted_http_call_in_the_dispatch_is_found(tmp_path: Path) -> None:
    for directory in ("cmd", "internal"):
        shutil.copytree(ROOT / directory, tmp_path / directory)
    (tmp_path / "internal/notifications/rates.go").write_text(
        'package notifications\n\nimport "net/http"\n\nvar rates = http.DefaultClient\n',
        encoding="utf-8",
    )

    assert go_http_files(tmp_path) - GO_HTTP_FILES == {"internal/notifications/rates.go"}


def billing_mentions(code: str) -> list[str]:
    return [word for word in BILLING_WORDS if word in code.casefold()]


def test_the_alert_evaluator_does_not_read_the_billing_status() -> None:
    files = [
        *closure_files("cmd/alert-evaluator"),
        *(
            parse_go_file(path, MODULE + "internal/alertevaluator")
            for path in sorted((ROOT / "internal/alertevaluator").rglob("*.go"))
            if not path.name.endswith("_test.go")
        ),
    ]
    evaluated = [file for file in files if not file.package.endswith("internal/notifications")]

    assert evaluated
    assert {str(file.path): billing_mentions(file.code) for file in evaluated} == {
        str(file.path): [] for file in evaluated
    }
    assert billing_mentions('key := "BILLING#ENTITLEMENTS"') == ["billing", "entitle"]


def deletes_in(source: str) -> list[str]:
    def names(node: ast.AST) -> Iterator[str]:
        if isinstance(node, ast.Attribute):
            yield node.attr
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.value

    return sorted(
        name for node in ast.walk(ast.parse(source)) for name in names(node) if name in DELETES
    )


def record_modules() -> dict[str, Path]:
    return {
        name: path
        for name, path in python_modules().items()
        if any(word in name for word in RECORD_MODULE_WORDS)
    }


def test_no_billing_module_deletes_a_record() -> None:
    modules = record_modules()

    assert {
        "limnopulse_core.adapters.dynamodb_billing",
        "limnopulse_core.adapters.dynamodb_usage",
        "limnopulse_workers.admin.billing",
        "limnopulse_workers.services.billing_reconciler",
    } <= set(modules)
    offenders = {
        name: deletes_in(path.read_text(encoding="utf-8")) for name, path in modules.items()
    }
    assert {name: found for name, found in offenders.items() if found} == {}


@pytest.mark.parametrize(
    "line", ["store.client.delete_item(**key)", 'actions = [{"Delete": {"Key": key}}]']
)
def test_a_planted_delete_is_found(line: str) -> None:
    assert len(deletes_in(line)) == 1
