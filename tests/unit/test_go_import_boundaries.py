import shutil
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

from tests.support.go_sources import MODULE, ROOT, parse_go_file

EVALUATOR = "internal/alertevaluator"
NOTIFICATIONS = "internal/notifications"
METRIC_CATALOG = "internal/metriccatalog"
PROVIDER_CLIENT = "internal/notifications/novu"
COMPOSITION_ROOT = "internal/notifications/relay/compose"
PROVIDER_WORD = "novu"
PROVIDER_WORD_FILES = frozenset(
    {
        "internal/notifications/relay/compose/compose.go",
        "internal/notifications/relay/config/config.go",
        "internal/workerproc/credentials.go",
        "cmd/notification-relay/main.go",
    }
)
DOMAIN_PACKAGES = frozenset({EVALUATOR, NOTIFICATIONS, METRIC_CATALOG})
WORKER_PLUMBING = frozenset({"internal/workerproc", "internal/workerflag", "internal/workercmd"})
ALLOWED_LAYERS: Mapping[str, frozenset[str]] = {
    EVALUATOR: frozenset({METRIC_CATALOG, NOTIFICATIONS, "internal/workerflag"}),
    METRIC_CATALOG: frozenset(),
    NOTIFICATIONS: frozenset({METRIC_CATALOG, "internal/workercmd", "internal/workerflag"}),
    "internal/workercmd": frozenset({"internal/workerflag", "internal/workerproc"}),
    "internal/workerflag": frozenset({"internal/workerproc"}),
    "internal/workermonitor": frozenset({"internal/workerproc"}),
    "internal/workerproc": frozenset(),
}

Edges = Mapping[str, frozenset[str]]


def top_level(package: str) -> str:
    return "/".join(package.split("/")[:2])


def within(package: str, root: str) -> bool:
    return package == root or package.startswith(f"{root}/")


def module_imports(root: Path) -> dict[str, frozenset[str]]:
    found: dict[str, set[str]] = {}
    for path in sorted((root / "internal").rglob("*.go")):
        relative = path.relative_to(root)
        if path.name.endswith("_test.go") or "testdata" in relative.parts:
            continue
        package = relative.parent.as_posix()
        imports = parse_go_file(path, MODULE + package).imports
        found.setdefault(package, set()).update(
            target.removeprefix(MODULE) for target in imports if target.startswith(MODULE)
        )
    return {package: frozenset(targets) for package, targets in found.items()}


def imports_a_cmd_entrypoint(importer: str, target: str) -> bool:
    return within(target, "cmd")


def leaves_its_allowed_layers(importer: str, target: str) -> bool:
    source, destination = top_level(importer), top_level(target)
    return (
        within(target, "internal")
        and source != destination
        and destination not in ALLOWED_LAYERS.get(source, frozenset())
    )


def metric_catalog_is_not_a_leaf(importer: str, target: str) -> bool:
    return (
        within(importer, METRIC_CATALOG)
        and within(target, "internal")
        and not within(target, METRIC_CATALOG)
    )


def evaluator_and_notification_runtime_meet(importer: str, target: str) -> bool:
    if within(importer, NOTIFICATIONS):
        return within(target, EVALUATOR)
    return within(importer, EVALUATOR) and within(target, NOTIFICATIONS) and target != NOTIFICATIONS


def plumbing_reaches_the_domain(importer: str, target: str) -> bool:
    return top_level(importer) in WORKER_PLUMBING and top_level(target) in DOMAIN_PACKAGES


def provider_client_escapes_the_composition_root(importer: str, target: str) -> bool:
    if within(importer, PROVIDER_CLIENT):
        return not within(target, PROVIDER_CLIENT) and target != NOTIFICATIONS
    return within(target, PROVIDER_CLIENT) and not within(importer, COMPOSITION_ROOT)


RULES: Mapping[str, Callable[[str, str], bool]] = {
    "no-cmd-import": imports_a_cmd_entrypoint,
    "allowed-layers": leaves_its_allowed_layers,
    "metriccatalog-leaf": metric_catalog_is_not_a_leaf,
    "evaluator-notifications-apart": evaluator_and_notification_runtime_meet,
    "plumbing-without-domain": plumbing_reaches_the_domain,
    "provider-client-behind-the-composition-root": provider_client_escapes_the_composition_root,
}


def violations(edges: Edges, rule: str | None = None) -> list[str]:
    return [
        f"{importer} -> {target}: {name}"
        for importer, targets in sorted(edges.items())
        for target in sorted(targets)
        for name, forbids in RULES.items()
        if (rule is None or name == rule) and forbids(importer, target)
    ]


def provider_word_leaks(root: Path) -> list[str]:
    leaks: list[str] = []
    for directory in ("cmd", "internal"):
        for path in sorted((root / directory).rglob("*.go")):
            relative = path.relative_to(root).as_posix()
            if path.name.endswith("_test.go") or relative in PROVIDER_WORD_FILES:
                continue
            if within(relative, PROVIDER_CLIENT):
                continue
            if PROVIDER_WORD in path.read_text(encoding="utf-8").lower():
                leaks.append(relative)
    return leaks


EDGES = module_imports(ROOT)


def test_every_internal_package_has_a_rule() -> None:
    assert EDGES
    assert {top_level(package) for package in EDGES} == set(ALLOWED_LAYERS)


def test_every_allowed_layer_is_an_import_the_code_makes() -> None:
    used = {
        (top_level(importer), top_level(target))
        for importer, targets in EDGES.items()
        for target in targets
        if top_level(importer) != top_level(target)
    }
    allowed = {(source, layer) for source, layers in ALLOWED_LAYERS.items() for layer in layers}

    assert allowed == used


@pytest.mark.parametrize("rule", sorted(RULES))
def test_internal_imports_respect_the_rule(rule: str) -> None:
    assert violations(EDGES, rule) == []


def test_the_allow_list_keeps_the_leaves_and_the_plumbing_domain_free() -> None:
    assert ALLOWED_LAYERS[METRIC_CATALOG] == frozenset()
    assert ALLOWED_LAYERS["internal/workerproc"] == frozenset()
    for plumbing in WORKER_PLUMBING:
        assert not ALLOWED_LAYERS[plumbing] & DOMAIN_PACKAGES, plumbing


def test_evaluator_links_only_the_notification_domain_model() -> None:
    evaluator_targets = {
        target
        for importer, targets in EDGES.items()
        if within(importer, EVALUATOR)
        for target in targets
        if within(target, NOTIFICATIONS)
    }

    assert evaluator_targets == {NOTIFICATIONS}
    assert EVALUATOR not in ALLOWED_LAYERS[NOTIFICATIONS]


PLANTED = [
    ("internal/workerproc", "cmd/alert-evaluator", ["no-cmd-import"]),
    ("internal/notifications/relay/dynamo", "cmd/notification-relay", ["no-cmd-import"]),
    ("internal/metriccatalog", "internal/workerproc", ["allowed-layers", "metriccatalog-leaf"]),
    (
        "internal/notifications/relay",
        "internal/alertevaluator",
        ["allowed-layers", "evaluator-notifications-apart"],
    ),
    (
        "internal/notifications",
        "internal/alertevaluator/dynamo",
        ["allowed-layers", "evaluator-notifications-apart"],
    ),
    (
        "internal/alertevaluator/dynamo",
        "internal/notifications/relay",
        ["evaluator-notifications-apart"],
    ),
    (
        "internal/workercmd",
        "internal/notifications",
        ["allowed-layers", "plumbing-without-domain"],
    ),
    (
        "internal/workerflag",
        "internal/metriccatalog",
        ["allowed-layers", "plumbing-without-domain"],
    ),
    (
        "internal/workerproc",
        "internal/alertevaluator/influx",
        ["allowed-layers", "plumbing-without-domain"],
    ),
    ("internal/workermonitor", "internal/workercmd", ["allowed-layers"]),
    (
        "internal/notifications/relay",
        "internal/notifications/novu",
        ["provider-client-behind-the-composition-root"],
    ),
    (
        "internal/notifications/novu",
        "internal/notifications/relay",
        ["provider-client-behind-the-composition-root"],
    ),
]


@pytest.mark.parametrize(
    ("importer", "target", "rules"), PLANTED, ids=[f"{i}->{t}" for i, t, _ in PLANTED]
)
def test_a_planted_forbidden_import_fails_the_checker(
    tmp_path: Path, importer: str, target: str, rules: list[str]
) -> None:
    shutil.copytree(ROOT / "internal", tmp_path / "internal")
    package = tmp_path / importer
    production = next(
        path for path in sorted(package.glob("*.go")) if not path.name.endswith("_test.go")
    )
    declared = parse_go_file(production, MODULE + importer).code.split("package ", 1)[1].split()[0]
    (package / "planted.go").write_text(
        f'package {declared}\n\nimport (\n\t"fmt"\n\n\tplanted "{MODULE}{target}"\n)\n\n'
        "var _ = fmt.Sprint\nvar _ = planted.Planted\n",
        encoding="utf-8",
    )

    planted = module_imports(tmp_path)

    assert violations(EDGES) == []
    assert violations(planted) == [f"{importer} -> {target}: {rule}" for rule in rules]


def test_the_provider_name_stays_in_its_client_and_composition() -> None:
    assert provider_word_leaks(ROOT) == []


@pytest.mark.parametrize(
    "planted",
    (
        "internal/notifications/relay/planted.go",
        "internal/notifications/planted.go",
        "cmd/alert-evaluator/planted.go",
    ),
)
def test_a_planted_provider_name_fails_the_checker(tmp_path: Path, planted: str) -> None:
    for directory in ("cmd", "internal"):
        shutil.copytree(ROOT / directory, tmp_path / directory)
    (tmp_path / planted).write_text('package planted\n\nconst name = "NoVu"\n', encoding="utf-8")

    assert provider_word_leaks(tmp_path) == [planted]
