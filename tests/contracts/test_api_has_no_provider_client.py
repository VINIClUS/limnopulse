import ast
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.support.package_imports import imported_modules, modules_in, package_sources

SOURCES = package_sources()
API_ROOT = "limnopulse_api"
PROVIDER_CLIENT_ADAPTER = "limnopulse_core.adapters.aws_iot"
PROVIDER_NAMING_ADAPTER = "limnopulse_core.adapters.aws_iot_naming"
COMPOSITION_ROOT = "limnopulse_api.main"
PROVIDER_SDK_PREFIXES = ("types_boto3_iot", "mypy_boto3_iot", "boto3_stubs.iot")
CLIENT_FACTORIES = frozenset({"client", "resource"})


def _known_modules(api_source: Path) -> dict[str, Path]:
    known: dict[str, Path] = {}
    for root, source in SOURCES.items():
        if root != API_ROOT:
            known.update(modules_in(source))
    known.update(modules_in(api_source))
    return known


def _owner(target: str, known: dict[str, Path]) -> str | None:
    parts = target.split(".")
    while parts:
        candidate = ".".join(parts)
        if candidate in known:
            return candidate
        parts.pop()
    return None


def api_closure(api_source: Path) -> dict[str, Path]:
    known = _known_modules(api_source)
    pending = [name for name in known if name.split(".")[0] == API_ROOT]
    reached: dict[str, Path] = {}
    while pending:
        module = pending.pop()
        if module in reached:
            continue
        reached[module] = known[module]
        for target in imported_modules(module, known[module]):
            owner = _owner(target, known)
            if owner is not None and owner not in reached:
                pending.append(owner)
    return reached


def _names_provider(target: str) -> bool:
    tokens = {token for part in target.split(".") for token in part.split("_")}
    return "iot" in tokens


def _service_name(call: ast.Call) -> ast.expr | None:
    for keyword in call.keywords:
        if keyword.arg == "service_name":
            return keyword.value
    return call.args[0] if call.args else None


def _client_calls(path: Path) -> Iterator[tuple[int, str | None]]:
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if not isinstance(node, ast.Call):
            continue
        name = node.func.attr if isinstance(node.func, ast.Attribute) else None
        if name not in CLIENT_FACTORIES:
            continue
        service = _service_name(node)
        if isinstance(service, ast.Constant) and isinstance(service.value, str):
            yield node.lineno, service.value
        else:
            yield node.lineno, None


def provider_client_calls(closure: dict[str, Path]) -> list[str]:
    return sorted(
        f"{module}:{line}: {service}"
        for module, path in closure.items()
        for line, service in _client_calls(path)
        if service is None or service.lower().startswith("iot")
    )


def provider_sdk_imports(closure: dict[str, Path]) -> list[str]:
    return sorted(
        f"{module}: {target}"
        for module, path in closure.items()
        for target in imported_modules(module, path)
        if target.startswith(PROVIDER_SDK_PREFIXES)
    )


def provider_named_imports(closure: dict[str, Path]) -> set[tuple[str, str]]:
    known = _known_modules(SOURCES[API_ROOT])
    found: set[tuple[str, str]] = set()
    for module, path in closure.items():
        for target in imported_modules(module, path):
            owner = _owner(target, known) or target
            if _names_provider(owner):
                found.add((module, owner))
    return found


def test_the_api_closure_covers_its_composition_root_and_core() -> None:
    closure = api_closure(SOURCES[API_ROOT])

    assert COMPOSITION_ROOT in closure
    assert "limnopulse_core.services.device_provisioning" in closure
    assert "limnopulse_api.api.v2.routers.device_credentials" in closure


def test_the_api_never_builds_a_provider_client() -> None:
    assert provider_client_calls(api_closure(SOURCES[API_ROOT])) == []


def test_the_api_imports_no_provider_sdk() -> None:
    assert provider_sdk_imports(api_closure(SOURCES[API_ROOT])) == []


def test_the_api_never_reaches_the_provider_client_adapter_or_a_worker() -> None:
    closure = api_closure(SOURCES[API_ROOT])

    assert PROVIDER_CLIENT_ADAPTER not in closure
    assert [name for name in closure if name.split(".")[0] == "limnopulse_workers"] == []


def test_only_the_composition_root_names_the_provider_naming_adapter() -> None:
    assert provider_named_imports(api_closure(SOURCES[API_ROOT])) == {
        (COMPOSITION_ROOT, PROVIDER_NAMING_ADAPTER)
    }


def test_the_provider_naming_adapter_builds_no_client() -> None:
    closure = api_closure(SOURCES[API_ROOT])

    assert list(_client_calls(closure[PROVIDER_NAMING_ADAPTER])) == []


def _planted(tmp_path: Path, text: str) -> Path:
    scratch = tmp_path / API_ROOT
    shutil.copytree(SOURCES[API_ROOT], scratch, ignore=shutil.ignore_patterns("__pycache__"))
    (scratch / "planted.py").write_text(text, encoding="utf-8")
    return scratch


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ('import boto3\n\nboto3.client("iot")\n', "limnopulse_api.planted:3: iot"),
        (
            'import boto3\n\nboto3.client(service_name="iot-data")\n',
            "limnopulse_api.planted:3: iot-data",
        ),
        ("import boto3\n\nNAME = 'iot'\nboto3.client(NAME)\n", "limnopulse_api.planted:4: None"),
        (
            "import boto3\n\nboto3.session.Session().resource('iot')\n",
            "limnopulse_api.planted:3: iot",
        ),
    ],
)
def test_a_planted_provider_client_fails(tmp_path: Path, text: str, expected: str) -> None:
    assert provider_client_calls(api_closure(_planted(tmp_path, text))) == [expected]


@pytest.mark.parametrize(
    "text",
    [
        "from types_boto3_iot.client import IoTClient\n",
        "import mypy_boto3_iot\n",
    ],
)
def test_a_planted_provider_sdk_import_fails(tmp_path: Path, text: str) -> None:
    assert provider_sdk_imports(api_closure(_planted(tmp_path, text)))


def test_a_planted_provider_adapter_import_reaches_the_client_adapter(tmp_path: Path) -> None:
    closure = api_closure(
        _planted(
            tmp_path, "from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider\n"
        )
    )

    assert PROVIDER_CLIENT_ADAPTER in closure


def test_a_planted_naming_import_outside_the_composition_root_fails(tmp_path: Path) -> None:
    closure = api_closure(
        _planted(
            tmp_path, "from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming\n"
        )
    )

    assert ("limnopulse_api.planted", PROVIDER_NAMING_ADAPTER) in provider_named_imports(closure)
