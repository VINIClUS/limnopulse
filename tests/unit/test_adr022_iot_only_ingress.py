import ast
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_core.domain.ingestion import IngressFailureCategory, IngressQueueMessage
from limnopulse_workers.services.ingest_processor import IngestMessageProcessor
from tests.support.ingestion_contract_kits import RECEIVED, envelope

ROOT = Path(__file__).resolve().parents[2]
IMPORT_ROOTS = ("packages", "scripts", "ops")
REMOVED_PACKAGE = "limnopulse_ingress"
DYNAMIC_IMPORTS = frozenset({"import_module", "__import__"})
REMOVED_REFERENCES = ("Dockerfile.ingress", "packages/ingress", "limnopulse-ingress")
REMOVED_LITERALS = ("https_direct", "lpi_")
INGEST_PREFIX = "/ingest"
INGEST_CREDENTIAL_SEGMENT = "ingest-credentials"


def python_files(root: Path) -> Iterator[Path]:
    for name in IMPORT_ROOTS:
        base = root / name
        if base.is_dir():
            yield from sorted(base.rglob("*.py"))


def imports_removed_package(path: Path) -> bool:
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            targets = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            targets = [node.module or ""]
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute | ast.Name)
            and (node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id)
            in DYNAMIC_IMPORTS
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            targets = [node.args[0].value]
        else:
            continue
        if any(target.split(".")[0] == REMOVED_PACKAGE for target in targets):
            return True
    return False


def importers_of_the_removed_package(root: Path) -> list[str]:
    return [
        path.relative_to(root).as_posix()
        for path in python_files(root)
        if imports_removed_package(path)
    ]


def strings_in(document: Any) -> Iterator[str]:
    if isinstance(document, str):
        yield document
    elif isinstance(document, dict):
        for key, value in document.items():
            yield from strings_in(key)
            yield from strings_in(value)
    elif isinstance(document, list):
        for item in document:
            yield from strings_in(item)


def ingress_in_image_matrices(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in sorted((root / ".github" / "workflows").glob("*.y*ml")):
        document = yaml.load(path.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        stack = [document]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                stack.extend(node.values())
            elif isinstance(node, list):
                if "ingress" in node:
                    offenders.append(path.name)
                stack.extend(node)
        if any(
            reference in text for text in strings_in(document) for reference in REMOVED_REFERENCES
        ):
            offenders.append(path.name)
    return sorted(set(offenders))


def ingress_in_compose(root: Path) -> list[str]:
    services = yaml.safe_load((root / "compose.yaml").read_text(encoding="utf-8"))["services"]
    return [name for name in services if name == "ingress" or name.endswith("-ingress")]


def removed_ingress_artifacts(root: Path) -> list[str]:
    return [
        relative
        for relative in ("packages/ingress", "Dockerfile.ingress")
        if (root / relative).exists()
    ]


def mounted_ingest_paths(app: FastAPI) -> list[str]:
    paths = {getattr(route, "path", "") for route in app.routes}
    paths |= set(app.openapi()["paths"])
    return sorted(
        path
        for path in paths
        if path.startswith(INGEST_PREFIX) or INGEST_CREDENTIAL_SEGMENT in path
    )


def removed_literals(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in sorted((root / "packages").glob("*/src/**/*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and any(literal in node.value for literal in REMOVED_LITERALS)
            ):
                offenders.append(f"{path.relative_to(root).as_posix()}:{node.lineno}")
    return offenders


@pytest.fixture
def clean_tree(tmp_path: Path) -> Path:
    for name in ("compose.yaml",):
        shutil.copy(ROOT / name, tmp_path / name)
    shutil.copytree(ROOT / ".github" / "workflows", tmp_path / ".github" / "workflows")
    for name in IMPORT_ROOTS:
        (tmp_path / name).mkdir()
    (tmp_path / "packages" / "core").mkdir()
    (tmp_path / "packages" / "core" / "src").mkdir()
    (tmp_path / "packages" / "core" / "src" / "clean.py").write_text(
        'import json\n\nVALUE = "mqtt_direct"\n', encoding="utf-8"
    )
    return tmp_path


def test_the_ingress_package_and_image_are_gone() -> None:
    assert removed_ingress_artifacts(ROOT) == []


def test_a_planted_ingress_package_or_dockerfile_is_caught(clean_tree: Path) -> None:
    assert removed_ingress_artifacts(clean_tree) == []

    (clean_tree / "packages" / "ingress").mkdir()
    (clean_tree / "Dockerfile.ingress").write_text("FROM scratch\n", encoding="utf-8")

    assert removed_ingress_artifacts(clean_tree) == ["packages/ingress", "Dockerfile.ingress"]


def test_nothing_imports_the_removed_ingress_package() -> None:
    assert importers_of_the_removed_package(ROOT) == []


@pytest.mark.parametrize(
    "source",
    [
        "import limnopulse_ingress\n",
        "import limnopulse_ingress.main as ingress\n",
        "from limnopulse_ingress.settings import IngressSettings\n",
        "import importlib\nimportlib.import_module('limnopulse_ingress.main')\n",
        "__import__('limnopulse_ingress')\n",
    ],
)
def test_a_planted_ingress_import_is_caught(clean_tree: Path, source: str) -> None:
    assert importers_of_the_removed_package(clean_tree) == []

    for name in IMPORT_ROOTS:
        planted = clean_tree / name / "planted.py"
        planted.write_text(source, encoding="utf-8")
        assert importers_of_the_removed_package(clean_tree) == [f"{name}/planted.py"]
        planted.unlink()


def test_no_workflow_builds_scans_or_publishes_an_ingress_image() -> None:
    assert ingress_in_image_matrices(ROOT) == []


def test_a_planted_ingress_matrix_entry_is_caught(clean_tree: Path) -> None:
    assert ingress_in_image_matrices(clean_tree) == []

    build = clean_tree / ".github" / "workflows" / "build.yml"
    build.write_text(
        build.read_text(encoding="utf-8").replace(
            "          - api\n", "          - api\n          - ingress\n"
        ),
        encoding="utf-8",
    )

    assert ingress_in_image_matrices(clean_tree) == ["build.yml"]


def test_a_planted_ingress_image_reference_is_caught(clean_tree: Path) -> None:
    trivy = clean_tree / ".github" / "workflows" / "trivy.yml"
    document = yaml.load(trivy.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
    document["env"] = {"IMAGE_FILE": "Dockerfile.ingress"}
    trivy.write_text(yaml.safe_dump(document), encoding="utf-8")

    assert ingress_in_image_matrices(clean_tree) == ["trivy.yml"]


def test_compose_declares_no_ingress_service() -> None:
    assert ingress_in_compose(ROOT) == []


def test_a_planted_ingress_compose_service_is_caught(clean_tree: Path) -> None:
    assert ingress_in_compose(clean_tree) == []

    compose = clean_tree / "compose.yaml"
    document = yaml.safe_load(compose.read_text(encoding="utf-8"))
    document["services"]["ingress"] = {"build": {"dockerfile": "Dockerfile.ingress"}}
    compose.write_text(yaml.safe_dump(document), encoding="utf-8")

    assert ingress_in_compose(clean_tree) == ["ingress"]


def test_the_api_mounts_no_ingest_route() -> None:
    app = create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))

    assert mounted_ingest_paths(app) == []


def test_a_planted_ingest_route_is_caught() -> None:
    app = FastAPI()
    assert mounted_ingest_paths(app) == []

    @app.post("/ingest/v2/observations")
    async def ingest() -> dict[str, str]:
        return {}

    @app.get("/v2/tenants/{tenant_id}/integration-accounts/{account}/ingest-credentials")
    async def credentials(tenant_id: str, account: str) -> dict[str, str]:
        return {}

    assert mounted_ingest_paths(app) == [
        "/ingest/v2/observations",
        "/v2/tenants/{tenant_id}/integration-accounts/{account}/ingest-credentials",
    ]


def test_no_source_string_names_https_direct_or_an_ingest_token_prefix() -> None:
    assert removed_literals(ROOT) == []


@pytest.mark.parametrize(
    "source",
    [
        "VALUE = 'https_direct'\n",
        "VALUE = 'lpi_ic_aaaaaaaa'\n",
        "VALUE = 'prefix-https_direct-suffix'\n",
        "VALUE = f'{ROOT}/lpi_'\n",
        "def f() -> None:\n    return None\n\n\nVALUE = ('a', 'https_direct')\n",
    ],
)
def test_a_planted_removed_literal_is_caught(clean_tree: Path, source: str) -> None:
    assert removed_literals(clean_tree) == []

    planted = clean_tree / "packages" / "core" / "src" / "planted.py"
    planted.write_text(source, encoding="utf-8")

    offenders = removed_literals(clean_tree)
    assert len(offenders) == 1
    assert offenders[0].startswith("packages/core/src/planted.py:")


def test_removed_literals_in_comments_are_not_strings(clean_tree: Path) -> None:
    source = clean_tree / "packages" / "core" / "src" / "planted.py"
    source.write_text("VALUE = 1  # https_direct lpi_\n", encoding="utf-8")

    assert removed_literals(clean_tree) == []


REPLAY_OF = "ing_" + "9" * 32


class _EveryIngressCompleted:
    async def is_completed(self, ingress_id: str) -> bool:
        return True


def _processor() -> IngestMessageProcessor:
    unused: Any = object()
    return IngestMessageProcessor(
        mapping=unused,
        pipeline=unused,
        quarantine=unused,
        state=_EveryIngressCompleted(),
        metrics=unused,
        clock=lambda: RECEIVED,
        provider=unused,
    )


def _message(body: str) -> IngressQueueMessage:
    return IngressQueueMessage(
        message_id="msg-1",
        receipt_handle="rh-1",
        body=body,
        receive_count=1,
        sent_at=RECEIVED,
    )


@pytest.mark.asyncio
async def test_the_worker_accepts_a_telemetry_ingress_message_only_from_a_replay() -> None:
    replay = envelope(replay=True, replay_of=REPLAY_OF)
    forged = envelope()

    accepted = await _processor().process(_message(replay.to_json()))
    refused = await _processor().process(_message(forged.to_json()))

    assert accepted.category is IngressFailureCategory.DUPLICATE
    assert refused.category is IngressFailureCategory.ENVELOPE_INVALID
    assert refused.action == "visibility"


@pytest.mark.asyncio
async def test_a_replay_flag_cleared_on_the_wire_is_refused() -> None:
    body = (
        envelope(replay=True, replay_of=REPLAY_OF)
        .to_json()
        .replace('"replay":true', '"replay":false')
    )
    assert '"replay":false' in body

    decision = await _processor().process(_message(body))

    assert decision.category is IngressFailureCategory.ENVELOPE_INVALID
