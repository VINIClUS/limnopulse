import ast
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
WORKERS = "packages/workers/src/limnopulse_workers"
CORE = "packages/core/src/limnopulse_core"
STREAM = "packages/stream/src"
TELEMETRY_PATH_FILES = (
    f"{WORKERS}/services/ingest_processor.py",
    f"{WORKERS}/services/keyed_retry.py",
    f"{WORKERS}/services/ingest_state.py",
    f"{WORKERS}/telemetry_composition.py",
    f"{WORKERS}/admin/telemetry_replay.py",
    f"{WORKERS}/admin/telemetry_quarantine.py",
)
SQS_NAMES = frozenset({"SqsWorkQueue", "WorkQueueMessage", "WorkQueueError", "work_queue"})
FLINK_ROOTS = frozenset({"pyflink", "py4j"})
DYNAMIC_IMPORTS = frozenset({"import_module", "__import__"})
CLIENT_BUILDERS = frozenset({"client", "resource"})
KINESIS_CLIENT_HOMES = (
    f"{WORKERS}/settings.py",
    f"{WORKERS}/telemetry_composition.py",
    f"{WORKERS}/admin/",
    f"{CORE}/adapters/",
)
STREAM_FREE_ZONES = (f"{CORE}/domain", "packages/api/src/limnopulse_api/api/v2")
STREAM_PROVIDER_WORDS = ("kinesis", "firehose", "flink")
PROCESSOR_NAMES = frozenset(
    {
        "IngestMessageProcessor",
        "ProviderIngress",
        "RetryPolicy",
        "IngestStateService",
        "TelemetryPipeline",
        "RecordProcessor",
    }
)
DELEGATED_CALLS = frozenset({"on_record", "on_timer"})
PROCESSOR_MODULE = "limnopulse_workers.services.ingest_processor"


def parse(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def python_files(root: Path, *relatives: str) -> Iterator[Path]:
    for relative in relatives:
        base = root / relative
        if base.is_file():
            yield base
        elif base.is_dir():
            yield from sorted(
                path
                for path in base.rglob("*.py")
                if not any(part.startswith(".") for part in path.relative_to(base).parts)
            )


def relative(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def imported_modules(tree: ast.AST) -> Iterator[tuple[int, str]]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom):
            yield node.lineno, node.module or ""
        elif (
            isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Attribute) and node.func.attr in DYNAMIC_IMPORTS)
                or (isinstance(node.func, ast.Name) and node.func.id in DYNAMIC_IMPORTS)
            )
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            yield node.lineno, node.args[0].value


def tokens(tree: ast.AST) -> Iterator[tuple[int, str]]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            yield node.lineno, node.id
        elif isinstance(node, ast.Attribute):
            yield node.lineno, node.attr
        elif isinstance(node, ast.alias):
            yield node.lineno, node.name
        elif isinstance(node, ast.ImportFrom):
            yield node.lineno, node.module or ""
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.lineno, node.value
        elif isinstance(node, ast.arg):
            yield node.lineno, node.arg
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            yield node.lineno, node.name
        elif isinstance(node, ast.keyword) and node.arg:
            yield getattr(node.value, "lineno", 0), node.arg


def sqs_references(root: Path) -> list[str]:
    offenders: list[str] = []
    files = [*python_files(root, STREAM), *python_files(root, *TELEMETRY_PATH_FILES)]
    for path in files:
        for line, token in tokens(parse(path)):
            words = {part for part in token.replace("/", ".").split(".")}
            if "sqs" in token.lower() or words & SQS_NAMES:
                offenders.append(f"{relative(root, path)}:{line}: {token}")
    return sorted(set(offenders))


def flink_imports_outside_the_stream_package(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in python_files(root, "packages", "scripts", "ops"):
        if relative(root, path).startswith(f"{STREAM}/"):
            continue
        for line, module in imported_modules(parse(path)):
            if module.split(".")[0] in FLINK_ROOTS:
                offenders.append(f"{relative(root, path)}:{line}: {module}")
    return offenders


def builds_a_kinesis_client(node: ast.Call) -> bool:
    func = node.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
    if name not in CLIENT_BUILDERS:
        return False
    values = [*node.args, *(keyword.value for keyword in node.keywords)]
    return any(isinstance(value, ast.Constant) and value.value == "kinesis" for value in values)


def kinesis_clients_outside_their_homes(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in python_files(root, "packages"):
        name = relative(root, path)
        if "/src/" not in name or any(name.startswith(home) for home in KINESIS_CLIENT_HOMES):
            continue
        for node in ast.walk(parse(path)):
            if isinstance(node, ast.Call) and builds_a_kinesis_client(node):
                offenders.append(f"{name}:{node.lineno}")
    return offenders


def stream_providers_in_the_neutral_zones(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in python_files(root, *STREAM_FREE_ZONES):
        for line, token in tokens(parse(path)):
            lowered = token.lower()
            if any(word in lowered for word in STREAM_PROVIDER_WORDS):
                offenders.append(f"{relative(root, path)}:{line}: {token}")
        for line, module in imported_modules(parse(path)):
            if any(word in module.lower() for word in STREAM_PROVIDER_WORDS):
                offenders.append(f"{relative(root, path)}:{line}: {module}")
    return sorted(set(offenders))


def is_keyed_process_function(node: ast.ClassDef) -> bool:
    return any(
        (isinstance(base, ast.Name) and base.id == "KeyedProcessFunction")
        or (isinstance(base, ast.Attribute) and base.attr == "KeyedProcessFunction")
        for base in node.bases
    )


def keyed_functions(root: Path) -> list[tuple[Path, ast.ClassDef]]:
    return [
        (path, node)
        for path in python_files(root, STREAM)
        for node in ast.walk(parse(path))
        if isinstance(node, ast.ClassDef) and is_keyed_process_function(node)
    ]


def stream_functions_that_do_more_than_delegate(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in python_files(root, STREAM):
        for line, module in imported_modules(parse(path)):
            if module == PROCESSOR_MODULE:
                offenders.append(f"{relative(root, path)}:{line}: imports {module}")
    for path, node in keyed_functions(root):
        name = f"{relative(root, path)}:{node.name}"
        delegated: set[str] = set()
        for child in ast.walk(node):
            if isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute):
                if child.func.attr == "process":
                    offenders.append(f"{name}:{child.lineno}: calls process")
                if child.func.attr in DELEGATED_CALLS:
                    delegated.add(child.func.attr)
            if isinstance(child, ast.Name | ast.Attribute):
                used = child.id if isinstance(child, ast.Name) else child.attr
                if used in PROCESSOR_NAMES:
                    offenders.append(f"{name}:{child.lineno}: uses {used}")
            if isinstance(child, ast.Name) and child.id == "boto3":
                offenders.append(f"{name}:{child.lineno}: uses boto3")
        if delegated != DELEGATED_CALLS:
            offenders.append(f"{name}: does not delegate to both {sorted(DELEGATED_CALLS)}")
    return sorted(set(offenders))


SCANNERS: dict[str, Callable[[Path], list[str]]] = {
    "sqs": sqs_references,
    "flink": flink_imports_outside_the_stream_package,
    "kinesis_client": kinesis_clients_outside_their_homes,
    "neutral_zones": stream_providers_in_the_neutral_zones,
    "delegation": stream_functions_that_do_more_than_delegate,
}


def plant(root: Path, name: str, text: str) -> None:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


CLEAN_FUNCTION = """
from pyflink.datastream import KeyedProcessFunction

from limnopulse_workers.services.keyed_retry import KeyedRetryQueue


class IngestRecordFunction(KeyedProcessFunction):
    def open(self, runtime_context):
        self._queue = KeyedRetryQueue()

    def process_element(self, value, ctx):
        self._step = self._loop.run_until_complete(self._queue.on_record(self._read(), value))

    def on_timer(self, timestamp, ctx):
        self._step = self._loop.run_until_complete(self._queue.on_timer(self._read()))
"""


@pytest.fixture
def clean_tree(tmp_path: Path) -> Path:
    plant(tmp_path, f"{STREAM}/limnopulse_stream/function.py", CLEAN_FUNCTION)
    plant(tmp_path, f"{STREAM}/limnopulse_stream/job.py", "import pyflink\nimport py4j\n")
    for name in TELEMETRY_PATH_FILES:
        plant(tmp_path, name, "import boto3\n\nboto3.client('s3')\n")
    plant(
        tmp_path,
        f"{WORKERS}/telemetry_composition.py",
        "import boto3\n\nboto3.client('kinesis')\nboto3.client('dynamodb')\n",
    )
    plant(tmp_path, f"{CORE}/adapters/kinesis_ingestion.py", "client.client('kinesis')\n")
    plant(tmp_path, f"{WORKERS}/aws_iot_provisioning.py", "from x import SqsWorkQueue\n")
    plant(tmp_path, f"{CORE}/domain/ingestion.py", "RETRY_ATTEMPTS = 8\n")
    plant(tmp_path, "packages/api/src/limnopulse_api/api/v2/routes.py", "ROUTE = 'devices'\n")
    return tmp_path


def test_the_real_tree_has_no_violation() -> None:
    assert {name: scanner(ROOT) for name, scanner in SCANNERS.items()} == dict.fromkeys(
        SCANNERS, []
    )


def test_the_guards_see_the_files_they_guard() -> None:
    assert all((ROOT / name).is_file() for name in TELEMETRY_PATH_FILES)
    assert len(list(python_files(ROOT, STREAM))) >= 8
    (function,) = keyed_functions(ROOT)
    assert function[1].name == "IngestRecordFunction"
    assert any(ROOT.glob(f"{CORE}/domain/*.py"))
    assert any(ROOT.glob("packages/api/src/limnopulse_api/api/v2/**/*.py"))


@pytest.mark.parametrize("name", sorted(SCANNERS))
def test_a_clean_tree_passes_every_guard(clean_tree: Path, name: str) -> None:
    assert SCANNERS[name](clean_tree) == []


@pytest.mark.parametrize(
    ("target", "text"),
    [
        (f"{STREAM}/limnopulse_stream/job.py", "import boto3\nboto3.client('sqs')\n"),
        (
            f"{STREAM}/limnopulse_stream/options.py",
            "from limnopulse_core.adapters.sqs_work_queue import SqsWorkQueue\n",
        ),
        (f"{WORKERS}/services/keyed_retry.py", "from x import WorkQueueMessage\n"),
        (f"{WORKERS}/services/ingest_processor.py", "queue_url = settings.sqs_endpoint_url\n"),
        (f"{WORKERS}/telemetry_composition.py", "from limnopulse_core.domain import work_queue\n"),
        (
            f"{WORKERS}/admin/telemetry_replay.py",
            "import boto3\nboto3.client(service_name='SQS')\n",
        ),
        (f"{WORKERS}/services/ingest_state.py", "def sqs_receive():\n    pass\n"),
        (f"{WORKERS}/admin/telemetry_quarantine.py", "WorkQueueMessage = None\n"),
    ],
    ids=[
        "stream-client",
        "stream-adapter-import",
        "message-type",
        "settings-field",
        "domain-module",
        "uppercase-service",
        "function-name",
        "alias",
    ],
)
def test_a_planted_sqs_reference_in_the_telemetry_path_fails(
    clean_tree: Path, target: str, text: str
) -> None:
    plant(clean_tree, target, text)

    offenders = sqs_references(clean_tree)

    assert offenders
    assert all(item.startswith(target) for item in offenders)


def test_sqs_stays_available_to_the_provisioning_worker(clean_tree: Path) -> None:
    assert (clean_tree / f"{WORKERS}/aws_iot_provisioning.py").is_file()
    assert sqs_references(clean_tree) == []


@pytest.mark.parametrize(
    ("target", "text"),
    [
        (f"{WORKERS}/services/keyed_retry.py", "import pyflink\n"),
        (f"{CORE}/adapters/anything.py", "from pyflink.datastream import KeyedProcessFunction\n"),
        ("scripts/dev/tool.py", "import py4j.java_gateway\n"),
        (
            "packages/api/src/limnopulse_api/x.py",
            "import importlib\nimportlib.import_module('pyflink.common')\n",
        ),
        ("packages/workers/src/limnopulse_workers/y.py", "__import__('py4j')\n"),
    ],
    ids=["workers", "core-from-import", "scripts", "dynamic", "dunder-import"],
)
def test_a_planted_pyflink_import_outside_the_stream_package_fails(
    clean_tree: Path, target: str, text: str
) -> None:
    plant(clean_tree, target, text)

    offenders = flink_imports_outside_the_stream_package(clean_tree)

    assert [item.split(":")[0] for item in offenders] == [target]


def test_a_local_stream_venv_is_not_scanned(clean_tree: Path) -> None:
    plant(clean_tree, "packages/stream/.venv/lib/site-packages/py4j/gateway.py", "import py4j\n")
    plant(
        clean_tree,
        "packages/stream/.venv/lib/site-packages/q.py",
        "import boto3\nboto3.client('kinesis')\n",
    )

    assert {name: scanner(clean_tree) for name, scanner in SCANNERS.items()} == dict.fromkeys(
        SCANNERS, []
    )


def test_pyflink_names_in_strings_and_other_packages_are_not_imports(clean_tree: Path) -> None:
    plant(clean_tree, f"{WORKERS}/z.py", "NAME = 'pyflink'\nimport pyflinkish\n")

    assert flink_imports_outside_the_stream_package(clean_tree) == []


@pytest.mark.parametrize(
    "text",
    [
        "import boto3\nboto3.client('kinesis')\n",
        "import boto3\nboto3.client(service_name='kinesis')\n",
        "import boto3\nboto3.Session().client('kinesis', region_name='x')\n",
        "from boto3 import client\nclient('kinesis')\n",
        "import boto3\nboto3.resource('kinesis')\n",
    ],
    ids=["positional", "keyword", "session", "bare", "resource"],
)
@pytest.mark.parametrize(
    "target",
    [
        "packages/api/src/limnopulse_api/adapters/stream.py",
        f"{WORKERS}/services/ingest_processor.py",
        f"{WORKERS}/aws_iot_provisioning.py",
        f"{CORE}/services/anything.py",
        f"{STREAM}/limnopulse_stream/job.py",
    ],
)
def test_a_planted_kinesis_client_outside_its_homes_fails(
    clean_tree: Path, target: str, text: str
) -> None:
    plant(clean_tree, target, text)

    assert kinesis_clients_outside_their_homes(clean_tree) == [f"{target}:2"]


@pytest.mark.parametrize(
    "target",
    [
        f"{WORKERS}/settings.py",
        f"{WORKERS}/telemetry_composition.py",
        f"{WORKERS}/admin/telemetry_replay.py",
        f"{CORE}/adapters/new_adapter.py",
    ],
)
def test_a_kinesis_client_is_allowed_in_the_composition_and_the_adapters(
    clean_tree: Path, target: str
) -> None:
    plant(clean_tree, target, "import boto3\nboto3.client('kinesis')\n")

    assert kinesis_clients_outside_their_homes(clean_tree) == []


@pytest.mark.parametrize(
    ("target", "text"),
    [
        (f"{CORE}/domain/ingestion.py", "from limnopulse_stream import kinesis_source\n"),
        (f"{CORE}/domain/ingestion.py", "KINESIS_SHARDS = 4\n"),
        (f"{CORE}/domain/new_module.py", "def put_to_firehose():\n    pass\n"),
        (f"{CORE}/domain/new_module.py", "SOURCE = 'flink-job'\n"),
        (f"{CORE}/domain/sub/deep.py", "import firehose_client\n"),
        ("packages/api/src/limnopulse_api/api/v2/routes.py", "class FlinkStatus:\n    pass\n"),
        ("packages/api/src/limnopulse_api/api/v2/schemas/x.py", "x = {'Kinesis': 1}\n"),
    ],
    ids=["import", "constant", "function", "string", "nested", "api-class", "api-nested"],
)
def test_a_planted_stream_provider_name_in_the_neutral_zones_fails(
    clean_tree: Path, target: str, text: str
) -> None:
    plant(clean_tree, target, text)

    offenders = stream_providers_in_the_neutral_zones(clean_tree)

    assert offenders
    assert all(item.startswith(target) for item in offenders)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (
            "    def process_element(self, value, ctx):\n"
            "        self._processor.process(value)\n"
            "        self._queue.on_record([], value)\n",
            "calls process",
        ),
        (
            "    def on_timer(self, timestamp, ctx):\n"
            "        self._processor = IngestMessageProcessor()\n"
            "        self._queue.on_timer([])\n",
            "uses IngestMessageProcessor",
        ),
        (
            "    def open(self, runtime_context):\n        self._retry = RetryPolicy()\n",
            "uses RetryPolicy",
        ),
        (
            "    def open(self, runtime_context):\n"
            "        self._client = boto3.client('dynamodb')\n",
            "uses boto3",
        ),
    ],
    ids=["process-call", "processor-class", "retry-policy", "boto3"],
)
def test_a_planted_keyed_function_that_does_more_than_delegate_fails(
    clean_tree: Path, body: str, expected: str
) -> None:
    function = f"{STREAM}/limnopulse_stream/function.py"
    plant(clean_tree, function, CLEAN_FUNCTION + "\n" + body)

    offenders = stream_functions_that_do_more_than_delegate(clean_tree)

    assert any(expected in item for item in offenders), offenders


def test_a_keyed_function_that_never_delegates_fails(clean_tree: Path) -> None:
    plant(
        clean_tree,
        f"{STREAM}/limnopulse_stream/function.py",
        "from pyflink.datastream import KeyedProcessFunction\n\n\n"
        "class Lazy(KeyedProcessFunction):\n    def process_element(self, value, ctx):\n"
        "        return value\n",
    )

    (offender,) = stream_functions_that_do_more_than_delegate(clean_tree)

    assert "does not delegate" in offender


def test_a_keyed_function_that_delegates_to_only_one_callback_fails(clean_tree: Path) -> None:
    plant(
        clean_tree,
        f"{STREAM}/limnopulse_stream/function.py",
        "import pyflink.datastream as flink\n\n\n"
        "class Half(flink.KeyedProcessFunction):\n    def process_element(self, value, ctx):\n"
        "        return self._queue.on_record([], value)\n",
    )

    (offender,) = stream_functions_that_do_more_than_delegate(clean_tree)

    assert "does not delegate" in offender


def test_importing_the_processor_module_anywhere_in_the_stream_package_fails(
    clean_tree: Path,
) -> None:
    plant(
        clean_tree,
        f"{STREAM}/limnopulse_stream/job.py",
        "from limnopulse_workers.services.ingest_processor import RetryPolicy\n",
    )

    offenders = stream_functions_that_do_more_than_delegate(clean_tree)

    assert offenders == [f"{STREAM}/limnopulse_stream/job.py:1: imports {PROCESSOR_MODULE}"]
