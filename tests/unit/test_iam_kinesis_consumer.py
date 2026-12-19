import ast
import glob
import os
import struct
import zipfile
from pathlib import Path

import pytest

from limnopulse_stream.options import source_options
from limnopulse_stream.settings import StreamSettings
from tests.support import iam_scan
from tests.support.iam_scan import (
    KINESIS_CONSUMER_ACTIONS,
    KINESIS_CONSUMER_JAVA_CALLS,
    KINESIS_RESOURCE,
    STREAM_UNRUN_FUNCTIONS,
    _python_principal_required,
    _telemetry_stream_modules,
    contract,
)

CONNECTOR_JAR_ENVIRONMENT = "TELEMETRY_STREAM_CONNECTOR_JAR"
CONNECTOR_JAR_GLOB = "~/.cache/limnopulse/flink/flink-sql-connector-aws-kinesis-streams-*.jar"
PROXY_CLASS = "org/apache/flink/connector/kinesis/source/proxy/KinesisStreamProxy.class"
EFO_ONLY_CALLS = frozenset(
    {"describeStreamConsumer", "registerStreamConsumer", "deregisterStreamConsumer"}
)
ARCHIVE_MODULE = "packages/core/src/limnopulse_core/adapters/s3_telemetry_archive.py"
OPERATOR_ARCHIVE_CALLS = {"archived_bodies", "dead_letters", "delete_dead_letter"}


def _connector_jar() -> Path | None:
    configured = os.environ.get(CONNECTOR_JAR_ENVIRONMENT)
    candidates = (
        [configured] if configured else sorted(glob.glob(os.path.expanduser(CONNECTOR_JAR_GLOB)))
    )
    return Path(candidates[-1]) if candidates else None


def _client_calls(class_bytes: bytes) -> set[str]:
    count = struct.unpack(">H", class_bytes[8:10])[0]
    offset = 10
    utf8: dict[int, str] = {}
    classes: dict[int, int] = {}
    name_and_types: dict[int, tuple[int, int]] = {}
    references: list[tuple[int, int]] = []
    index = 1
    while index < count:
        tag = class_bytes[offset]
        if tag == 1:
            (length,) = struct.unpack(">H", class_bytes[offset + 1 : offset + 3])
            utf8[index] = class_bytes[offset + 3 : offset + 3 + length].decode("utf-8", "replace")
            offset += 3 + length
        elif tag in (7, 8, 16, 19, 20):
            if tag == 7:
                classes[index] = struct.unpack(">H", class_bytes[offset + 1 : offset + 3])[0]
            offset += 3
        elif tag == 15:
            offset += 4
        elif tag in (9, 10, 11, 12, 3, 4, 17, 18):
            first, second = struct.unpack(">HH", class_bytes[offset + 1 : offset + 5])
            if tag in (10, 11):
                references.append((first, second))
            elif tag == 12:
                name_and_types[index] = (first, second)
            offset += 5
        elif tag in (5, 6):
            offset += 9
            index += 1
        else:
            raise AssertionError(f"unknown constant pool tag {tag}")
        index += 1
    calls: set[str] = set()
    for owner, name_and_type in references:
        if utf8[classes[owner]].endswith("/KinesisClient"):
            calls.add(utf8[name_and_types[name_and_type][0]])
    return calls


def test_the_declared_consumer_actions_are_the_polling_reader_calls() -> None:
    assert {
        call: f"kinesis:{call[0].upper()}{call[1:]}" for call in KINESIS_CONSUMER_JAVA_CALLS
    } == KINESIS_CONSUMER_JAVA_CALLS
    assert set(KINESIS_CONSUMER_ACTIONS) == set(KINESIS_CONSUMER_JAVA_CALLS.values())
    assert list(KINESIS_CONSUMER_ACTIONS) == sorted(KINESIS_CONSUMER_ACTIONS)


def test_the_declared_consumer_actions_match_the_connector_jar() -> None:
    jar = _connector_jar()
    if jar is None:
        pytest.skip(f"no connector jar: set {CONNECTOR_JAR_ENVIRONMENT}")
    assert jar.is_file(), jar
    with zipfile.ZipFile(jar) as archive:
        proxy_calls = _client_calls(archive.read(PROXY_CLASS))

    assert proxy_calls - {"close", "builder"} - EFO_ONLY_CALLS == set(KINESIS_CONSUMER_JAVA_CALLS)
    assert EFO_ONLY_CALLS <= proxy_calls


def test_the_job_never_selects_the_efo_reader() -> None:
    options = source_options(StreamSettings(telemetry_stream_arn=""))

    assert not any(key in {"source.reader.type", "source.efo.consumer.name"} for key in options)
    assert not any(".efo." in key for key in options)


def test_the_contract_grants_the_consumer_and_the_dead_letter_put_only() -> None:
    grants = {
        (action, resource)
        for action, resource, _ in contract()["telemetry_stream"]  # type: ignore[attr-defined]
    }

    assert {g for g in grants if g[0].startswith("kinesis:")} == {
        (action, KINESIS_RESOURCE) for action in KINESIS_CONSUMER_ACTIONS
    }
    assert {g for g in grants if g[0].startswith("s3:")} == {
        ("s3:PutObject", "s3/dead_letter_objects")
    }
    assert {g for g in grants if g[0].startswith("sqs:")} == set()


def test_the_stream_package_creates_no_aws_client() -> None:
    for path in iam_scan.STREAM_PACKAGE.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = {
            alias.name.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        } | {
            (node.module or "").split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
        }
        assert imported.isdisjoint({"boto3", "botocore", "aioboto3"}), path


def test_the_operator_only_archive_methods_never_run_in_the_job() -> None:
    assert {
        name.split(".")[1]
        for name in STREAM_UNRUN_FUNCTIONS
        if not name.endswith(("_keys", "_read"))
    } == (OPERATOR_ARCHIVE_CALLS)
    for module, text in _telemetry_stream_modules():
        if module == ARCHIVE_MODULE:
            continue
        called = {
            node.func.attr
            for node in ast.walk(ast.parse(text))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        assert called.isdisjoint(OPERATOR_ARCHIVE_CALLS), module


def _planted(old: str, new: str) -> tuple[tuple[str, str], ...]:
    modules = dict(_telemetry_stream_modules())
    assert modules[ARCHIVE_MODULE].count(old) == 1
    modules[ARCHIVE_MODULE] = modules[ARCHIVE_MODULE].replace(old, new)
    return tuple(modules.items())


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        pytest.param(
            "self._client.put_object,",
            "self._client.delete_object,",
            "s3:DeleteObject: no resource model",
            id="delete-object",
        ),
        pytest.param(
            "Key=self._dead_letter_key(letter),",
            "Key=letter.key,",
            "the object key is not a dead letter key",
            id="key-outside-dead-letters",
        ),
        pytest.param(
            "Key=self._dead_letter_key(letter),",
            'Key=f"dead_letter/{letter.key}",',
            "the object key is not a dead letter key",
            id="key-that-only-mentions-dead-letters",
        ),
        pytest.param(
            "self._client.put_object,",
            "self._client.put_record,",
            "a Kinesis client call outside the stream source",
            id="kinesis-producer",
        ),
    ],
)
def test_a_new_stream_call_is_derived_or_fails_the_scan(old: str, new: str, message: str) -> None:
    with pytest.raises(AssertionError, match=message):
        _python_principal_required(_planted(old, new), STREAM_UNRUN_FUNCTIONS)


def test_reaching_an_operator_archive_method_fails_the_scan() -> None:
    with pytest.raises(AssertionError):
        _python_principal_required(_telemetry_stream_modules())
