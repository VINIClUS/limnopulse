import json
import shutil
import sys
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from scripts.dev import export_infra_contract as exporter
from tests.support.iam_scan import _grant_entry, _Write, _write_entries

ROOT = Path(__file__).resolve().parents[2]
COMMITTED = ROOT / "testdata" / "infra"
NAMES = st.text(alphabet="abcdefghijklmnopqrstuvwxyz_/.:", min_size=1, max_size=24)
TABLES = st.frozensets(st.sampled_from(["domain", "audit"]), min_size=1)
WRITES = st.builds(
    _Write,
    site=NAMES,
    operation=st.sampled_from(["Put", "Update", "Delete", "ConditionCheck"]),
    action=st.sampled_from(["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"]),
    tables=TABLES,
    standalone=st.booleans(),
)
CONDITIONS = st.one_of(
    st.just(()),
    st.tuples(NAMES, NAMES, st.lists(NAMES, max_size=3).map(tuple)),
)
GRANTS = st.tuples(NAMES, NAMES, CONDITIONS)


def _run(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["export_infra_contract.py", *args])
    return exporter.main()


def _decoded(entry: list[object]) -> tuple[object, ...]:
    action, resource, condition = json.loads(json.dumps(entry))
    return action, resource, (condition[0], condition[1], tuple(condition[2])) if condition else ()


@pytest.fixture
def committed_copy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    copy = tmp_path / "infra"
    shutil.copytree(COMMITTED, copy)
    monkeypatch.setattr(exporter, "OUTPUT_DIRECTORY", copy)
    rendered = {path.name: path.read_text(encoding="utf-8") for path in COMMITTED.iterdir()}
    monkeypatch.setattr(exporter, "render", lambda: rendered)
    return copy


def test_the_committed_vectors_are_current(monkeypatch: pytest.MonkeyPatch) -> None:
    assert exporter.OUTPUT_DIRECTORY == COMMITTED
    assert _run(monkeypatch, "--check") == 0


def test_check_fails_when_a_vector_drifts(
    monkeypatch: pytest.MonkeyPatch, committed_copy: Path
) -> None:
    (committed_copy / "queues.json").write_text("{}\n", encoding="utf-8")

    assert _run(monkeypatch, "--check") == 1


def test_check_fails_on_a_vector_nobody_renders(
    monkeypatch: pytest.MonkeyPatch, committed_copy: Path
) -> None:
    (committed_copy / "stray.json").write_text("{}\n", encoding="utf-8")

    assert _run(monkeypatch, "--check") == 1


def test_writing_then_checking_passes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    rendered = {path.name: path.read_text(encoding="utf-8") for path in COMMITTED.iterdir()}
    monkeypatch.setattr(exporter, "render", lambda: rendered)
    monkeypatch.setattr(exporter, "OUTPUT_DIRECTORY", tmp_path / "infra")

    assert _run(monkeypatch) == 0
    assert _run(monkeypatch, "--check") == 0


def test_the_deployed_policy_shape_is_what_the_proof_reads() -> None:
    document = json.loads((COMMITTED / "device_policy.json").read_text(encoding="utf-8"))

    assert document == exporter._device_policy()


@given(st.lists(WRITES, max_size=12), st.randoms())
def test_write_entries_ignore_order_and_duplicates(writes: list[_Write], random) -> None:
    shuffled = [*writes, *writes]
    random.shuffle(shuffled)

    assert _write_entries(shuffled) == _write_entries(writes)


@given(st.lists(WRITES, max_size=12), st.integers(min_value=1, max_value=9999))
def test_write_entries_drop_go_line_numbers(writes: list[_Write], line: int) -> None:
    numbered = [
        _Write(f"{write.site}x:{line}", write.operation, write.action, write.tables, False)
        for write in writes
    ]
    unnumbered = [
        _Write(f"{write.site}x", write.operation, write.action, write.tables, False)
        for write in writes
    ]

    assert _write_entries(numbered) == _write_entries(unnumbered)


@given(GRANTS)
def test_a_grant_entry_round_trips_through_json(grant: tuple[str, str, tuple]) -> None:
    assert _decoded(list(_grant_entry(grant))) == grant
