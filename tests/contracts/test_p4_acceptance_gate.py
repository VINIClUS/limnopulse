import ast
import hashlib
import importlib
import re
import sys
from collections.abc import Collection, Iterable
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml
from pydantic import BaseModel, ConfigDict, Field

from tests.contracts.test_p5_acceptance_gate import (
    ROOT,
    SERVICE_GATED_DIRECTORIES,
    SKIPPING_MARKERS,
    TLA_DIR,
    _checked_names,
    _dry_run,
    _marks,
    _module_marks,
    _skipping_calls,
    _top_level_tests,
)

CLAUSES = ROOT / "tests/support/p4_acceptance_clauses.yaml"
NORMATIVE_SECTIONS = ("Decision", "Consequences", "Implementation gate")
SENTENCE_ENDS = {
    "ADR-010": r"(?<=[.;:]) (?=[A-Za-z`*])",
    "ADR-025": r"(?<=[.])(?:\*\*)? (?=[A-Z`*])",
}
DEFERRED_RULES = ("SMS", "#25", "Push destinations")


class Part(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Model(Part):
    module: str
    properties: tuple[str, ...] = Field(min_length=1)


class Quoted(Part):
    text: tuple[str, ...] = Field(min_length=1)


class Clause(Quoted):
    tests: tuple[str, ...] = Field(min_length=1)
    model: Model | None = None
    rest_belongs_to: str = ""
    also_proven_in: str = ""


class Context(Quoted):
    reason: str = Field(min_length=1)


class DecisionRecord(Part):
    path: str
    digest: str
    clauses: tuple[Clause, ...]
    context: tuple[Context, ...] = ()

    @property
    def name(self) -> str:
        return Path(self.path).name[:7]


class AcceptanceMap(Part):
    files: dict[str, str]
    records: tuple[DecisionRecord, ...]


def load_map() -> AcceptanceMap:
    return AcceptanceMap.model_validate(yaml.safe_load(CLAUSES.read_text(encoding="utf-8")))


MAP = load_map()
RECORDS = MAP.records
ALL_CLAUSES = tuple(clause for record in RECORDS for clause in record.clauses)
NAMED_TESTS = tuple(sorted({name for clause in ALL_CLAUSES for name in clause.tests}))
MODELS = tuple(sorted({(m.module, p) for c in ALL_CLAUSES if (m := c.model) for p in m.properties}))


def normative_lines(text: str, name: str) -> list[str]:
    lines: list[str] = []
    inside = False
    for line in text.splitlines():
        if line.startswith("## "):
            title = line[3:]
            inside = title in NORMATIVE_SECTIONS and (name, title) != ("ADR-010", "Consequences")
        elif inside and line.strip():
            lines.append(line)
    return lines


def statements(text: str, name: str) -> list[str]:
    lines = normative_lines(text, name)
    found: list[str] = []
    block: list[str] | None = None
    for line, following in zip(lines, [*lines[1:], ""], strict=True):
        if line.startswith("```"):
            if block is not None:
                found.append(" ".join(block))
            block = [] if block is None else None
        elif block is not None:
            block.append(line.strip())
        elif line.startswith("|"):
            if not any(re.fullmatch(r"\|[-:| ]+\|", row) for row in (line, following)):
                found.append(line)
        else:
            found += re.split(SENTENCE_ENDS[name], re.sub(r"^(- |\d+\. )", "", line))
    return found


def quoted(record: DecisionRecord) -> list[str]:
    return [quote for part in (*record.clauses, *record.context) for quote in part.text]


def unmapped(found: Iterable[str], quotes: Iterable[str]) -> list[str]:
    known = tuple(quotes)
    return [text for text in found if sum(text.startswith(quote) for quote in known) != 1]


def read(record: DecisionRecord) -> list[str]:
    return statements((ROOT / record.path).read_text(encoding="utf-8"), record.name)


def located(name: str) -> tuple[Path, str, str]:
    alias, _, test = name.partition("::")
    function, _, case = test.partition("[")
    return ROOT / MAP.files[alias], function, case.removesuffix("]")


def labels(value: object, given: object) -> str:
    chosen = given(value) if callable(given) else value
    return str(getattr(chosen, "__name__", chosen))


def values_of(mark: pytest.Mark) -> Iterable[Any]:
    values: Iterable[Any] = mark.args[1] if len(mark.args) > 1 else mark.kwargs["argvalues"]
    return values


def cases_of(function: object) -> set[str]:
    found: set[str] = set()
    for mark in getattr(function, "pytestmark", []):
        if mark.name != "parametrize":
            continue
        given = mark.kwargs.get("ids")
        for index, value in enumerate(values_of(mark)):
            if getattr(value, "id", None) is not None:
                found.add(str(value.id))
            elif isinstance(given, list | tuple):
                found.add(str(given[index]))
            else:
                found.add(labels(value, given))
    return found


def go_fault(path: Path, function: str) -> str | None:
    source = path.read_text(encoding="utf-8")
    body = re.search(rf"^func {function}\(t \*testing\.T\) \{{\n(.*?)^\}}", source, re.M | re.S)
    if body is None:
        return "is missing"
    return "can be skipped" if re.search(r"\bt\.Skip", body[1]) else None


def module_of(path: Path) -> ModuleType:
    collected = sys.modules.get(path.stem)
    if collected is not None and collected.__file__ == str(path):
        return collected
    return importlib.import_module(".".join(path.relative_to(ROOT).with_suffix("").parts))


def parametrize_fault(function: object, case: str) -> str | None:
    for mark in getattr(function, "pytestmark", []):
        if mark.name != "parametrize":
            continue
        given = values_of(mark)
        if not isinstance(given, Collection):
            return "has cases that cannot be read"
        values = list(given)
        if not values:
            return "has no case"
        values = [v for v in values if getattr(v, "id", None) == case] or values
        if any(m.name in SKIPPING_MARKERS for v in values for m in getattr(v, "marks", ())):
            return "can be skipped"
    return None


def python_fault(path: Path, function: str, case: str) -> str | None:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = _top_level_tests(tree).get(function)
    if node is None:
        return "is missing"
    marks = _module_marks(tree).union(*(_marks(item) for item in node.decorator_list))
    if marks & SKIPPING_MARKERS or _skipping_calls(node):
        return "can be skipped"
    if any(
        _skipping_calls(item)
        for item in tree.body
        if not isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    ):
        return "is in a module that can be skipped"
    if not path.is_relative_to(ROOT):
        return None
    proof = getattr(module_of(path), function)
    if case and case not in cases_of(proof):
        return "has lost its case"
    return parametrize_fault(proof, case)


def fault_of(name: str) -> str | None:
    path, function, case = located(name)
    if not path.is_file():
        return "has no file"
    if any(directory in path.parents for directory in SERVICE_GATED_DIRECTORIES):
        return "needs a service"
    if path.suffix == ".go":
        return go_fault(path, function)
    return python_fault(path, function, case)


@pytest.mark.parametrize("record", RECORDS, ids=lambda record: record.name)
def test_every_statement_of_the_record_has_its_proof_or_its_reason(record: DecisionRecord) -> None:
    found = read(record)
    quotes = quoted(record)

    assert unmapped(found, quotes) == []
    assert [quote for quote in quotes if not any(text.startswith(quote) for text in found)] == []


@pytest.mark.parametrize("record", RECORDS, ids=lambda record: record.name)
def test_a_change_of_the_record_needs_a_review_of_its_proofs(record: DecisionRecord) -> None:
    assert hashlib.sha256("\n".join(read(record)).encode()).hexdigest() == record.digest


def test_both_billing_records_are_mapped() -> None:
    assert [record.name for record in RECORDS] == ["ADR-010", "ADR-025"]
    used = {name.partition("::")[0] for name in NAMED_TESTS}
    assert used == set(MAP.files)


@pytest.mark.parametrize("name", NAMED_TESTS)
def test_every_named_proof_exists_and_never_skips(name: str) -> None:
    assert fault_of(name) is None


@pytest.mark.parametrize(("module", "name"), MODELS)
def test_every_named_property_is_checked_by_a_passing_configuration(module: str, name: str) -> None:
    checked = {
        found
        for config in TLA_DIR.glob(f"{module}*.cfg")
        if config.name.split(".")[0] == module
        for found in _checked_names(config.read_text(encoding="utf-8"))
    }
    source = (TLA_DIR / f"{module}.tla").read_text(encoding="utf-8")

    assert name in checked
    assert re.search(rf"^{name}\s*==", source, flags=re.MULTILINE)


def test_the_deferred_clauses_name_who_owns_the_rest() -> None:
    owners = " ".join(clause.rest_belongs_to for clause in ALL_CLAUSES)
    for rule in DEFERRED_RULES:
        assert rule in owners


def test_a_proof_in_another_repository_names_its_file() -> None:
    outside = [clause.also_proven_in for clause in ALL_CLAUSES if clause.also_proven_in]
    assert outside
    for proof in outside:
        assert re.fullmatch(r"limnopulse-(infra|gitops): tests/[\w/]+\.py", proof)


def test_the_gates_that_run_the_proofs_are_required() -> None:
    workflow: dict[str, Any] = yaml.load(
        (ROOT / ".github/workflows/verify.yml").read_text(encoding="utf-8"),
        Loader=yaml.BaseLoader,
    )
    runs = {
        job: [step["run"] for step in workflow["jobs"][job]["steps"] if "run" in step]
        for job in ("python", "go", "formal")
    }
    assert "make verify-python" in runs["python"]
    assert "make verify-go" in runs["go"]
    assert runs["formal"] == ["make formal"]
    assert _dry_run("formal")[0] == "scripts/dev/tlc.sh formal/tla"


def test_an_unmapped_sentence_is_reported() -> None:
    (record,) = [item for item in RECORDS if item.name == "ADR-025"]
    text = (ROOT / record.path).read_text(encoding="utf-8")
    added = text.replace("\n## Consequences\n", "\nA new rule holds.\n\n## Consequences\n")

    assert unmapped(statements(added, record.name), quoted(record)) == ["A new rule holds."]


@pytest.mark.parametrize(
    ("name", "fault"),
    [
        ("status::test_that_was_removed", "is missing"),
        ("decision_proof::test_the_decision_table_holds[removed]", "has lost its case"),
        ("evaluator::TestThatWasRemoved", "is missing"),
    ],
)
def test_a_proof_that_disappears_is_reported(name: str, fault: str) -> None:
    assert fault_of(name) == fault


@pytest.mark.parametrize(
    "source",
    [
        "import pytest\n@pytest.mark.skip\ndef test_rule(): ...\n",
        "import pytest\npytestmark = pytest.mark.skipif(True, reason='')\ndef test_rule(): ...\n",
        "import pytest\ndef test_rule():\n    pytest.skip('')\n",
        "import pytest\npytest.importorskip('absent')\ndef test_rule(): ...\n",
    ],
)
def test_a_proof_that_can_be_skipped_is_reported(source: str, tmp_path: Path) -> None:
    path = tmp_path / "test_planted.py"
    path.write_text(source, encoding="utf-8")

    fault = python_fault(path, "test_rule", "")
    assert fault is not None and "can be skipped" in fault


@pytest.mark.parametrize(
    ("values", "case", "fault"),
    [
        ("[]", "", "has no case"),
        ("[pytest.param(1, marks=pytest.mark.skip)]", "", "can be skipped"),
        ("iter([])", "", "has cases that cannot be read"),
        ("argvalues=[1]", "", None),
        ("argvalues=[pytest.param(1, id='ok')]", "ok", None),
        ("argvalues=[]", "", "has no case"),
        ("argvalues=[pytest.param(1, marks=pytest.mark.skip)]", "", "can be skipped"),
        (
            "[pytest.param(1, id='ok'), pytest.param(2, id='no', marks=pytest.mark.skip)]",
            "ok",
            None,
        ),
        (
            "[pytest.param(1, id='ok'), pytest.param(2, id='no', marks=pytest.mark.skip)]",
            "no",
            "can be skipped",
        ),
    ],
)
def test_a_proof_whose_cases_never_run_is_reported(
    values: str,
    case: str,
    fault: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "test_planted_cases.py"
    source = (
        f"import pytest\n@pytest.mark.parametrize('case', {values})\ndef test_rule(case): ...\n"
    )
    path.write_text(source, encoding="utf-8")
    planted = ModuleType(path.stem)
    planted.__file__ = str(path)
    exec(compile(source, str(path), "exec"), planted.__dict__)
    monkeypatch.setitem(sys.modules, path.stem, planted)
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)

    assert python_fault(path, "test_rule", case) == fault


def test_a_module_that_pytest_collected_is_not_imported_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "test_collected_proof.py"
    collected = ModuleType(path.stem)
    collected.__file__ = str(path)
    monkeypatch.setitem(sys.modules, path.stem, collected)

    assert module_of(path) is collected


def test_a_go_proof_that_can_be_skipped_is_reported(tmp_path: Path) -> None:
    path = tmp_path / "planted_test.go"
    path.write_text('func TestRule(t *testing.T) {\n\tt.Skip("later")\n}\n', encoding="utf-8")

    assert go_fault(path, "TestRule") == "can be skipped"
