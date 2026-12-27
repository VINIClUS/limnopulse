import pytest

from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text
from tests.support.tla_expression import TlaModule


@pytest.mark.parametrize(
    "text",
    [
        "A ==\n    /\\ TRUE\n/\\ FALSE",
        "A ==\n    /\\ TRUE\n\\* note\n/\\ FALSE",
        "A ==\n    /\\ TRUE\n----\n/\\ FALSE",
        "A ==\n    TRUE\nASSUMED\n",
        "A ==\n    TRUE\nTHEOREM A\n",
    ],
)
def test_an_unrecognised_line_at_column_0_is_refused(text: str) -> None:
    with pytest.raises(ValueError, match="column 0"):
        TlaModule(text, {})


@pytest.mark.parametrize(
    "terminator",
    [
        "B == FALSE",
        "B(x) == x",
        "----",
        "====",
        "\\* note",
        "(* note *)",
        "VARIABLE x",
        "VARIABLES x",
        "CONSTANT X",
        "CONSTANTS X",
        "EXTENDS Integers",
        "ASSUME TRUE",
        "RECURSIVE B(_)",
    ],
)
def test_a_terminator_at_column_0_ends_a_definition(terminator: str) -> None:
    module = TlaModule(f"A ==\n    /\\ TRUE\n{terminator}\n", {})

    assert module.value("A") is True


@pytest.mark.parametrize(
    "name", ["BillingConvergence", "ConflictRetry", "QuotaCounter", "SmsBudget"]
)
def test_the_specs_load(name: str) -> None:
    path = FORMAL / f"{name}.tla"

    TlaModule(path.read_text(encoding="utf-8"), {})
    TlaModule(spec_text(path), {})
