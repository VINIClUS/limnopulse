import re
from pathlib import Path

FORMAL = Path(__file__).resolve().parents[2] / "formal" / "tla"
SPEC = FORMAL / "ReleasePromotion.tla"
CONFIG = FORMAL / "ReleasePromotion.cfg"
EXPECT_FAIL = FORMAL / "expect-fail"

INVARIANTS = (
    "SignedImpliesPublished",
    "NoUnpublishedReference",
    "PrCarriesExactlyOneTag",
    "ProductionOnlyAdvances",
    "RollbackFloorHolds",
    "AtMostOneIngestConsumer",
)


def _constants(text: str) -> dict[str, str]:
    return dict(re.findall(r"^\s+(\w+) = (\w+)$", text, flags=re.MULTILINE))


def _mutation(name: str, constant: str, value: str, expected: str) -> None:
    clean = _constants(CONFIG.read_text(encoding="utf-8"))
    text = (EXPECT_FAIL / f"ReleasePromotion.{name}.cfg").read_text(encoding="utf-8")
    assert text.splitlines()[0] == f"\\* expect: {expected}"
    mutated = _constants(text)
    assert clean[constant] == "TRUE"
    assert mutated.pop(constant) == value
    clean.pop(constant)
    assert mutated == clean
    assert re.search(rf"^{expected}\s*==", SPEC.read_text(encoding="utf-8"), flags=re.MULTILINE)


def test_the_clean_config_checks_every_promotion_invariant() -> None:
    config = CONFIG.read_text(encoding="utf-8")
    spec = SPEC.read_text(encoding="utf-8")
    for name in INVARIANTS:
        assert re.search(rf"^\s+{name}$", config, flags=re.MULTILINE), name
        assert re.search(rf"^{name}\s*==", spec, flags=re.MULTILINE), name
    assert _constants(config)["EnforceAncestry"] == "TRUE"


def test_dropping_the_ancestry_check_is_refuted_for_production_moving_back() -> None:
    _mutation("NoAncestryCheck", "EnforceAncestry", "FALSE", "ProductionOnlyAdvances")


def test_dropping_the_cutover_guard_is_refuted_for_two_ingest_consumers() -> None:
    _mutation("NoCutoverGuard", "CutoverGuard", "FALSE", "AtMostOneIngestConsumer")


def test_comparing_revision_order_instead_of_epochs_is_refuted_for_the_floor() -> None:
    _mutation("OrderInsteadOfEpochs", "EpochCheck", "FALSE", "RollbackFloorHolds")


def test_the_model_declares_per_role_epochs_and_floors() -> None:
    spec = SPEC.read_text(encoding="utf-8")
    for definition in ("Epoch", "DeclaredFloor", "RollbackAllowed"):
        assert re.search(rf"^{definition}(\(\w+\))?\s*==", spec, flags=re.MULTILINE), definition
    assert "Epoch[prod][r] >= active[r]" in spec
