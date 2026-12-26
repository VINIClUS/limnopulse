import copy
import json
import re
import shutil
import sys
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from limnopulse_core.domain.plans import (
    LAUNCH_CATALOG,
    LAUNCH_CATALOG_DIGEST,
    MAX_HISTORY_DAYS,
    MAX_LIMIT,
    MAX_PLAN_VERSION,
    EnterprisePlanVersion,
    PlanKey,
    PlanVersion,
    canonical_json,
    catalog_digest,
    catalog_plan_version,
    parse_enterprise_plan_version,
)
from scripts.dev import export_plan_catalog as exporter

ROOT = Path(__file__).resolve().parents[2]
COMMITTED_JSON = ROOT / "testdata/plan_catalog.json"
ADR_010 = ROOT / "docs/adr/ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md"
ADR_025 = ROOT / "docs/adr/ADR-025-billing-status-is-derived-from-dated-facts.md"
PINNED_DIGEST = "cd64843b2a35a09ceedcc91ef250dcc0dabbfeb3878fcba180af663591db39d8"

COLUMNS = (
    "sites_max",
    "devices_max",
    "components_max",
    "connector_accounts_max",
    "active_alert_rules_max",
    "history_days",
    "push_destinations_per_user_max",
    "manual_commands",
    "assisted_commands",
    "automatic_policies",
)
EXPECTED_ROWS = {
    "trial@1": (1, 2, 4, 0, 3, 7, 1, False, False, False),
    "starter@1": (1, 5, 15, 0, 20, 30, 2, False, False, False),
    "farm@1": (3, 25, 75, 1, 100, 90, 3, True, False, False),
    "pro@1": (10, 100, 300, 5, 500, 365, 5, True, True, False),
    "business@1": (50, 500, 1500, 20, 2000, 730, 10, True, True, False),
    "grandfathered@1": (50, 500, 1500, 20, 2000, 730, 10, False, False, False),
}
EXPECTED_SMS = {
    "trial@1": (False, 0, 0, "USD", 0, False),
    "starter@1": (False, 0, 0, "USD", 0, False),
    "farm@1": (True, 10, 50, "USD", 5, False),
    "pro@1": (True, 50, 250, "USD", 5, False),
    "business@1": (True, 250, 1250, "USD", 5, False),
    "grandfathered@1": (False, 0, 0, "USD", 0, False),
}
ADR_025_ROWS = {
    "Sites": "sites_max",
    "Devices": "devices_max",
    "Components": "components_max",
    "Connector accounts": "connector_accounts_max",
    "Active alert rules": "active_alert_rules_max",
    "History horizon in days": "history_days",
    "Push destinations per user": "push_destinations_per_user_max",
    "Manual commands": "manual_commands",
    "Assisted commands": "assisted_commands",
    "Automatic policies": "automatic_policies",
}


def _enterprise() -> dict[str, object]:
    return {
        "plan_key": "enterprise",
        "version": 7,
        "entitlements": {
            "sites_max": 200,
            "devices_max": 4000,
            "components_max": 12000,
            "connector_accounts_max": 60,
            "active_alert_rules_max": 9000,
            "history_days": 1095,
            "push_destinations_per_user_max": 20,
            "sms": {
                "critical": True,
                "monthly_messages_max": 900,
                "monthly_budget_minor": 4500,
                "monthly_budget_currency": "USD",
                "max_price_per_message_minor": 5,
                "overage": False,
            },
            "manual_commands": True,
            "assisted_commands": True,
            "automatic_policies": False,
        },
    }


def _paths(document: object, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
    if not isinstance(document, dict):
        return []
    return [
        path
        for key, value in document.items()
        for path in ((*prefix, key), *_paths(value, (*prefix, key)))
    ]


def _parent(document: dict, path: tuple[str, ...]) -> dict:
    for key in path[:-1]:
        document = document[key]
    return document


def test_the_catalog_holds_exactly_the_launch_table() -> None:
    rows = {
        plan.plan_version_id: tuple(getattr(plan.entitlements, column) for column in COLUMNS)
        for plan in LAUNCH_CATALOG
    }
    sms = {
        plan.plan_version_id: tuple(plan.entitlements.sms.model_dump().values())
        for plan in LAUNCH_CATALOG
    }

    assert rows == EXPECTED_ROWS
    assert sms == EXPECTED_SMS
    assert len(LAUNCH_CATALOG) == len(EXPECTED_ROWS)


def test_the_catalog_matches_the_table_of_adr_025() -> None:
    cells = {
        columns[0]: columns[1:]
        for line in ADR_025.read_text(encoding="utf-8").splitlines()
        if line.startswith("|")
        for columns in [[cell.strip() for cell in line.strip("|").split("|")]]
        if len(columns) == 7
    }
    keys = [key.lower() for key in cells["Entitlement"]]
    boolean = {"yes": True, "no": False}

    for label, column in ADR_025_ROWS.items():
        for key, cell in zip(keys, cells[label], strict=True):
            plan = catalog_plan_version(f"{key}@1")
            assert plan is not None
            expected = boolean[cell] if cell in boolean else int(cell)
            assert getattr(plan.entitlements, column) == expected, (label, key)


def test_the_sms_values_match_the_mapping_of_adr_010() -> None:
    block = re.search(r"```json\n(.*?)```", ADR_010.read_text(encoding="utf-8"), re.DOTALL)
    assert block is not None
    mapping = json.loads(block.group(1))

    assert set(mapping) == {"Trial", "Starter", "Farm", "Pro", "Business"}
    for name, expected in mapping.items():
        plan = catalog_plan_version(f"{name.lower()}@1")
        assert plan is not None
        assert plan.entitlements.sms.model_dump(mode="json") == expected


def test_the_digest_is_pinned() -> None:
    assert LAUNCH_CATALOG_DIGEST == PINNED_DIGEST
    assert catalog_digest(LAUNCH_CATALOG) == PINNED_DIGEST


@pytest.mark.parametrize("path", _paths(LAUNCH_CATALOG[2].model_dump(mode="json")["entitlements"]))
def test_any_changed_entitlement_changes_the_digest(path: tuple[str, ...]) -> None:
    document = LAUNCH_CATALOG[2].model_dump(mode="json")
    before = canonical_json(document)
    parent = _parent(document["entitlements"], path)
    parent[path[-1]] = "changed"

    assert canonical_json(document) != before


def test_a_changed_plan_changes_the_catalog_digest() -> None:
    changed = LAUNCH_CATALOG[2].model_copy(update={"version": 2})

    assert catalog_digest((*LAUNCH_CATALOG[:2], changed, *LAUNCH_CATALOG[3:])) != PINNED_DIGEST


def test_the_catalog_is_frozen_and_has_no_enterprise_plan() -> None:
    with pytest.raises(ValidationError):
        setattr(LAUNCH_CATALOG[0], "version", 2)
    with pytest.raises(ValidationError):
        setattr(LAUNCH_CATALOG[0].entitlements.sms, "critical", True)
    assert PlanKey.ENTERPRISE not in {plan.plan_key for plan in LAUNCH_CATALOG}
    assert catalog_plan_version("enterprise@1") is None
    assert catalog_plan_version("farm@2") is None


def test_an_explicit_enterprise_contract_parses() -> None:
    plan = parse_enterprise_plan_version(_enterprise())

    assert plan.plan_version_id == "enterprise@7"
    assert plan.entitlements.sms.overage is False
    assert plan.model_dump(mode="json") == _enterprise()


@pytest.mark.parametrize("path", _paths(_enterprise()), ids=".".join)
def test_every_enterprise_field_is_required(path: tuple[str, ...]) -> None:
    document = _enterprise()
    del _parent(document, path)[path[-1]]

    with pytest.raises(ValidationError) as error:
        parse_enterprise_plan_version(document)
    assert [item["type"] for item in error.value.errors()] == ["missing"]


@pytest.mark.parametrize("path", _paths(_enterprise()), ids=".".join)
def test_no_enterprise_field_accepts_null(path: tuple[str, ...]) -> None:
    document = _enterprise()
    _parent(document, path)[path[-1]] = None

    with pytest.raises(ValidationError):
        parse_enterprise_plan_version(document)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        *[(("entitlements", "sms", "overage"), value) for value in (True, 0, "false")],
        *[
            (("entitlements", "sms", "monthly_budget_currency"), value)
            for value in ("BRL", "usd", "")
        ],
        *[(("entitlements", "sms", "critical"), value) for value in (0, 1, "false")],
        *[(("entitlements", "manual_commands"), value) for value in (0, 1, "yes")],
        *[(("entitlements", "devices_max"), value) for value in (-1, True, "5", 2.0, 10**10)],
        (("entitlements", "history_days"), MAX_HISTORY_DAYS + 1),
        (("entitlements", "unlimited"), True),
        (("plan_key",), "farm"),
        (("plan_key",), "platinum"),
        (("version",), 0),
        (("version",), MAX_PLAN_VERSION + 1),
        (("price_id",), "price_1"),
    ],
)
def test_an_invalid_enterprise_value_is_rejected(path: tuple[str, ...], value: object) -> None:
    document = _enterprise()
    _parent(document, path)[path[-1]] = value

    with pytest.raises(ValidationError):
        parse_enterprise_plan_version(document)


def _documents() -> st.SearchStrategy[dict[str, object]]:
    limits = st.integers(0, MAX_LIMIT)
    sms = st.fixed_dictionaries(
        {
            "critical": st.booleans(),
            "monthly_messages_max": limits,
            "monthly_budget_minor": limits,
            "monthly_budget_currency": st.just("USD"),
            "max_price_per_message_minor": limits,
            "overage": st.just(False),
        }
    )
    entitlements = st.fixed_dictionaries(
        {
            **{column: limits for column in COLUMNS[:5]},
            "history_days": st.integers(0, MAX_HISTORY_DAYS),
            "push_destinations_per_user_max": limits,
            "sms": sms,
            **{column: st.booleans() for column in COLUMNS[7:]},
        }
    )
    return st.fixed_dictionaries(
        {
            "plan_key": st.just("enterprise"),
            "version": st.integers(1, MAX_PLAN_VERSION),
            "entitlements": entitlements,
        }
    )


@given(_documents())
def test_an_enterprise_contract_round_trips(document: dict[str, object]) -> None:
    plan = parse_enterprise_plan_version(document)

    assert plan.model_dump(mode="json") == document
    assert EnterprisePlanVersion.model_validate_json(plan.model_dump_json()) == plan
    assert plan.digest == parse_enterprise_plan_version(copy.deepcopy(document)).digest


@given(_documents(), _documents())
def test_equal_digests_mean_equal_contracts(
    first: dict[str, object], second: dict[str, object]
) -> None:
    left, right = map(parse_enterprise_plan_version, (first, second))

    assert (left.digest == right.digest) == (left == right)


def _run_exporter(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["export_plan_catalog.py", *args])
    return exporter.main()


def test_the_committed_vector_equals_the_catalog() -> None:
    document = json.loads(COMMITTED_JSON.read_text(encoding="utf-8"))

    assert document["catalog_digest"] == PINNED_DIGEST
    plans = {
        entry.pop("plan_version_id"): (entry.pop("digest"), PlanVersion.model_validate(entry))
        for entry in document["plan_versions"]
    }
    assert set(plans) == set(EXPECTED_ROWS)
    for plan_version_id, (digest, plan) in plans.items():
        assert plan == catalog_plan_version(plan_version_id)
        assert plan.digest == digest


def test_the_exporter_detects_drift(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert _run_exporter(monkeypatch, "--check") == 0
    copied = tmp_path / "out" / "plan_catalog.json"
    monkeypatch.setattr(exporter, "OUTPUT_PATH", copied)
    assert _run_exporter(monkeypatch, "--check") == 1
    assert _run_exporter(monkeypatch) == 0
    assert copied.read_bytes() == COMMITTED_JSON.read_bytes()
    shutil.copyfile(COMMITTED_JSON, copied)
    copied.write_text(copied.read_text().replace('"sites_max": 3', '"sites_max": 4'))
    assert _run_exporter(monkeypatch, "--check") == 1
