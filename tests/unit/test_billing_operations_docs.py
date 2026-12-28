import importlib.util
import inspect
import json
import re
import shlex
from collections.abc import Iterator
from pathlib import Path

import pytest

from limnopulse_api.api.v1.routers import health
from limnopulse_api.core.config import Settings
from limnopulse_api.services.billing import BillingDetail
from limnopulse_api.services.billing_events import QUEUED_EVENT_TYPES
from limnopulse_core.adapters import stripe_billing
from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.stripe_billing import PINNED_API_VERSION
from limnopulse_core.domain.entitlement_decisions import ReasonCode
from limnopulse_core.domain.ingestion import INGEST_METRICS
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers.admin import billing as billing_admin
from limnopulse_workers.billing import BillingWorkerSettings
from limnopulse_workers.billing_metrics import BILLING_METRICS
from limnopulse_workers.services import billing_messages, billing_pass, billing_reconciler

ROOT = Path(__file__).resolve().parents[2]
RUNBOOK = ROOT / "docs/runbooks/billing.md"
ARCHITECTURE = ROOT / "docs/architecture.md"
CURRENT_STATE = ROOT / "docs/current-state.md"
README = ROOT / "README.md"
M1_RUNBOOK = ROOT / "docs/m1-acceptance-runbook.md"
DOCUMENTS = (RUNBOOK, ARCHITECTURE, CURRENT_STATE, README, M1_RUNBOOK)
SECTIONS = (
    "Audit mode",
    "Reading the audit decisions",
    "Settings",
    "Operator commands",
    "Before `enforce`",
    "Activate Stripe",
    "Rules in the Stripe Dashboard",
    "Reconciliation and alarms",
    "Stuck or poisoned event",
    "Rotate the API key",
    "Rotate the webhook secret",
    "After a stop",
    "Rollback",
    "Known limits",
)
ADMIN_MODULE = "python -m limnopulse_workers.admin.billing "
CHECKOUT_COMMAND = f"uv run --locked {ADMIN_MODULE}"
CLUSTER_COMMAND = f"kubectl -n limnopulse exec -i deploy/billing-worker -- {ADMIN_MODULE}"


def _text(document: Path) -> str:
    return document.read_text(encoding="utf-8")


def _section(heading: str) -> str:
    return _text(RUNBOOK).split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]


def _first_cells(table: str) -> list[str]:
    rows = [line for line in table.splitlines() if line.strip().startswith("|")]
    return [row.split("|")[1] for row in rows]


def _named(cells: list[str]) -> set[str]:
    return {name for cell in cells for name in re.findall(r"`([^`]+)`", cell)}


def _commands(document: Path) -> Iterator[list[str]]:
    for line in _text(document).splitlines():
        if line.startswith((CHECKOUT_COMMAND, CLUSTER_COMMAND)):
            arguments = line.split(ADMIN_MODULE, 1)[1].split(" < ", 1)[0]
            yield shlex.split(re.sub(r"<([a-z-]+)>", r"\1", arguments))


def _anchors(document: Path) -> set[str]:
    headings = re.findall(r"^#+ (.+)$", _text(document), flags=re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-") for heading in headings}


def test_the_runbook_has_every_procedure() -> None:
    headings = re.findall(r"^## (.+)$", _text(RUNBOOK), flags=re.MULTILINE)
    assert tuple(headings) == SECTIONS


def test_the_settings_table_names_the_settings_of_each_process() -> None:
    rows = re.findall(r"^\| `([A-Z_]+)` \| (yes|no) \| (yes|no) \|", _section("Settings"), re.M)
    documented = {name.lower(): (api == "yes", worker == "yes") for name, api, worker in rows}
    api, worker = set(Settings.model_fields), set(BillingWorkerSettings.model_fields)
    assert documented == {name: (name in api, name in worker) for name in documented}
    prefixes = ("stripe_", "billing_")
    assert {name for name in api if name.startswith(prefixes)} <= set(documented)
    assert {name for name in worker if name.startswith("stripe_")} <= set(documented)


def test_every_setting_in_the_runbook_exists() -> None:
    known = set(Settings.model_fields) | set(BillingWorkerSettings.model_fields)
    named = set(re.findall(r"\b(?:STRIPE|BILLING|DYNAMODB)_[A-Z_]+\b", _text(RUNBOOK)))
    assert named
    assert {name.lower() for name in named} <= known


def test_every_module_in_the_documents_exists() -> None:
    named = {
        name
        for document in (RUNBOOK, README)
        for name in re.findall(r"\blimnopulse_workers(?:\.[a-z_]+)+", _text(document))
    }
    assert "limnopulse_workers.admin.billing" in named
    assert not [name for name in sorted(named) if importlib.util.find_spec(name) is None]


def test_every_operator_command_parses() -> None:
    commands = list(_commands(RUNBOOK))
    assert {command[0] for command in commands} == {"backfill", "assign", "preflight"}
    for command in commands:
        billing_admin._parser().parse_args(command)
    assert any("/dev/stdin" in command for command in commands)


def test_the_webhook_events_are_the_ones_the_api_queues() -> None:
    listed = re.findall(
        r"^\s+((?:checkout|customer|invoice)\.[a-z_.]+)$", _section("Activate Stripe"), re.M
    )
    assert len(listed) == len(set(listed))
    assert set(listed) == QUEUED_EVENT_TYPES
    assert f"`{PINNED_API_VERSION}`" in _section("Activate Stripe")


def test_the_error_codes_and_event_categories_exist() -> None:
    alarms = _section("Reconciliation and alarms")
    codes = _named(_first_cells(alarms.split("| Code | Action |", 1)[1].split("\n\n", 1)[0]))
    assert codes
    assert codes <= BILLING_METRICS["billing_provider_errors_total"]["code"]
    events = _section("Stuck or poisoned event").split("| Log or category", 1)[1]
    categories = _named(_first_cells(events.split("\n\n", 1)[0]))
    assert categories == BILLING_METRICS["billing_events_total"]["category"]


def test_the_metrics_and_reasons_exist() -> None:
    metrics = set(re.findall(r"`((?:billing|ingress)_[a-z_]+_total)`", _text(RUNBOOK)))
    assert metrics
    assert metrics <= set(BILLING_METRICS) | set(INGEST_METRICS)
    reasons = _named(_first_cells(_section("Reading the audit decisions")))
    assert reasons - {"reason"} <= {reason.value for reason in ReasonCode}


def test_the_answers_in_the_known_limits_exist() -> None:
    named = _named([_section("Known limits")])
    answers = {name for name in named if name.startswith(("billing_", "plan_change_"))}
    assert answers
    assert answers <= {detail.value for detail in BillingDetail}


def test_the_price_catalog_example_is_json() -> None:
    (entry,) = json.loads(_section("Settings").split("```json\n", 1)[1].split("```", 1)[0])
    assert set(entry) == {"price_id", "plan_version_id", "interval", "currency"}


@pytest.mark.parametrize(
    ("heading", "steps"),
    (
        ("Before `enforce`", ("### Preflight", "### Turn it on", "### Return to `audit`")),
        ("Rotate the API key", ("rotate the key", "Write the new key", "Restart", "expire it")),
        ("Rotate the webhook secret", ("roll the secret", "Write both", "Verify", "only the new")),
        ("After a stop", ("Wait 15 minutes", "Replay the archive", "Only now replay dead")),
    ),
)
def test_the_steps_are_in_a_safe_order(heading: str, steps: tuple[str, ...]) -> None:
    text = " ".join(_section(heading).split())
    positions = [text.index(step) for step in steps]
    assert positions == sorted(positions)


def test_the_architecture_lists_the_billing_keys() -> None:
    section = _text(ARCHITECTURE).split("## V4 P4 billing\n", 1)[1].split("\n## ", 1)[0]
    keys = BillingKeyBuilder()
    samples = (
        keys.account("t"),
        keys.entitlements("t"),
        keys.usage_counter("t", QuotaDimension.DEVICES),
        keys.open_checkout("t"),
        keys.plan_change("t"),
        keys.plan_change_answer("t", "h"),
        keys.provider_key_attempt("t", "p"),
        keys.sms_budget("t", "2026-12"),
        keys.sms_reservation("t", "2026-12", "r"),
        keys.billed_tenant("t"),
        keys.provider_customer("p", "c"),
        keys.event_receipt("p", "e"),
        keys.plan_version("enterprise", 1),
    )
    rows = re.findall(r"^\| [^|]+ \| `([^`]+)` \| `([^`]+)` \|$", section, re.M)
    patterns = [tuple(re.sub(r"<[^>]+>", "[^#]+", re.escape(part)) for part in row) for row in rows]
    matched = [
        [
            index
            for index, (pk, sk) in enumerate(patterns)
            if re.fullmatch(pk, sample["PK"]) and re.fullmatch(sk, sample["SK"])
        ]
        for sample in samples
    ]
    assert sorted(index for (index,) in matched) == list(range(len(rows)))


def test_the_current_state_has_one_line_for_the_release() -> None:
    lines = [
        line for line in _text(CURRENT_STATE).splitlines() if "Billing in production since" in line
    ]
    assert len(lines) == 1


def _links(document: Path) -> list[tuple[Path, str]]:
    found = re.findall(r"\]\((?!https?://)([^)#]*)(?:#([^)]+))?\)", _text(document))
    return [((document.parent / name).resolve() if name else document, to) for name, to in found]


def _assert_reachable(target: Path, anchor: str) -> None:
    assert target.is_file(), target
    assert not anchor or anchor in _anchors(target), f"{target.name}#{anchor}"


def test_the_links_of_the_runbook_exist() -> None:
    links = _links(RUNBOOK)
    assert links
    for target, anchor in links:
        _assert_reachable(target, anchor)


@pytest.mark.parametrize("document", DOCUMENTS[1:], ids=lambda path: path.name)
def test_the_other_documents_link_to_the_runbook(document: Path) -> None:
    links = [link for link in _links(document) if link[0] == RUNBOOK]
    assert links
    for target, anchor in links:
        _assert_reachable(target, anchor)


def test_the_values_that_the_runbook_quotes_come_from_the_code() -> None:
    text = " ".join(_text(RUNBOOK).split())
    answers = set(re.findall(r"\b[45]\d\d `((?:billing|plan_change)_[a-z_]+)`", text))
    readiness = set(re.findall(r"`/readyz`[^.]*?`(billing_[a-z_]+)`", text))
    assert readiness == {"billing_api_version_mismatch"}
    assert answers - readiness <= {detail.value for detail in BillingDetail}
    assert "billing_customer_missing" in answers
    assert "billing_api_version_mismatch" in inspect.getsource(health)
    assert f"`{stripe_billing._SETTLED_MARK}`" in _section("Reconciliation and alarms")
    default = BillingWorkerSettings.model_fields["billing_pass_interval_seconds"].default
    assert f"{default} by default" in text
    admin = inspect.getsource(billing_admin)
    failures = _named(_first_cells(_section("Before `enforce`")))
    literal = {name for name in failures - {"failures"} if not name.startswith("<")}
    assert {"missing_account", "snapshot_differs", "unreadable_record"} <= literal
    assert all(f'"{name}"' in admin for name in literal)
    refused = _section("Operator commands").split("`refused` comes with", 1)[1].split(". ", 1)[0]
    reasons = set(re.findall(r"`([a-z_]+)`", refused))
    assert reasons == {"unknown_tenant", "unknown_plan_version", "conflict"}
    assert all(f'"{name}"' in admin for name in reasons)
    logged = "".join(
        inspect.getsource(module) for module in (billing_messages, billing_pass, billing_reconciler)
    )
    lines = re.findall(r"`(billing (?:tenant|account|event) [a-z ]+)`", text)
    assert lines
    assert all(line in logged for line in lines)
