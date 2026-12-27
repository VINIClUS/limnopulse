"""Per-item DynamoDB authorization of the runtime writes (issue #108).

DynamoDB authorizes every item of a `TransactWriteItems` call on its own: a `Put` needs
`dynamodb:PutItem`, an `Update` `dynamodb:UpdateItem`, a `Delete` `dynamodb:DeleteItem` and a
`ConditionCheck` `dynamodb:ConditionCheckItem`, each on the ARN of the table that the item names
(developer guide, "Using IAM with DynamoDB transactions"). IAM has no `dynamodb:TransactWriteItems`
action at all.

These tests derive every transaction item and every standalone write from the sources of the two
runtime principals in limnopulse-infra's `opentofu/iam_runtime.tf`:

- `api`: the Python packages `packages/api/src/limnopulse_api` and
  `packages/core/src/limnopulse_core`, whose shared adapters the API runs. The telemetry ingest
  worker lives in `packages/workers/src/limnopulse_workers` and runs as its own IAM user, managed
  in `ingestion_queues.tf`. The scan also covers the operator-run M1 backfill in `migrations/`,
  which only needs domain-table actions the API holds anyway.
- `workers`: every Go file outside the test files (the binaries under `cmd/` and `internal/`).

Each derived (action, table) pair must be granted by an unconditional attachment in
`iam_runtime.tf` on that table's ARN. A grant on `.../index/*` does not count: item actions are
authorized against the table. Grants that other files attach behind a feature flag
(`ingestion_queues.tf`, `telegram.tf`, `ses.tf`) are out of scope: the base grants must hold
without them. Every source shape the scanners do not understand fails the tests instead of being
guessed.

A third principal, `telemetry_stream`, runs the telemetry stream job (`limnopulse_stream`, which
composes `limnopulse_workers.telemetry_composition`). The user and its grants exist only behind
`var.telemetry_ingress`. Its writes are the ones reachable from the job's entry module, with the
Flink callbacks as roots. The operator tools in `admin/` run under the operator's own credentials,
never in the job. The same scanner derives the job's DynamoDB and S3 grants over the modules the
job imports, and the Kinesis grants of the connector's polling reader are declared in
`KINESIS_CONSUMER_ACTIONS` and checked against the connector jar.

ADR-020 gives every Go worker role its own principal (`iam_principal` in `ops/workers/roles.yaml`,
declared in `workers.tf`). The shared `workers` user above is deprecated and keeps its tests until
it is removed. Each per-role principal must grant exactly what its role's Go import closure,
rooted at `cmd/<role>`, calls: every AWS operation and transaction item, the table or index each
Query names, and each service's resources (queues and the unit-health namespace). Nothing more,
nothing less, and nothing the scan cannot model.

The derivation is exported to `testdata/infra/iam_required.json`; limnopulse-infra checks the
grants against it.
"""

import ast
import re
from collections.abc import Iterable, Mapping
from pathlib import Path

import pytest

from tests.support import go_sources
from tests.support.iam_scan import (
    _GO_TABLE_NAMES,
    _GO_TABLE_SOURCES,
    API_ENTRY,
    API_SETTINGS,
    AWS_IOT_PROVISIONING_ENTRY,
    BILLING_WORKER_ENTRY,
    GO_ROLE_NAMES,
    GO_ROLE_UNRUN_FILES,
    IOT_ACTION_RESOURCES,
    ROOT,
    SETTING_RESOURCE,
    WORKER_ONLY_CORE_WRITES,
    WORKERS_PACKAGE,
    Grant,
    _api_modules,
    _api_queue_required,
    _api_sources,
    _api_writes,
    _assert_never_run,
    _aws_iot_provisioning_required,
    _billing_worker_required,
    _closure_modules,
    _derive_go_role,
    _dynamic_sites,
    _go_embedded_files,
    _go_role,
    _go_sources,
    _go_template_methods,
    _go_writes,
    _go_writes_in,
    _name_of,
    _python_principal_required,
    _PythonSources,
    _reached,
    _required,
    _strip_go_comments,
    _telemetry_stream_modules,
    _telemetry_stream_sources,
    _telemetry_stream_writes,
    _worker_writes,
    _Write,
    _writes_outside_the_api,
)
from tests.support.worker_roles import load_roles, roles_by_name

# Hand inventory (issue #108). The derived sets must contain at least these pairs and sites, so a
# scanner that silently loses a shape cannot pass.
API_FLOOR = {
    ("dynamodb:ConditionCheckItem", "domain"),
    ("dynamodb:DeleteItem", "domain"),
    ("dynamodb:PutItem", "domain"),
    ("dynamodb:UpdateItem", "domain"),
    ("dynamodb:PutItem", "audit"),
}
API_STANDALONE_FLOOR = {
    ("dynamodb:PutItem", "domain"),
    ("dynamodb:UpdateItem", "domain"),
}
WORKERS_FLOOR = {
    ("dynamodb:PutItem", "domain"),
    ("dynamodb:UpdateItem", "domain"),
}
WORKERS_STANDALONE_FLOOR = {("dynamodb:UpdateItem", "domain")}
# Every function that builds an audit-table item today. Each one must resolve to the audit table.
AUDIT_PUT_SITES = {
    (
        "packages/api/src/limnopulse_api/adapters/alert_events.py",
        "DynamoAlertEventRepository._conditioned_put",
    ),
    (
        "packages/api/src/limnopulse_api/adapters/alert_rules.py",
        "DynamoAlertRuleRepository._conditioned_put",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.transition_integration_account",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.transition_device_integration",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_calibrations.py",
        "DynamoCalibrationRepository.create_calibration",
    ),
}
STANDALONE_WRITE_SITES = {
    ("packages/api/src/limnopulse_api/adapters/dynamodb.py", "DynamoDomainRepository.create_pond"),
    ("packages/api/src/limnopulse_api/adapters/leads.py", "DynamoLeadRepository.create.write"),
    (
        "packages/api/src/limnopulse_api/adapters/dynamodb_default_site_asset_migration.py",
        "DynamoDefaultSiteAssetMigrationStore.record_migration_receipt",
    ),
}
# Modules that send transactions built elsewhere: they hold no transaction item of their own.
TRANSACTION_FORWARDERS = {
    "packages/core/src/limnopulse_core/adapters/dynamodb_v2.py",
    "packages/api/src/limnopulse_api/adapters/dynamodb_default_site_asset_migration.py",
}


# --- Tests: the derivation sees what it should -------------------------------------------------


def test_derived_inventory_contains_the_known_writes() -> None:
    api_writes = _api_writes()
    go_writes = _go_writes()

    assert _required(api_writes) >= API_FLOOR
    assert _required([w for w in api_writes if w.standalone]) >= API_STANDALONE_FLOOR
    assert _required(go_writes) >= WORKERS_FLOOR
    assert _required([w for w in go_writes if w.standalone]) >= WORKERS_STANDALONE_FLOOR
    sites = {tuple(write.site.split("::")) for write in api_writes if write.standalone}
    assert sites >= STANDALONE_WRITE_SITES
    audit_sites = {
        tuple(write.site.split("::"))
        for write in api_writes
        if "audit" in write.tables and write.operation == "Put"
    }
    assert audit_sites >= AUDIT_PUT_SITES
    # The audit table is append-only: no Update, Delete or ConditionCheck item and no standalone
    # write names it.
    assert {(w.action, w.standalone) for w in api_writes if "audit" in w.tables} == {
        ("dynamodb:PutItem", False)
    }


def test_every_transaction_module_and_package_yields_a_derived_item() -> None:
    sources = _api_sources()
    with_items = {write.site.split("::")[0] for write in _api_writes() if not write.standalone}
    for path in _api_modules():
        module = path.relative_to(ROOT).as_posix()
        text = path.read_text(encoding="utf-8")
        if "transact_write_items" in text or "TransactItems" in text:
            assert module in with_items | TRANSACTION_FORWARDERS, module
    assert TRANSACTION_FORWARDERS.isdisjoint(with_items)
    # A bare "Put"/"Update"/"Delete"/"ConditionCheck" literal outside an item key may build an
    # item the scan cannot see; a non-item use needs another spelling.
    assert sources.stray_operations == []
    assert sources.unclassified_access == []

    go_packages = {write.site.rsplit("/", 1)[0] for write in _go_writes() if not write.standalone}
    transacting = {
        path.rsplit("/", 1)[0] for path, text in _go_sources() if ".TransactWriteItems(" in text
    }
    assert transacting
    assert transacting <= go_packages


# --- Tests: assumptions behind the table resolution --------------------------------------------


def test_api_tables_come_only_from_the_domain_and_audit_settings() -> None:
    sources = _api_sources()
    assert sources.table_mutations == []

    settings = next(
        node
        for node in ast.walk(ast.parse(API_SETTINGS.read_text(encoding="utf-8")))
        if isinstance(node, ast.ClassDef) and node.name == "Settings"
    )
    fields = {
        node.target.id
        for node in settings.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    assert {name for name in fields if "table" in name.lower()} == {
        "dynamodb_domain_table",
        "dynamodb_audit_table",
    }
    for path in _api_modules():
        text = path.read_text(encoding="utf-8")
        assert set(re.findall(r"\bdynamodb_\w+_table\b", text)) <= fields, path
        if path != API_SETTINGS:
            literals = {
                node.value for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Constant)
            }
            assert "LimnopulseAudit" not in literals, path

    # `self.table_name` / `self.domain_table_name` / `self.audit_table_name` are only ever set
    # from the constructor parameter of the same name.
    assert sources.table_assignments
    for attribute, value, function, where in sources.table_assignments:
        assert value == attribute, where
        assert function is not None and attribute in function.params(), where

    # The audit table setting, directly or through a name it is assigned to, only ever reaches
    # an `audit_table_name` keyword.
    passed = 0
    for path in _api_modules():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        tainted = {
            name
            for node in ast.walk(tree)
            if isinstance(node, (ast.Assign, ast.AnnAssign))
            and node.value is not None
            and "dynamodb_audit_table" in ast.unparse(node.value)
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if (name := _name_of(target))
        }

        def carries_audit(expr: ast.expr, tainted: set[str] = tainted) -> bool:
            return "dynamodb_audit_table" in ast.unparse(expr) or any(
                isinstance(node, (ast.Name, ast.Attribute)) and _name_of(node) in tainted
                for node in ast.walk(expr)
            )

        for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
            for argument in call.args:
                assert not carries_audit(argument), (path, ast.unparse(call))
            for keyword in call.keywords:
                if carries_audit(keyword.value):
                    assert keyword.arg == "audit_table_name", (path, ast.unparse(call))
                    passed += 1
    assert passed


def test_go_workers_only_reach_the_domain_table() -> None:
    names: set[str] = set()
    sources: set[str] = set()
    for path, text in _go_sources():
        assert re.search(r"audit[_-]?table|limnopulseaudit", text, re.IGNORECASE) is None, path
        assert set(re.findall(r'"(DYNAMODB_\w*TABLE\w*)"', text)) <= {"DYNAMODB_DOMAIN_TABLE"}
        names |= {m.strip() for m in re.findall(r"\bTableName\s*(?::|=[^=])\s*([^,}\n]+)", text)}
        sources |= {m.strip() for m in re.findall(r"\bTable\s*(?::|=[^=])\s*([^,}\n]+)", text)}
        for binding in re.findall(r'"(\w+)"\s*:\s*&config\.DynamoDBTable\b', text):
            assert binding == "DYNAMODB_DOMAIN_TABLE", path
        for default in re.findall(r"\bDynamoDBTable\s*:\s*([^,}\n]+)", text):
            assert default.strip() == '"LimnopulseDomain"', path
        if re.search(r"\bTable\s*:\s*table\b", text):
            for assigned in re.findall(r"\btable\s*:?=\s*([^\n]+)", text):
                assert "DYNAMODB_DOMAIN_TABLE" in assigned, path

    assert names
    assert names <= _GO_TABLE_NAMES
    assert sources
    assert sources <= _GO_TABLE_SOURCES


# --- Tests: the scanners on fixtures -----------------------------------------------------------


def _fixture(source: str) -> _PythonSources:
    return _PythonSources([("fixture.py", source)])


def _fixture_tables(source: str) -> list[tuple[str, set[str]]]:
    return [(write.operation, set(write.tables)) for write in _fixture(source).writes()]


def test_python_resolver_follows_helpers_and_fails_closed() -> None:
    helpers = """
class Repo:
    def _put(self, table_name, item):
        return {"Put": {"TableName": table_name, "Item": item}}
    def _audit(self, item):
        return {**self._base(item), "TableName": self.audit_table_name}
    def _base(self, item):
        request = {"TableName": self.table_name, "Item": item}
        return request
    def _check(self, key, audit=False):
        if audit:
            return {"TableName": self.audit_table_name, "Key": key}
        return {"TableName": self.domain_table_name, "Key": key}
    def write(self, item, flag):
        self._put(self.domain_table_name, item)
        self._put(table_name=self.audit_table_name, item=item)
        chosen = self.audit_table_name if flag else self.table_name
        def nested():
            return {"TableName": chosen}
        return [
            {"Update": self._base(item)},
            {"Put": self._audit(item)},
            {"ConditionCheck": {**self._base(item), "ConditionExpression": "x"}},
            {"Delete": self._check(item)},
            {"ConditionCheck": nested()},
            {"Update": "not an item"},
        ]
"""
    assert sorted(_fixture_tables(helpers), key=repr) == sorted(
        [
            ("Put", {"domain", "audit"}),
            ("Update", {"domain"}),
            ("Put", {"audit"}),
            ("ConditionCheck", {"domain"}),
            ("Delete", {"domain", "audit"}),
            ("ConditionCheck", {"domain", "audit"}),
        ],
        key=repr,
    )

    unknown = """
class Repo:
    def write(self, item):
        return [{"Put": {"TableName": self.domain_not_audit_table_name, "Item": item}}]
"""
    with pytest.raises(AssertionError, match="unknown table expression"):
        _fixture(unknown).writes()

    override = """
class Repo:
    def write(self, item):
        return [{"Put": {"TableName": self.audit_table_name, **self._base(item)}}]
"""
    with pytest.raises(AssertionError, match="a spread after TableName"):
        _fixture(override).writes()


def test_python_standalone_writes_resolve_through_forwarders() -> None:
    source = """
class Base:
    def _write(self, operation, request):
        return operation(**request)
    def put_item_sync(self, request):
        return self._write(self.client.put_item, request)
    async def put_item(self, request):
        await to_thread(self.put_item_sync, request)

class Repo(Base):
    def _conditioned(self, item):
        return {"Put": {"TableName": self.table_name, "Item": item}}
    def create(self, item):
        self.client.put_item(**self._conditioned(item)["Put"])
    def log(self, item):
        self.client.update_item(TableName=self.audit_table_name, Key=item)
    async def record(self, item):
        await self.put_item({"TableName": self.audit_table_name, "Item": item})
    def rebinding(self, request):
        request = {**request, "TableName": self.audit_table_name}
        self.client.update_item(**request)
    def caller(self, item):
        self.rebinding({"TableName": self.table_name, "Key": item})
"""
    standalone = [w for w in _fixture(source).writes() if w.standalone]
    assert sorted((w.site, w.action, set(w.tables)) for w in standalone) == sorted(
        [
            ("fixture.py::Repo.create", "dynamodb:PutItem", {"domain"}),
            ("fixture.py::Repo.log", "dynamodb:UpdateItem", {"audit"}),
            ("fixture.py::Repo.record", "dynamodb:PutItem", {"audit"}),
            ("fixture.py::Repo.rebinding", "dynamodb:UpdateItem", {"domain", "audit"}),
        ]
    )


def test_python_scanner_flags_shapes_it_cannot_resolve() -> None:
    source = """
class Repo:
    def write(self, item, op):
        request = {"TableName": self.table_name, "Item": item}
        request.update({"TableName": self.audit_table_name})
        request.setdefault("TableName", self.audit_table_name)
        request["TableName"] = self.audit_table_name
        built = dict(Delete={"TableName": self.audit_table_name})
        other = {}
        other["ConditionCheck"] = request
        keyed = {op: {"TableName": self.audit_table_name, "Key": item}}
        writer = getattr(self.client, "delete_item")
        boto3.resource("dynamodb").Table(self.audit_table_name).delete_item(Key=item)
        self.client.execute_statement(Statement="DELETE FROM x")
        update = self.client.update_item
        dynamic = getattr(self.client, op)
        setattr(self, "table_name", self.audit_table_name)
        return request["Put"]

class Other:
    table_name = "LimnopulseLeads"
    @property
    def domain_table_name(self):
        return self.audit_table_name
"""
    sources = _fixture(source)

    assert len(sources.table_mutations) == 6
    assert sorted(stray.split(": ")[1] for stray in sources.stray_operations) == [
        "'ConditionCheck'",
        "Delete=",
        "[op]",
    ]
    assert len(sources.unclassified_access) == 6


def test_go_scanner_sees_items_beyond_composite_literals_and_skips_comments() -> None:
    text = _strip_go_comments(
        """package x
import (
    "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
    ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)
// &types.Delete{ a commented-out item demands nothing
/* types.Put{ nor does a block comment */
var check = new(types.ConditionCheck)
var input ddb.DeleteItemInput
const url = "http://example.test/types.Update{"
"""
    )
    writes = _go_writes_in("x.go", text)

    assert sorted((w.operation, w.standalone) for w in writes) == [
        ("ConditionCheck", False),
        ("DeleteItem", True),
    ]


OPERATOR_MODULES = frozenset(
    {
        "packages/workers/src/limnopulse_workers/admin/__init__.py",
        "packages/workers/src/limnopulse_workers/admin/billing.py",
        "packages/workers/src/limnopulse_workers/admin/telemetry_quarantine.py",
        "packages/workers/src/limnopulse_workers/admin/telemetry_replay.py",
    }
)
TELEMETRY_STREAM_FLOOR = {
    ("dynamodb:ConditionCheckItem", "domain"),
    ("dynamodb:PutItem", "domain"),
    ("dynamodb:UpdateItem", "domain"),
}
TELEMETRY_STREAM_WRITE_SITES = {
    (
        "packages/workers/src/limnopulse_workers/adapters/dynamodb_quarantine.py",
        "DynamoQuarantineRepository.put_quarantine_entries",
    ),
    (
        "packages/workers/src/limnopulse_workers/adapters/dynamodb_ingest_state.py",
        "DynamoIngestStateRepository._advance",
    ),
    (
        "packages/workers/src/limnopulse_workers/adapters/dynamodb_ingest_state.py",
        "DynamoIngestStateRepository._acceptance_actions",
    ),
}
# The worker's entry and the reads it makes through the repositories it builds. If the walk
# stopped early, it would derive no write and pass.
TELEMETRY_STREAM_REACHED = {
    ("packages/stream/src/limnopulse_stream/function.py", "IngestRecordFunction.open"),
    ("packages/workers/src/limnopulse_workers/telemetry_composition.py", "build_ingest_queue"),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_devices_v2.py",
        "DynamoDeviceComponentRepository.get_component",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.resolve_external_identity",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_deployments.py",
        "DynamoDeploymentRepository.get_deployment_at",
    ),
}
DYNAMIC_ATTRIBUTE_SITES = {
    # Reads the pydantic fields of the envelope it serializes: no function is reached.
    "packages/core/src/limnopulse_core/domain/ingestion.py::IngressEnvelope.to_json",
}


def test_telemetry_stream_derivation_reaches_the_known_reads_and_writes() -> None:
    sources = _telemetry_stream_sources()
    reached = {(f.module, f.qualname) for f in _reached(sources, _telemetry_stream_modules())}
    writes = _telemetry_stream_writes()

    assert reached >= TELEMETRY_STREAM_REACHED
    assert _required(writes) >= TELEMETRY_STREAM_FLOOR
    assert {tuple(write.site.split("::")) for write in writes} >= TELEMETRY_STREAM_WRITE_SITES


AWS_IOT_PROVISIONING_MODULES = frozenset(
    {
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning.py",
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning_liveness.py",
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning_loop.py",
        "packages/workers/src/limnopulse_workers/services/provisioning_flows.py",
        "packages/workers/src/limnopulse_workers/services/provisioning_messages.py",
    }
)
BILLING_WORKER_MODULES = frozenset(
    {
        "packages/workers/src/limnopulse_workers/billing.py",
        "packages/workers/src/limnopulse_workers/billing_cloudwatch.py",
        "packages/workers/src/limnopulse_workers/billing_liveness.py",
        "packages/workers/src/limnopulse_workers/billing_loop.py",
        "packages/workers/src/limnopulse_workers/billing_metrics.py",
        "packages/workers/src/limnopulse_workers/billing_notice_outbox.py",
        "packages/workers/src/limnopulse_workers/billing_provider.py",
        "packages/workers/src/limnopulse_workers/services/billing_messages.py",
        "packages/workers/src/limnopulse_workers/services/billing_notices.py",
        "packages/workers/src/limnopulse_workers/services/billing_outcomes.py",
        "packages/workers/src/limnopulse_workers/services/billing_pass.py",
        "packages/workers/src/limnopulse_workers/services/billing_pass_values.py",
        "packages/workers/src/limnopulse_workers/services/billing_reconciler.py",
        "packages/workers/src/limnopulse_workers/services/billing_recount.py",
    }
)


def test_telemetry_stream_scan_covers_every_worker_module_and_fails_closed() -> None:
    modules = dict(_telemetry_stream_modules())
    sources = _telemetry_stream_sources()

    # The api scan never sees the workers package, so every worker module must run under this
    # principal, except the operator tools, which must never run in the worker.
    workers = {path.relative_to(ROOT).as_posix() for path in WORKERS_PACKAGE.rglob("*.py")}
    assert OPERATOR_MODULES <= workers
    assert AWS_IOT_PROVISIONING_MODULES <= workers
    assert OPERATOR_MODULES.isdisjoint(AWS_IOT_PROVISIONING_MODULES)
    assert BILLING_WORKER_MODULES <= workers
    assert BILLING_WORKER_MODULES.isdisjoint(OPERATOR_MODULES | AWS_IOT_PROVISIONING_MODULES)
    assert workers - OPERATOR_MODULES - AWS_IOT_PROVISIONING_MODULES - BILLING_WORKER_MODULES <= (
        set(modules)
    )
    assert OPERATOR_MODULES.isdisjoint(modules)
    assert AWS_IOT_PROVISIONING_MODULES.isdisjoint(modules)
    assert BILLING_WORKER_MODULES.isdisjoint(modules)
    assert sources.stray_operations == []
    assert sources.unclassified_access == []
    assert sources.table_mutations == []
    assert _dynamic_sites(modules.items()) == DYNAMIC_ATTRIBUTE_SITES
    # The other modules are core modules, whose table settings the api test already checks.
    for module, text in modules.items():
        if module.startswith("packages/workers/src/limnopulse_workers/"):
            assert set(re.findall(r"\bdynamodb_\w+_table\b", text)) <= {"dynamodb_domain_table"}
            assert "LimnopulseAudit" not in text, module
    assert not any(
        where.startswith("packages/workers/src/limnopulse_workers/")
        for *_, where in sources.table_assignments
    )


_WORKER_MODULE = "packages/workers/src/limnopulse_workers/telemetry_composition.py"


def _derived_lines(writes: Iterable[_Write]) -> set[str]:
    return {
        f"{write.site} {write.operation} -> {write.action} on {table}"
        for write in writes
        for table in write.tables
    }


_WORKER_ANCHOR = "    metrics = StructuredLogTelemetryMetrics()\n"


@pytest.mark.parametrize(
    ("reference", "expected", "imports"),
    [
        pytest.param(
            "integrations.transition_device_integration",
            "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
            "DynamoIntegrationRepository.transition_device_integration Put"
            " -> dynamodb:PutItem on audit",
            "",
            id="device-integrations",
        ),
        pytest.param(
            "integrations.transition_integration_account",
            "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
            "DynamoIntegrationRepository.transition_integration_account Put"
            " -> dynamodb:PutItem on audit",
            "",
            id="integrations",
        ),
        pytest.param(
            "DynamoDeploymentRepository(table, dynamodb).end_deployment",
            "packages/core/src/limnopulse_core/adapters/dynamodb_deployments.py::"
            "DynamoDeploymentRepository.end_deployment Delete -> dynamodb:DeleteItem on domain",
            "",
            id="deployments",
        ),
    ],
)
def test_a_transactional_write_the_worker_starts_to_reach_is_derived(
    reference: str, expected: str, imports: str
) -> None:
    """The worker uses these repositories for reads only. Reaching one of their transactions
    needs an item action that `telemetry_stream` lacks, and would fail with AccessDenied."""
    modules = dict(_telemetry_stream_modules())
    assert modules[_WORKER_MODULE].count(_WORKER_ANCHOR) == 1
    adapter = expected.split("::")[0]
    modules.setdefault(adapter, (ROOT / adapter).read_text(encoding="utf-8"))
    modules[_WORKER_MODULE] = (
        modules[_WORKER_MODULE]
        .replace(_WORKER_IMPORT_ANCHOR, f"{_WORKER_IMPORT_ANCHOR}{imports}")
        .replace(_WORKER_ANCHOR, f"    write = {reference}\n{_WORKER_ANCHOR}")
    )

    derived = _derived_lines(_worker_writes(tuple(modules.items())))

    assert expected in derived - _derived_lines(_telemetry_stream_writes())


_WORKER_IMPORT_ANCHOR = "from collections.abc import Callable\n"


def test_a_write_reached_through_a_chained_re_export_is_derived() -> None:
    """`hidden_write` is renamed twice on its way to the worker; the walk must still reach it."""
    modules = dict(_telemetry_stream_modules())
    text = modules[_WORKER_MODULE]
    assert text.count(_WORKER_ANCHOR) == 1
    assert text.count(_WORKER_IMPORT_ANCHOR) == 1
    modules["packages/workers/src/limnopulse_workers/_hidden.py"] = (
        "def hidden_write(integrations):\n    return integrations.transition_device_integration\n"
    )
    modules["packages/workers/src/limnopulse_workers/_reexport.py"] = (
        "from limnopulse_workers._hidden import hidden_write as exported_write\n"
    )
    text = text.replace(
        _WORKER_IMPORT_ANCHOR,
        f"{_WORKER_IMPORT_ANCHOR}"
        "from limnopulse_workers._reexport import exported_write as worker_write\n",
    )
    modules[_WORKER_MODULE] = text.replace(
        _WORKER_ANCHOR, f"    write = worker_write(integrations)\n{_WORKER_ANCHOR}"
    )

    derived = _derived_lines(_worker_writes(tuple(modules.items())))

    assert (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
        "DynamoIntegrationRepository.transition_device_integration Put"
        " -> dynamodb:PutItem on audit"
    ) in derived - _derived_lines(_telemetry_stream_writes())


@pytest.mark.parametrize(
    ("imports", "lines", "site"),
    [
        pytest.param(
            "from builtins import getattr as lookup\n",
            '    write = lookup(devices, "create_component")\n',
            f"{_WORKER_MODULE}::<module>",
            id="aliased-import",
        ),
        pytest.param(
            "",
            '    lookup = getattr\n    write = lookup(devices, "create_component")\n',
            f"{_WORKER_MODULE}::build_ingest_queue",
            id="helper-as-value",
        ),
    ],
)
def test_a_dynamic_lookup_the_worker_hides_behind_another_name_fails(
    imports: str, lines: str, site: str
) -> None:
    """A renamed `getattr` reaches `create_component` invisibly to the walk, so it must be
    reported as a dynamic site that nobody has reviewed."""
    modules = dict(_telemetry_stream_modules())
    text = modules[_WORKER_MODULE]
    assert text.count(_WORKER_ANCHOR) == 1
    assert text.count(_WORKER_IMPORT_ANCHOR) == 1
    text = text.replace(_WORKER_IMPORT_ANCHOR, f"{_WORKER_IMPORT_ANCHOR}{imports}")
    modules[_WORKER_MODULE] = text.replace(_WORKER_ANCHOR, f"{lines}{_WORKER_ANCHOR}")

    sites = _dynamic_sites(modules.items())

    assert sites - DYNAMIC_ATTRIBUTE_SITES == {site}


def test_reachability_follows_names_aliases_and_implicit_calls() -> None:
    modules = (
        (
            "pkg/worker.py",
            """
from pkg.repo import make as build
from pkg.repo import ping as pong

def main():
    store = build()
    pong()
    return store.read()

@register
def hook():
    return getattr(Repo, "check")

if __name__ == "__main__":
    main()
""",
        ),
        (
            "pkg/repo.py",
            """
class Repo:
    def __init__(self):
        self.table_name = table_name
    def __enter__(self):
        return self
    def read(self):
        def inner():
            return self.helper()
        return inner()
    def helper(self):
        return None
    def check(self, key):
        return {"ConditionCheck": {"TableName": self.table_name, "Key": key}}
    def write(self, key):
        return {"Delete": {"TableName": self.table_name, "Key": key}}

def make():
    return Repo()

from pkg.worker import pong as ping
""",
        ),
    )
    sources = _PythonSources(list(modules))
    reached = {function.qualname for function in _reached(sources, modules)}

    assert reached == {
        "main",
        "hook",
        "make",
        "Repo.__init__",
        "Repo.__enter__",
        "Repo.read",
        "Repo.read.inner",
        "Repo.helper",
        "Repo.check",
    }
    assert [(write.operation, write.site) for write in _worker_writes(modules)] == [
        ("ConditionCheck", "pkg/repo.py::Repo.check")
    ]


def test_dynamic_names_are_reported_by_site() -> None:
    modules = (
        (
            "pkg/worker.py",
            """
import importlib
from operator import attrgetter, methodcaller

class Loader:
    def load(self, name):
        return importlib.import_module(name)
    def read(self, record, field):
        return getattr(record, field)
    def fixed(self, record):
        return getattr(record, "id"), attrgetter("a.b")(record), methodcaller("close")(record)
    def chosen(self, record, method):
        return methodcaller(method)(record)

handler = __import__("pkg.handlers")
""",
        ),
        (
            "pkg/renamed.py",
            """
import functools
import itertools
from builtins import getattr as lookup
from operator import attrgetter, methodcaller as caller

class Renamed:
    def escaped(self, record):
        fetch = getattr
        return fetch(record, "id")
    def bound(self, record):
        return functools.partial(getattr, record)("id")
    def qualified(self, record):
        return attrgetter("id")(record)
""",
        ),
    )

    assert _dynamic_sites(modules) == {
        "pkg/worker.py::Loader.load",
        "pkg/worker.py::Loader.read",
        "pkg/worker.py::Loader.chosen",
        "pkg/worker.py::<module>",
        "pkg/renamed.py::<module>",
        "pkg/renamed.py::Renamed.escaped",
        "pkg/renamed.py::Renamed.bound",
    }


def test_derived_indexes_are_the_two_scheduling_indexes() -> None:
    derived = {
        target.removeprefix("index/")
        for name in GO_ROLE_NAMES
        for target in _go_role(name).queries
        if target.startswith("index/")
    }

    assert derived == {"AlertEvaluationByDue", "NotificationRelayByAvailableAt"}


GO_ROLE_SCAN_FLOORS = {
    "alert-evaluator": (
        {"dynamodb:Query", "dynamodb:PutItem", "dynamodb:UpdateItem"},
        {"index/AlertEvaluationByDue"},
        set(),
    ),
    "notification-relay": (
        {"dynamodb:Query", "dynamodb:UpdateItem", "cloudwatch:PutMetricData"},
        {"index/NotificationRelayByAvailableAt"},
        {"NOVU_BASE_URL", "NOVU_SECRET_KEY", "NOTIFICATION_HANDOFF_ENABLED"},
    ),
    "worker-monitor": ({"cloudwatch:PutMetricData"}, set(), set()),
    "limnopulse-admin": ({"dynamodb:Query", "dynamodb:UpdateItem"}, {"table"}, set()),
}


def test_every_go_role_has_a_scan_floor() -> None:
    assert set(GO_ROLE_NAMES) == set(GO_ROLE_SCAN_FLOORS)


@pytest.mark.parametrize("role", GO_ROLE_NAMES)
def test_each_go_role_scan_reaches_its_floor(role: str) -> None:
    operations, queries, settings = GO_ROLE_SCAN_FLOORS[role]
    derived = _go_role(role)

    assert derived.operations >= operations
    assert derived.queries >= queries
    assert derived.env_keys >= settings


def test_the_relay_publishes_metrics_and_reaches_no_queue() -> None:
    operations = _go_role("notification-relay").operations

    assert "cloudwatch:PutMetricData" in operations
    assert not {action for action in operations if action.startswith(("sqs:", "ses:"))}


@pytest.mark.parametrize("service", ("sqs", "sesv2", "secretsmanager"))
def test_go_role_scanner_rejects_a_retired_delivery_sdk(service: str) -> None:
    linked = {f"github.com/aws/aws-sdk-go-v2/service/{service}"}

    with pytest.raises(AssertionError, match="unmodelled AWS package"):
        _derive_go_role(_fixture_files(_GO_FIXTURE), _GO_FIXTURE_LINKED | linked)


def _fixture_files(source: str) -> list[go_sources.GoFile]:
    code = go_sources.strip_comments(source)
    return [
        go_sources.GoFile(
            path=ROOT / "fixture.go",
            package=go_sources.MODULE + "internal/fixture",
            code=code,
            imports=go_sources._imports(code),
        )
    ]


_GO_FIXTURE = """package fixture

import (
    "github.com/aws/aws-sdk-go-v2/aws"
    ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const ByDue = "AlertEvaluationByDue"

type client interface {
    Query(ctx context.Context, in *ddb.QueryInput) (*ddb.QueryOutput, error)
}

func due() { _ = &ddb.QueryInput{TableName: aws.String("t"), IndexName: aws.String(ByDue)} }
func members() { _ = ddb.QueryInput{KeyConditionExpression: aws.String("PK = :pk")} }
// ddb.ScanInput{IndexName: x} in a comment demands nothing, nor does "ddb.DeleteItemInput".
func commit() {
    items := []types.TransactWriteItem{{Put: &types.Put{}}}
    _ = ddb.TransactWriteItemsInput{TransactItems: items}
}
var queueURL = "SQS_NOTIFICATION_JOBS_URL"
"""
_GO_FIXTURE_LINKED = {
    "github.com/aws/aws-sdk-go-v2/aws",
    "github.com/aws/aws-sdk-go-v2/service/dynamodb",
    "github.com/aws/aws-sdk-go-v2/service/dynamodb/types",
}


def test_go_role_scanner_reads_operations_items_and_indexes() -> None:
    role = _derive_go_role(_fixture_files(_GO_FIXTURE), _GO_FIXTURE_LINKED)

    assert role.operations == {"dynamodb:Query", "dynamodb:PutItem"}
    assert role.queries == {"index/AlertEvaluationByDue", "table"}
    assert "SQS_NOTIFICATION_JOBS_URL" in role.env_keys


@pytest.mark.parametrize(
    ("extra", "linked", "message"),
    [
        pytest.param(
            "func s() { _ = ddb.ScanInput{} }",
            set(),
            "unmodelled dynamodb operation Scan",
            id="operation",
        ),
        pytest.param(
            "func s(n string) { _ = ddb.QueryInput{IndexName: aws.String(n)} }",
            set(),
            "cannot resolve the index constant n",
            id="index-variable",
        ),
        pytest.param(
            "func s(in *ddb.QueryInput) { in.IndexName = aws.String(ByDue) }",
            set(),
            "IndexName outside a Query literal",
            id="index-assigned",
        ),
        pytest.param(
            "func s() { var in ddb.QueryInput; _ = in }",
            set(),
            "a QueryInput built outside a literal",
            id="query-value",
        ),
        pytest.param(
            "func s() { _ = ddb.NewTableExistsWaiter(nil) }",
            set(),
            "a waiter calls operations",
            id="waiter",
        ),
        pytest.param(
            "", {"github.com/aws/aws-sdk-go-v2/service/s3"}, "unmodelled AWS package", id="service"
        ),
        pytest.param(
            "",
            {"github.com/aws/aws-sdk-go-v2/feature/s3/manager"},
            "unmodelled AWS package",
            id="feature",
        ),
    ],
)
def test_go_role_scanner_fails_closed(extra: str, linked: set[str], message: str) -> None:
    with pytest.raises(AssertionError, match=message):
        _derive_go_role(_fixture_files(_GO_FIXTURE + extra), _GO_FIXTURE_LINKED | linked)


@pytest.mark.parametrize("role", sorted(GO_ROLE_UNRUN_FILES))
def test_each_unrun_file_still_narrows_its_role(role: str) -> None:
    entrypoint = roles_by_name(load_roles())[role]["entrypoint"]
    whole = _derive_go_role(go_sources.closure_files(entrypoint), go_sources.closure(entrypoint))
    narrowed = _go_role(role)

    assert (narrowed.operations, narrowed.queries) != (whole.operations, whole.queries)


def test_the_unrun_files_leave_the_evaluator_its_index_and_the_admin_its_backfills() -> None:
    evaluator, admin = _go_role("alert-evaluator"), _go_role("limnopulse-admin")

    assert evaluator.queries == {"index/AlertEvaluationByDue"}
    assert admin.operations == {"dynamodb:Query", "dynamodb:UpdateItem"}
    assert admin.queries == {"table"}


def _fixture_package(sources: Mapping[str, str]) -> list[go_sources.GoFile]:
    """One GoFile per `path: source`, in the module package of the path's directory."""
    files = []
    for path, source in sources.items():
        code = go_sources.strip_comments(source)
        files.append(
            go_sources.GoFile(
                path=ROOT / path,
                package=go_sources.MODULE + path.rpartition("/")[0],
                code=code,
                imports=go_sources._imports(code),
            )
        )
    return files


# main runs the backfill and links the runner for a type. The runner would reach the store
# through an interface, but nothing runs it.
_UNRUN_FIXTURE = {
    "cmd/tool/main.go": """package main

import (
\t"github.com/VINIClUS/limnopulse/internal/runner"
\t"github.com/VINIClUS/limnopulse/internal/store"
)

func main() { store.Backfill(runner.Options{}) }
""",
    "internal/store/backfill.go": """package store

import ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

func Backfill(o any) { _ = ddb.QueryInput{}; helper() }
""",
    "internal/store/store.go": """package store

import ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

type Store struct{}

func (s Store) Load() { _ = ddb.GetItemInput{} }

func helper() {}
""",
    "internal/runner/runner.go": """package runner

type Options struct{}

type loader interface{ Load() }

func Run(l loader) { l.Load() }
""",
}
# The embedded templates: like the real ones, they name view-model fields only.
_UNRUN_TEMPLATES = {
    "internal/store/templates/alert.tmpl": "{{.RuleName}} at {{utc .WindowStart}}\n"
}
_UNRUN_MAIN = go_sources.MODULE + "cmd/tool"
_UNRUN_STORE = frozenset({"internal/store/store.go"})


def _assert_fixture_never_run(sources: Mapping[str, str], unrun: frozenset[str]) -> None:
    files = _fixture_package({path: text for path, text in sources.items() if path.endswith(".go")})
    templates = {path: text for path, text in sources.items() if not path.endswith(".go")}
    _assert_never_run(files, _UNRUN_MAIN, unrun, templates)


def test_an_unrun_file_drops_out_of_the_scan_when_nothing_runs_it() -> None:
    files = _fixture_package(_UNRUN_FIXTURE)

    _assert_fixture_never_run({**_UNRUN_FIXTURE, **_UNRUN_TEMPLATES}, _UNRUN_STORE)
    role = _derive_go_role(files, {"github.com/aws/aws-sdk-go-v2/service/dynamodb"}, _UNRUN_STORE)
    assert role.operations == {"dynamodb:Query"}


_MAIN_GO = "cmd/tool/main.go"
_STORE_GO = "internal/store/store.go"
_TEMPLATE = "internal/store/templates/alert.tmpl"
_MAIN_CALL = "store.Backfill(runner.Options{})"
_MAIN_IMPORTS = "import (\n"


@pytest.mark.parametrize(
    ("edits", "unrun", "message"),
    [
        pytest.param((), {"internal/store/gone.go"}, "not in the closure any more", id="gone"),
        pytest.param(
            (), {"internal/runner/runner.go"}, "names no AWS operation", id="nothing-to-exclude"
        ),
        pytest.param(
            ((_MAIN_GO, _MAIN_CALL, "store.Store{}.Load()"),),
            _UNRUN_STORE,
            re.escape("reaches Load via main (cmd/tool/main.go) -> Load (internal/store/store.go)"),
            id="called",
        ),
        pytest.param(
            ((_MAIN_GO, _MAIN_CALL, "runner.Run(store.Store{})"),),
            _UNRUN_STORE,
            re.escape(
                "reaches Load via main (cmd/tool/main.go) -> Run (internal/runner/runner.go)"
                " -> Load (internal/store/store.go)"
            ),
            id="through-an-interface",
        ),
        # Method edges match on the name alone: a Load on any other type counts as this one.
        pytest.param(
            ((_MAIN_GO, _MAIN_CALL, f"{_MAIN_CALL}; var c conn; c.Load()"),),
            _UNRUN_STORE,
            re.escape("reaches Load via main (cmd/tool/main.go) -> Load (internal/store/store.go)"),
            id="name-collision",
        ),
        pytest.param(
            (
                (
                    _STORE_GO,
                    "func helper() {}",
                    "func helper() {}\n\nfunc init() { Store{}.Load() }",
                ),
            ),
            _UNRUN_STORE,
            "reaches Load via init",
            id="init",
        ),
        pytest.param(
            (
                (
                    _STORE_GO,
                    "func helper() {}",
                    "func helper() {}\n\nvar probe = ddb.GetItemInput{}",
                ),
            ),
            _UNRUN_STORE,
            "reaches a package variable",
            id="package-variable",
        ),
        pytest.param(
            (
                (
                    _STORE_GO,
                    "func helper() {}",
                    (
                        "func helper() {}\n\n"
                        'func (s Store) String() string { _ = ddb.GetItemInput{}; return "" }'
                    ),
                ),
            ),
            _UNRUN_STORE,
            "reaches String",
            id="implicit-method",
        ),
        pytest.param(
            (
                (_MAIN_GO, _MAIN_IMPORTS, _MAIN_IMPORTS + '\t"reflect"\n'),
                (_MAIN_GO, _MAIN_CALL, f"{_MAIN_CALL}; reflect.ValueOf(store.Store{{}}).Method(0)"),
            ),
            _UNRUN_STORE,
            "imports reflect, which can call code the scan cannot see",
            id="reflect",
        ),
        pytest.param(
            ((_MAIN_GO, _MAIN_IMPORTS, _MAIN_IMPORTS + '\t"plugin"\n'),),
            _UNRUN_STORE,
            "imports plugin, which can call code the scan cannot see",
            id="plugin",
        ),
        pytest.param(
            (
                (
                    _MAIN_GO,
                    '\t"github.com/VINIClUS/limnopulse/internal/store"',
                    '\t. "github.com/VINIClUS/limnopulse/internal/store"',
                ),
                (_MAIN_GO, _MAIN_CALL, "LoadAll()"),
                (
                    _STORE_GO,
                    "func helper() {}",
                    "func helper() {}\n\nfunc LoadAll() { Store{}.Load() }",
                ),
            ),
            _UNRUN_STORE,
            "dot import of github.com/VINIClUS/limnopulse/internal/store",
            id="dot-import",
        ),
        pytest.param(
            (
                (_STORE_GO, "func (s Store) Load()", "  func (s Store) Load()"),
                (_MAIN_GO, _MAIN_CALL, "store.Store{}.Load()"),
            ),
            _UNRUN_STORE,
            "a func declared outside column 0",
            id="indented-func",
        ),
        # A template calls a method it names on the value it is given, out of the scan's sight.
        pytest.param(
            ((_TEMPLATE, "{{.RuleName}}", "{{.RuleName}} {{.Store.Load}}"),),
            _UNRUN_STORE,
            re.escape(f"a template names Load ({_TEMPLATE})"),
            id="embedded-template",
        ),
        pytest.param(
            (
                (
                    _MAIN_GO,
                    _MAIN_CALL,
                    f'{_MAIN_CALL}; _ = template.Must(template.New("x").Parse("{{{{.Load}}}}"))',
                ),
            ),
            _UNRUN_STORE,
            re.escape(f"a template names Load ({_MAIN_GO} template literal 0)"),
            id="template-literal",
        ),
        # A rune holding a double quote must not pair with the next string's quote.
        pytest.param(
            (
                (
                    _MAIN_GO,
                    _MAIN_CALL,
                    (
                        f"{_MAIN_CALL}; _ = '\"'; "
                        '_ = template.Must(template.New("x").Parse("{{.Load}}"))'
                    ),
                ),
            ),
            _UNRUN_STORE,
            re.escape(f"a template names Load ({_MAIN_GO} template literal 0)"),
            id="template-literal-after-a-rune",
        ),
    ],
)
def test_an_unrun_file_fails_closed(
    edits: tuple[tuple[str, str, str], ...], unrun: set[str], message: str
) -> None:
    sources = {**_UNRUN_FIXTURE, **_UNRUN_TEMPLATES}
    for path, old, new in edits:
        assert sources[path].count(old) == 1, (path, old)
        sources[path] = sources[path].replace(old, new)

    with pytest.raises(AssertionError, match=message):
        _assert_fixture_never_run(sources, frozenset(unrun))


def test_func_literals_are_not_declarations_outside_column_0() -> None:
    sources = dict(_UNRUN_FIXTURE)
    sources[_MAIN_GO] = sources[_MAIN_GO].replace(
        _MAIN_CALL,
        f"{_MAIN_CALL}\n\tf := func(n int) error {{ return nil }}\n"
        "\tg := func(next func(int) error) func(int) error { return next }\n\t_, _ = f, g",
    )

    _assert_fixture_never_run(sources, _UNRUN_STORE)


def test_a_binary_embed_is_read_without_failing_the_scan(tmp_path: Path) -> None:
    source = 'package assets\n\nimport _ "embed"\n\n//go:embed logo.png\nvar logo []byte\n'
    (tmp_path / "assets.go").write_text(source, encoding="utf-8")
    (tmp_path / "logo.png").write_bytes(b"\x89PNG\r\n\x1a\n" + bytes(range(256)) + b"{{.Load}}")
    code = go_sources.strip_comments(source)
    file = go_sources.GoFile(
        path=tmp_path / "assets.go",
        package=go_sources.MODULE + "internal/assets",
        code=code,
        imports=go_sources._imports(code),
    )

    embedded = _go_embedded_files([file])

    assert list(embedded) == [str(tmp_path / "logo.png")]
    # Its text parts are still read, so an action in a binary embed still counts.
    assert set(_go_template_methods([], embedded)) == {"Load"}


SQS_CONSUME_ACTIONS = frozenset(
    {"sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"}
)
AWS_IOT_PROVISIONING_FORBIDDEN = frozenset({"iot:updatething", "iot:createkeysandcertificate"})
AWS_IOT_PROVISIONING_QUEUES = frozenset(
    {
        f"{SETTING_RESOURCE}PROVISIONING_COMMANDS_QUEUE_URL",
        f"{SETTING_RESOURCE}DEVICE_CONNECTION_EVENTS_QUEUE_URL",
    }
)
AWS_IOT_PROVISIONING_FLOOR = {
    ("dynamodb:ConditionCheckItem", "table", ()),
    ("dynamodb:DeleteItem", "table", ()),
    ("dynamodb:GetItem", "table", ()),
    ("dynamodb:PutItem", "table", ()),
    ("dynamodb:Query", "table", ()),
    ("dynamodb:UpdateItem", "table", ()),
    ("dynamodb:PutItem", "audit", ()),
    *(
        (action, queue, ())
        for action in SQS_CONSUME_ACTIONS
        for queue in AWS_IOT_PROVISIONING_QUEUES
    ),
    *((action, *target) for action, target in IOT_ACTION_RESOURCES.items()),
}
_AWS_IOT_ADAPTER = "packages/core/src/limnopulse_core/adapters/aws_iot.py"
_AWS_IOT_WORKER = "packages/workers/src/limnopulse_workers/aws_iot_provisioning.py"
_SQS_ADAPTER = "packages/core/src/limnopulse_core/adapters/sqs_work_queue.py"
_DEVICE_CREDENTIALS = "packages/core/src/limnopulse_core/repositories/device_credentials.py"
AWS_IOT_PROVISIONING_REACHED = {
    (_AWS_IOT_WORKER, "main"),
    (_AWS_IOT_WORKER, "build_worker"),
    (_AWS_IOT_ADAPTER, "AwsIotDeviceIdentityProvider.create_certificate"),
    (_AWS_IOT_ADAPTER, "AwsIotDeviceIdentityProvider.list_device_integration_ids"),
    (_SQS_ADAPTER, "SqsWorkQueue.receive"),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_device_provisioning.py",
        "DynamoDeviceProvisioningRepository.list_device_credentials",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_device_provisioning.py",
        "DynamoDeviceProvisioningRepository.get_reconcile_cursor",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_device_provisioning.py",
        "DynamoDeviceProvisioningRepository.advance_reconcile_cursor",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_device_provisioning.py",
        "DynamoDeviceProvisioningRepository.list_pending_provisioning",
    ),
}
AWS_IOT_PROVISIONING_DYNAMIC_ATTRIBUTE_SITES = {
    *DYNAMIC_ATTRIBUTE_SITES,
    f"{_DEVICE_CREDENTIALS}::CredentialChange.__post_init__",
    f"{_DEVICE_CREDENTIALS}::IntegrationChange.__post_init__",
    f"{_AWS_IOT_WORKER}::missing_settings",
}


def test_aws_iot_provisioning_derivation_reaches_the_known_actions() -> None:
    modules = _closure_modules(AWS_IOT_PROVISIONING_ENTRY)
    sources = _PythonSources(list(modules))
    reached = {(function.module, function.qualname) for function in _reached(sources, modules)}
    required = _aws_iot_provisioning_required()

    assert reached >= AWS_IOT_PROVISIONING_REACHED
    assert required >= AWS_IOT_PROVISIONING_FLOOR
    assert {target for _, target, _ in required if target.startswith(SETTING_RESOURCE)} == (
        AWS_IOT_PROVISIONING_QUEUES
    )
    assert not {action.lower() for action, _, _ in required} & AWS_IOT_PROVISIONING_FORBIDDEN


def test_aws_iot_provisioning_scan_covers_its_modules_and_fails_closed() -> None:
    modules = dict(_closure_modules(AWS_IOT_PROVISIONING_ENTRY))
    sources = _PythonSources(list(modules.items()))
    workers = {module for module in modules if module.startswith("packages/workers/")}

    assert AWS_IOT_PROVISIONING_MODULES <= workers
    assert workers - AWS_IOT_PROVISIONING_MODULES == {
        "packages/workers/src/limnopulse_workers/__init__.py",
        "packages/workers/src/limnopulse_workers/settings.py",
    }
    assert not [
        module
        for module in modules
        if not module.startswith(("packages/workers/src/", "packages/core/src/"))
    ]
    assert sources.stray_operations == []
    assert sources.unclassified_access == []
    assert sources.table_mutations == []
    assert _dynamic_sites(modules.items()) == AWS_IOT_PROVISIONING_DYNAMIC_ATTRIBUTE_SITES
    assert sources.table_assignments
    for attribute, value, function, where in sources.table_assignments:
        assert value == attribute, where
        assert function is not None and attribute in function.params(), where
    for module in workers:
        text = modules[module]
        assert set(re.findall(r"\bdynamodb_\w+_table\b", text)) <= {
            "dynamodb_domain_table",
            "dynamodb_audit_table",
        }, module
        for call in (node for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Call)):
            for argument in call.args:
                assert "dynamodb_audit_table" not in ast.unparse(argument), ast.unparse(call)
            for keyword in call.keywords:
                carried = ast.unparse(keyword.value)
                if "dynamodb_audit_table" in carried:
                    assert keyword.arg == "audit_table_name", ast.unparse(call)
                if "dynamodb_domain_table" in carried:
                    assert keyword.arg != "audit_table_name", ast.unparse(call)


@pytest.mark.parametrize(
    ("module", "old", "new", "expected"),
    [
        pytest.param(
            _SQS_ADAPTER,
            "    ) -> list[WorkQueueMessage]:\n",
            "    ) -> list[WorkQueueMessage]:\n"
            "        self._client.get_queue_attributes(QueueUrl=self._queue_url)\n",
            ("sqs:GetQueueAttributes", f"{SETTING_RESOURCE}PROVISIONING_COMMANDS_QUEUE_URL", ()),
            id="queue-attributes",
        ),
        pytest.param(
            _AWS_IOT_WORKER,
            "queue_url=settings.device_connection_events_queue_url",
            'queue_url="https://sqs.example.test/queue"',
            "cannot resolve the queue",
            id="queue-not-from-a-setting",
        ),
        pytest.param(
            _AWS_IOT_ADAPTER,
            '        details = {"thing_name": thing}\n',
            "        self._client.describe_thing(thingName=thing)\n"
            '        details = {"thing_name": thing}\n',
            "iot:DescribeThing: no resource model",
            id="unmodelled-iot-action",
        ),
        pytest.param(
            _AWS_IOT_WORKER,
            "    repository = DynamoDeviceProvisioningRepository(\n",
            "    iot.create_keys_and_certificate(setAsActive=False)\n"
            "    repository = DynamoDeviceProvisioningRepository(\n",
            "may call ['iot:CreateKeysAndCertificate'] on a client the scan cannot see",
            id="unseen-client",
        ),
    ],
)
def test_a_new_provisioning_call_is_derived_or_fails_the_scan(
    module: str, old: str, new: str, expected: Grant | str
) -> None:
    modules = dict(_closure_modules(AWS_IOT_PROVISIONING_ENTRY))
    assert modules[module].count(old) == 1
    modules[module] = modules[module].replace(old, new)

    if isinstance(expected, str):
        with pytest.raises(AssertionError, match=re.escape(expected)):
            _python_principal_required(tuple(modules.items()))
        return
    derived = _python_principal_required(tuple(modules.items()))
    assert expected in derived - _aws_iot_provisioning_required()


BILLING_QUEUE = f"{SETTING_RESOURCE}BILLING_EVENTS_QUEUE_URL"
BILLING_WORKER_GRANTS = {
    (
        "cloudwatch:PutMetricData",
        "*",
        ("StringEquals", "cloudwatch:namespace", ("Limnopulse/Workers",)),
    ),
    ("dynamodb:ConditionCheckItem", "table", ()),
    ("dynamodb:GetItem", "table", ()),
    ("dynamodb:PutItem", "audit", ()),
    ("dynamodb:PutItem", "table", ()),
    ("dynamodb:Query", "table", ()),
    ("dynamodb:UpdateItem", "table", ()),
    *((action, BILLING_QUEUE, ()) for action in SQS_CONSUME_ACTIONS),
}
_BILLING_REPOSITORY = "packages/core/src/limnopulse_core/adapters/dynamodb_billing.py"
_BILLING_WORKER = "packages/workers/src/limnopulse_workers/billing.py"
_BILLING_CLOUDWATCH = "packages/workers/src/limnopulse_workers/billing_cloudwatch.py"
_BILLING_NOTICES = "packages/workers/src/limnopulse_workers/billing_notice_outbox.py"
BILLING_WORKER_REACHED = {
    (_BILLING_WORKER, "main"),
    (_BILLING_WORKER, "build_worker"),
    (_BILLING_CLOUDWATCH, "PassMetricsPublisher._put"),
    (_SQS_ADAPTER, "SqsWorkQueue.receive"),
    (_BILLING_REPOSITORY, "DynamoBillingRepository.list_billed_tenants"),
    (_BILLING_REPOSITORY, "DynamoBillingRepository.measure_usage"),
    (_BILLING_REPOSITORY, "DynamoBillingRepository.save_billing_account"),
    (_BILLING_REPOSITORY, "DynamoBillingRepository.save_recount"),
    (_BILLING_REPOSITORY, "DynamoBillingRepository.settle_event_receipt"),
    (_BILLING_NOTICES, "DynamoBillingNoticeOutbox.list_intents"),
    (_BILLING_NOTICES, "DynamoBillingNoticeOutbox.read_handoff"),
    (_BILLING_NOTICES, "DynamoBillingNoticeOutbox.has_active_member"),
    (_BILLING_NOTICES, "DynamoBillingNoticeOutbox.write_intent"),
    (_BILLING_NOTICES, "DynamoBillingNoticeOutbox.cancel_intent"),
}
BILLING_OPERATOR_WRITES = {
    "DynamoBillingRepository.create_billing_account",
    "DynamoBillingRepository.create_enterprise_plan_version",
    "DynamoBillingRepository.link_provider_customer",
}


def test_the_billing_worker_needs_exactly_these_grants() -> None:
    modules = _closure_modules(BILLING_WORKER_ENTRY)
    reached = {
        (function.module, function.qualname)
        for function in _reached(_PythonSources(list(modules)), modules)
    }

    assert reached >= BILLING_WORKER_REACHED
    assert not {qualname for _, qualname in reached} & BILLING_OPERATOR_WRITES
    assert _billing_worker_required() == BILLING_WORKER_GRANTS


def test_the_billing_worker_scan_covers_its_modules_and_fails_closed() -> None:
    modules = dict(_closure_modules(BILLING_WORKER_ENTRY))
    sources = _PythonSources(list(modules.items()))
    workers = {module for module in modules if module.startswith("packages/workers/")}

    assert workers - BILLING_WORKER_MODULES == {
        "packages/workers/src/limnopulse_workers/__init__.py",
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning_liveness.py",
        "packages/workers/src/limnopulse_workers/settings.py",
    }
    assert workers >= BILLING_WORKER_MODULES
    assert sources.stray_operations == []
    assert sources.unclassified_access == []
    assert sources.table_mutations == []
    assert _dynamic_sites(modules.items()) == DYNAMIC_ATTRIBUTE_SITES
    assert modules[_BILLING_WORKER].count("settings.dynamodb_audit_table") == 1
    assert "audit_table_name=settings.dynamodb_audit_table" in modules[_BILLING_WORKER]


@pytest.mark.parametrize(
    ("module", "old", "new", "expected"),
    [
        pytest.param(
            _BILLING_WORKER,
            "queue_url=settings.billing_events_queue_url",
            'queue_url="https://sqs.example.test/queue"',
            "cannot resolve the queue",
            id="queue-not-from-a-setting",
        ),
        pytest.param(
            _BILLING_CLOUDWATCH,
            "Namespace=self._namespace.value",
            'Namespace="Limnopulse/Other"',
            "the namespace is not the one of the setting",
            id="namespace-not-from-the-setting",
        ),
        pytest.param(
            _BILLING_CLOUDWATCH,
            "self._client.put_metric_data(",
            "self._client.put_dashboard(",
            "cloudwatch:PutDashboard: no resource model",
            id="another-cloudwatch-call",
        ),
        pytest.param(
            _BILLING_WORKER,
            "    lane: EventLane | None = None\n",
            "    lane: EventLane | None = None\n    write = store.usage.change\n",
            ("dynamodb:UpdateItem", "table", ()),
            id="counter-update",
        ),
        pytest.param(
            _BILLING_NOTICES,
            '            {"Put": self.put_new_request(intent_to_item(intent))},\n',
            '            {"Put": self.put_new_request(intent_to_item(intent))},\n'
            '            {"Delete": self.condition_check_request(_intent_key(intent))},\n',
            ("dynamodb:DeleteItem", "table", ()),
            id="notice-delete",
        ),
    ],
)
def test_a_new_billing_call_is_derived_or_fails_the_scan(
    module: str, old: str, new: str, expected: Grant | str
) -> None:
    modules = dict(_closure_modules(BILLING_WORKER_ENTRY))
    assert modules[module].count(old) == 1
    modules[module] = modules[module].replace(old, new)

    if isinstance(expected, str):
        with pytest.raises(AssertionError, match=re.escape(expected)):
            _python_principal_required(tuple(modules.items()))
        return
    assert expected in _python_principal_required(tuple(modules.items()))


_API_MAIN = "packages/api/src/limnopulse_api/main.py"
_API_BILLING = "packages/api/src/limnopulse_api/adapters/stripe_composition.py"
_API_BILLING_EVENTS = "packages/api/src/limnopulse_api/adapters/sqs_billing_events.py"


def test_the_api_sends_to_exactly_two_queues() -> None:
    assert _api_queue_required(_closure_modules(API_ENTRY)) == {
        ("sqs:SendMessage", f"{SETTING_RESOURCE}BILLING_EVENTS_QUEUE_URL", ()),
        ("sqs:SendMessage", f"{SETTING_RESOURCE}PROVISIONING_COMMANDS_QUEUE_URL", ()),
    }


@pytest.mark.parametrize(
    ("module", "old", "new", "expected"),
    [
        pytest.param(
            _API_BILLING_EVENTS,
            "self.client.send_message,",
            "self.client.delete_message,",
            ("sqs:DeleteMessage", f"{SETTING_RESOURCE}BILLING_EVENTS_QUEUE_URL", ()),
            id="another-queue-call",
        ),
        pytest.param(
            _API_BILLING_EVENTS,
            "    async def publish(",
            "    def delete_message(self) -> None:\n"
            "        self.client.delete_message(QueueUrl=self.queue_url)\n\n"
            "    async def publish(",
            ("sqs:DeleteMessage", f"{SETTING_RESOURCE}BILLING_EVENTS_QUEUE_URL", ()),
            id="method-named-like-the-call",
        ),
        pytest.param(
            _API_BILLING_EVENTS,
            "self.client.send_message,",
            "self.sender.send_message,",
            "a queue call that the scan cannot see",
            id="unseen-client",
        ),
        pytest.param(
            _API_BILLING_EVENTS,
            "    async def publish(",
            "    def extra(self) -> None:\n"
            "        self.sqs.delete_message(QueueUrl=self.queue_url)\n\n"
            "    def delete_message(self) -> None:\n"
            "        return None\n\n"
            "    async def publish(",
            "a queue call that the scan cannot see",
            id="unseen-client-named-like-a-method",
        ),
        pytest.param(
            _API_BILLING_EVENTS,
            "    async def publish(",
            "    def extra(self) -> None:\n"
            '        getattr(self.client, "delete_message")(QueueUrl=self.queue_url)\n\n'
            "    async def publish(",
            "a queue call that the scan cannot see",
            id="call-by-getattr",
        ),
        pytest.param(
            _API_BILLING_EVENTS,
            "QueueUrl=self.queue_url,",
            "",
            "the queue is not a QueueUrl keyword",
            id="no-queue",
        ),
        pytest.param(
            _API_BILLING,
            "settings.billing_events_queue_url.strip()",
            '"https://sqs.example.test/queue"',
            "cannot resolve the queue",
            id="queue-not-from-a-setting",
        ),
        pytest.param(
            _API_BILLING,
            "settings.billing_events_queue_url.strip()",
            "settings.device_connection_events_queue_url.strip()",
            "cannot resolve the queue",
            id="setting-of-another-package",
        ),
        pytest.param(
            _API_MAIN,
            "queue_url=composed.events_queue_url",
            "queue_url=composed.unknown_queue_url",
            "cannot resolve the queue",
            id="unknown-field",
        ),
        pytest.param(
            _API_MAIN,
            "queue_url=composed.events_queue_url",
            "queue_url=composed.gateway",
            "cannot resolve the queue",
            id="another-field",
        ),
    ],
)
def test_a_new_queue_call_of_the_api_is_derived_or_fails_the_scan(
    module: str, old: str, new: str, expected: Grant | str
) -> None:
    modules = dict(_closure_modules(API_ENTRY))
    assert modules[module].count(old) == 1
    modules[module] = modules[module].replace(old, new)

    if isinstance(expected, str):
        with pytest.raises(AssertionError, match=re.escape(expected)):
            _api_queue_required(tuple(modules.items()))
        return
    assert expected in _api_queue_required(tuple(modules.items()))


def test_the_writes_of_the_workers_alone_are_not_exported_for_the_api() -> None:
    exported = {write.site.split("::")[1] for write in _api_writes()}
    every = {write.site.split("::")[1] for write in _api_sources().writes()}

    assert every - exported == WORKER_ONLY_CORE_WRITES


def test_a_worker_write_that_the_api_starts_to_name_fails_the_scan() -> None:
    planted = [("packages/api/src/limnopulse_api/planted.py", "write = store.save_recount\n")]

    with pytest.raises(AssertionError, match=r"planted\.py names .*save_recount"):
        _writes_outside_the_api(planted, _api_sources().writes(), WORKER_ONLY_CORE_WRITES)
    with pytest.raises(AssertionError, match="no longer a write"):
        _writes_outside_the_api([], _api_sources().writes(), frozenset({"Store.gone"}))
