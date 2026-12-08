"""Per-item DynamoDB authorization of the runtime writes (issue #108).

DynamoDB authorizes every item of a `TransactWriteItems` call on its own: a `Put` needs
`dynamodb:PutItem`, an `Update` `dynamodb:UpdateItem`, a `Delete` `dynamodb:DeleteItem` and a
`ConditionCheck` `dynamodb:ConditionCheckItem`, each on the ARN of the table that the item names
(developer guide, "Using IAM with DynamoDB transactions"). IAM has no `dynamodb:TransactWriteItems`
action at all.

These tests derive every transaction item and every standalone write from the sources of the two
runtime principals in `infra/opentofu/iam_runtime.tf`:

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

A third principal, `telemetry_ingest`, runs the telemetry ingest worker (`limnopulse_workers`). The
user and its grants exist only behind `var.telemetry_ingress` (`ingestion_queues.tf`). Its writes
are the ones reachable from the worker's compose entrypoint. The operator tools in `admin/` and the
redrive service they drive run under the operator's own credentials, never in the worker. The same
scanner derives the worker's writes over the modules the worker imports, and they must be granted
on the right table by the attachments that come with the user.

ADR-020 gives every Go worker role its own principal (`iam_principal` in `ops/workers/roles.yaml`,
declared in `workers.tf`). The shared `workers` user above is deprecated and keeps its tests until
it is removed. Each per-role principal must grant exactly what its role's Go import closure,
rooted at `cmd/<role>`, calls: every AWS operation and transaction item, the table or index each
Query names, and each service's resources (queues, secret, SES identity and configuration set,
the unit-health namespace). Nothing more, nothing less, and nothing the scan cannot model.
"""

import ast
import collections
import copy
import functools
import itertools
import os
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import botocore.session
import pytest

from tests.support import go_sources
from tests.support.worker_roles import load_roles, roles_by_name
from tests.unit.test_ingestion_compose import ENTRYPOINT
from tests.unit.test_opentofu_infra import _list_items, _matching_brace, _parse_hcl_body, _unquote

ROOT = Path(__file__).resolve().parents[2]
IAM_RUNTIME = ROOT / "infra" / "opentofu" / "iam_runtime.tf"
API_PACKAGE = ROOT / "packages" / "api" / "src" / "limnopulse_api"
CORE_PACKAGE = ROOT / "packages" / "core" / "src" / "limnopulse_core"
WORKERS_PACKAGE = ROOT / "packages" / "workers" / "src" / "limnopulse_workers"
INGRESS_PACKAGE = ROOT / "packages" / "ingress" / "src" / "limnopulse_ingress"
PACKAGE_SOURCES = {
    package.name: package.parent
    for package in (API_PACKAGE, CORE_PACKAGE, INGRESS_PACKAGE, WORKERS_PACKAGE)
}
API_SETTINGS = API_PACKAGE / "core" / "config.py"

ITEM_ACTIONS = {
    "Put": "dynamodb:PutItem",
    "Update": "dynamodb:UpdateItem",
    "Delete": "dynamodb:DeleteItem",
    "ConditionCheck": "dynamodb:ConditionCheckItem",
}
# boto3 client write methods. Functions that only forward their request parameter to one of them
# (`DynamoV2RepositoryBase.put_item_sync`, its async `put_item`, ...) are derived as writes too.
PY_WRITE_METHODS = {
    "put_item": "dynamodb:PutItem",
    "update_item": "dynamodb:UpdateItem",
    "delete_item": "dynamodb:DeleteItem",
    "batch_write_item": "dynamodb:BatchWriteItem",
}
# PartiQL has no single action, and these access paths hide the operation or the table: each
# must be classified by hand before a test can pass.
PY_UNCLASSIFIED_ACCESS = {
    "execute_statement",
    "batch_execute_statement",
    "execute_transaction",
    "Table",
    "batch_writer",
}
GO_STANDALONE_WRITES = {
    "PutItem": "dynamodb:PutItem",
    "UpdateItem": "dynamodb:UpdateItem",
    "DeleteItem": "dynamodb:DeleteItem",
    "BatchWriteItem": "dynamodb:BatchWriteItem",
    "ExecuteStatement": "unclassified:PartiQL",
    "BatchExecuteStatement": "unclassified:PartiQL",
    "ExecuteTransaction": "unclassified:PartiQL",
}
WRITE_ACTIONS = {
    action.lower()
    for action in (
        *ITEM_ACTIONS.values(),
        *PY_WRITE_METHODS.values(),
        *GO_STANDALONE_WRITES.values(),
    )
}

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
    ("dynamodb:ConditionCheckItem", "domain"),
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
        "packages/api/src/limnopulse_api/adapters/notification_preferences.py",
        "DynamoNotificationPreferenceRepository.save",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_ingest_credentials.py",
        "DynamoIngestCredentialRepository.create_ingest_credential",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_ingest_credentials.py",
        "DynamoIngestCredentialRepository.revoke_ingest_credential",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.transition_integration_account",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.transition_device_integration",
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

_DOMAIN_READS = {("dynamodb:GetItem", "domain"), ("dynamodb:Query", "domain")}
REQUIRED_DYNAMODB_GRANTS = {
    "api": {
        *_DOMAIN_READS,
        ("dynamodb:Query", "domain/index/*"),
        ("dynamodb:PutItem", "domain"),
        ("dynamodb:UpdateItem", "domain"),
        ("dynamodb:ConditionCheckItem", "domain"),
        ("dynamodb:DeleteItem", "domain"),
        ("dynamodb:PutItem", "audit"),
        ("dynamodb:Query", "audit"),
    },
    "workers": {
        *_DOMAIN_READS,
        ("dynamodb:Query", "domain/index/*"),
        ("dynamodb:UpdateItem", "domain"),
        ("dynamodb:ConditionCheckItem", "domain"),
        ("dynamodb:PutItem", "domain"),
    },
}
LEGACY_INDEX_GRANTS = {
    "api": {
        ("dynamodb:GetItem", "domain/index/*"),
        ("dynamodb:PutItem", "domain/index/*"),
        ("dynamodb:UpdateItem", "domain/index/*"),
    },
    "workers": {
        ("dynamodb:GetItem", "domain/index/*"),
        ("dynamodb:UpdateItem", "domain/index/*"),
    },
}
# Flag-gated attachments in iam_runtime.tf: (resource, user, policy). Their policies live in other
# files and are out of scope here, so no new gated attachment may slip a DynamoDB grant in.
GATED_ATTACHMENTS = {
    ("api_telegram_webhook_secret", "api", "telegram_webhook_secret_reader"),
    ("api_provisioning_commands", "api", "api_provisioning_commands"),
    ("workers_telegram", "workers", "telegram_worker"),
    ("workers_email", "workers", "email_worker"),
}
IAM_RUNTIME_BLOCK_KINDS = {
    ("resource", "aws_iam_user"),
    ("resource", "aws_iam_policy"),
    ("resource", "aws_iam_user_policy_attachment"),
    ("data", "aws_iam_policy_document"),
}

_RESOURCES = {
    "aws_dynamodb_table.domain.arn": "domain",
    '"${aws_dynamodb_table.domain.arn}/index/*"': "domain/index/*",
    "aws_dynamodb_table.audit.arn": "audit",
}
_TABLES = {"domain", "audit"}


def _norm(pairs: set[tuple[str, str]]) -> set[tuple[str, str]]:
    """IAM action names are case-insensitive."""
    return {(action.lower(), resource) for action, resource in pairs}


# --- Python: transaction items and standalone writes -------------------------------------------

_DOMAIN_TABLE_EXPRESSIONS = {"self.table_name", "self.domain_table_name"}
_AUDIT_TABLE_EXPRESSIONS = {"self.audit_table_name"}
_TABLE_ATTRIBUTES = {"table_name", "domain_table_name", "audit_table_name"}
_MAX_DEPTH = 25


@dataclass(eq=False)
class _Function:
    module: str
    node: ast.FunctionDef | ast.AsyncFunctionDef
    parent: "_Function | None"
    is_method: bool
    qualname: str

    def positional(self) -> list[str]:
        return [arg.arg for arg in [*self.node.args.posonlyargs, *self.node.args.args]]

    def params(self) -> set[str]:
        return {*self.positional(), *(arg.arg for arg in self.node.args.kwonlyargs)}


@dataclass(eq=False)
class _Scope:
    function: _Function | None
    bindings: dict[str, tuple[ast.expr, "_Scope"]] = field(default_factory=dict)


@dataclass(frozen=True)
class _Write:
    site: str
    operation: str
    action: str
    tables: frozenset[str]
    standalone: bool


def _api_modules() -> list[Path]:
    return sorted(path for package in (API_PACKAGE, CORE_PACKAGE) for path in package.rglob("*.py"))


def _own_nodes(function: ast.AST) -> Iterator[ast.AST]:
    """Nodes of a function body, without descending into nested functions or classes."""
    pending = list(ast.iter_child_nodes(function))
    while pending:
        node = pending.pop()
        yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            pending.extend(ast.iter_child_nodes(node))


def _name_of(expr: ast.expr) -> str | None:
    if isinstance(expr, ast.Attribute):
        return expr.attr
    if isinstance(expr, ast.Name):
        return expr.id
    return None


def _is_constant_value(expr: ast.expr) -> bool:
    return isinstance(expr, ast.Constant)


class _PythonSources:
    """An index of the API sources and a small resolver for the table each request names.

    A request's table is the value of its `TableName` key, followed through `**` spreads,
    subscripts, helper calls (arguments bound to parameters), local assignments and, for an
    unbound parameter, every call site of the function. Any shape the resolver does not know
    fails the test instead of guessing.
    """

    def __init__(self, sources: list[tuple[str, str]]) -> None:
        self.functions: dict[str, list[_Function]] = {}
        self.calls: dict[str, list[tuple[ast.Call, _Function | None]]] = {}
        self.all_calls: list[tuple[ast.Call, _Function | None, str]] = []
        self.items: list[tuple[str, ast.expr, _Function | None, str]] = []
        self.table_mutations: list[str] = []
        self.stray_operations: list[str] = []
        self.unclassified_access: list[str] = []
        self.table_assignments: list[tuple[str, str, _Function | None, str]] = []
        for module, text in sources:
            tree = ast.parse(text)
            item_keys: set[int] = set()
            self._walk(tree, module, None, None, item_keys)
            self._find_strays(tree, module, item_keys)
            self._find_write_values(tree, module)

    @classmethod
    def from_paths(cls, paths: list[Path]) -> "_PythonSources":
        return cls(
            [
                (path.relative_to(ROOT).as_posix(), path.read_text(encoding="utf-8"))
                for path in paths
            ]
        )

    def _walk(
        self,
        node: ast.AST,
        module: str,
        function: _Function | None,
        cls: str | None,
        item_keys: set[int],
    ) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                self._walk(child, module, function, child.name, item_keys)
                continue
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if child.name in _TABLE_ATTRIBUTES:  # e.g. a `table_name` property
                    self.table_mutations.append(f"{module}:{child.lineno}")
                prefix = function.qualname if function else cls
                qualname = f"{prefix}.{child.name}" if prefix else child.name
                defined = _Function(
                    module, child, function, function is None and bool(cls), qualname
                )
                self.functions.setdefault(child.name, []).append(defined)
                self._walk(child, module, defined, None, item_keys)
                continue
            self._record(child, module, function, item_keys)
            self._walk(child, module, function, cls, item_keys)

    def _record(
        self, node: ast.AST, module: str, function: _Function | None, item_keys: set[int]
    ) -> None:
        where = f"{module}:{getattr(node, 'lineno', '?')}"
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=True):
                if (
                    key is not None
                    and not isinstance(key, ast.Constant)
                    and self._names_table(value)
                ):
                    # `{op: {"TableName": ...}}`: an item whose operation the scan cannot name.
                    self.stray_operations.append(f"{where}: [{ast.unparse(key)}]")
            operations = [
                (key, value)
                for key, value in zip(node.keys, node.values, strict=True)
                if isinstance(key, ast.Constant) and key.value in ITEM_ACTIONS
            ]
            for key, value in operations:
                item_keys.add(id(key))
                if _is_constant_value(value):
                    continue  # `{"Update": "n/a"}` cannot be a transaction item
                assert len(node.keys) == 1, f"{where}: a transaction item has exactly one key"
                self.items.append((key.value, value, function, where))
        elif isinstance(node, ast.Call):
            name = _name_of(node.func)
            if name:
                self.calls.setdefault(name, []).append((node, function))
            self.all_calls.append((node, function, where))
            if name in PY_UNCLASSIFIED_ACCESS or (
                name == "resource" and "boto3" in ast.unparse(node.func)
            ):
                self.unclassified_access.append(f"{where}: {ast.unparse(node.func)}")
            if name == "getattr" and (
                any(
                    isinstance(arg, ast.Constant)
                    and arg.value
                    in {*PY_WRITE_METHODS, *PY_UNCLASSIFIED_ACCESS, "transact_write_items"}
                    for arg in node.args
                )
                or (
                    len(node.args) > 1
                    and not isinstance(node.args[1], ast.Constant)
                    and "client" in ast.unparse(node.args[0])
                )
            ):
                self.unclassified_access.append(f"{where}: {ast.unparse(node)}")
            if (
                name == "setattr"
                and len(node.args) > 1
                and not (
                    isinstance(node.args[1], ast.Constant)
                    and node.args[1].value not in _TABLE_ATTRIBUTES
                )
            ):
                self.table_mutations.append(where)
            if name in {"update", "setdefault"} and self._sets_table_name(node):
                self.table_mutations.append(where)
        if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if (
                    isinstance(target, ast.Subscript)
                    and isinstance(target.slice, ast.Constant)
                    and target.slice.value == "TableName"
                ):
                    self.table_mutations.append(where)
                if (
                    function is None
                    and isinstance(target, ast.Name)
                    and target.id in _TABLE_ATTRIBUTES
                ):
                    self.table_mutations.append(where)  # a class-level or module-level table
                if (
                    isinstance(target, ast.Attribute)
                    and ast.unparse(target)
                    in {*_DOMAIN_TABLE_EXPRESSIONS, *_AUDIT_TABLE_EXPRESSIONS}
                    and node.value is not None
                ):
                    self.table_assignments.append(
                        (target.attr, ast.unparse(node.value), function, where)
                    )
            if isinstance(node, ast.AugAssign) and self._names_table(node.value):
                self.table_mutations.append(where)

    @staticmethod
    def _names_table(expr: ast.expr) -> bool:
        return isinstance(expr, ast.Dict) and any(
            isinstance(key, ast.Constant) and key.value == "TableName" for key in expr.keys
        )

    def _sets_table_name(self, call: ast.Call) -> bool:
        if any(keyword.arg == "TableName" for keyword in call.keywords):
            return True
        if call.args and isinstance(call.args[0], ast.Constant):
            return call.args[0].value == "TableName"
        return any(self._names_table(arg) for arg in call.args)

    def _find_strays(self, tree: ast.AST, module: str, item_keys: set[int]) -> None:
        """Operation names outside an item key or a subscript read: items the scan cannot see."""
        allowed = set(item_keys)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Subscript)
                and isinstance(node.ctx, ast.Load)
                and isinstance(node.slice, ast.Constant)
            ):
                allowed.add(id(node.slice))
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and node.value in ITEM_ACTIONS:
                if id(node) not in allowed:
                    self.stray_operations.append(f"{module}:{node.lineno}: {node.value!r}")
            elif isinstance(node, ast.keyword) and node.arg in ITEM_ACTIONS:
                self.stray_operations.append(f"{module}:{node.value.lineno}: {node.arg}=")

    def _find_write_values(self, tree: ast.AST, module: str) -> None:
        """A write method used other than as a call or a positional call argument."""
        allowed: set[int] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                allowed.add(id(node.func))
                allowed.update(id(arg) for arg in node.args)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Attribute)
                and node.attr in {*PY_WRITE_METHODS, *PY_UNCLASSIFIED_ACCESS}
                and id(node) not in allowed
            ):
                self.unclassified_access.append(f"{module}:{node.lineno}: {ast.unparse(node)}")

    # Resolution -------------------------------------------------------------------------------

    def lookup(self, name: str, module: str | None) -> list[_Function]:
        candidates = self.functions.get(name, [])
        local = [function for function in candidates if function.module == module]
        return local or candidates

    def bind(self, function: _Function, call: ast.Call, caller: _Scope) -> _Scope:
        positional = function.positional()
        if function.is_method and isinstance(call.func, ast.Attribute):
            positional = positional[1:]
        bindings: dict[str, tuple[ast.expr, _Scope]] = {}
        for name, argument in zip(positional, call.args, strict=False):
            assert not isinstance(argument, ast.Starred), ast.unparse(call)
            bindings[name] = (argument, caller)
        for keyword in call.keywords:
            assert keyword.arg is not None, ast.unparse(call)
            bindings[keyword.arg] = (keyword.value, caller)
        return _Scope(function, bindings)

    def request_tables(self, expr: ast.expr, scope: _Scope, depth: int = 0) -> set[str]:
        """The tables named by the request dict that `expr` evaluates to."""
        self._guard(expr, depth)
        if isinstance(expr, ast.Dict):
            table: ast.expr | None = None
            spreads: list[ast.expr] = []
            for key, value in zip(expr.keys, expr.values, strict=True):
                if key is None:
                    # A later spread may override an explicit TableName: not modelled.
                    assert table is None, f"a spread after TableName: {ast.unparse(expr)}"
                    spreads.append(value)
                elif isinstance(key, ast.Constant) and key.value == "TableName":
                    table = value
            if table is not None:
                return self.table(table, scope, depth + 1)
            assert len(spreads) == 1, f"cannot resolve the request {ast.unparse(expr)}"
            return self.request_tables(spreads[0], scope, depth + 1)
        if isinstance(expr, ast.Subscript) and isinstance(expr.slice, ast.Constant):
            return self.member_tables(expr.value, expr.slice.value, scope, depth + 1)
        if isinstance(expr, ast.Call):
            return self._returns(expr, scope, depth, self.request_tables)
        if isinstance(expr, ast.Name):
            return self._name(expr.id, scope, depth, self.request_tables)
        if isinstance(expr, ast.IfExp):
            return self.request_tables(expr.body, scope, depth + 1) | self.request_tables(
                expr.orelse, scope, depth + 1
            )
        raise AssertionError(f"cannot resolve the request {ast.unparse(expr)}")

    def member_tables(self, expr: ast.expr, key: object, scope: _Scope, depth: int) -> set[str]:
        """The tables of the request stored under `key` of the dict that `expr` evaluates to."""
        self._guard(expr, depth)

        def member(value: ast.expr, inner: _Scope, level: int) -> set[str]:
            return self.member_tables(value, key, inner, level)

        if isinstance(expr, ast.Dict):
            values = [
                value
                for item_key, value in zip(expr.keys, expr.values, strict=True)
                if isinstance(item_key, ast.Constant) and item_key.value == key
            ]
            assert values, f"no {key!r} in {ast.unparse(expr)}"
            return self.request_tables(values[-1], scope, depth + 1)
        if isinstance(expr, ast.Call):
            return self._returns(expr, scope, depth, member)
        if isinstance(expr, ast.Name):
            return self._name(expr.id, scope, depth, member)
        raise AssertionError(f"cannot resolve {ast.unparse(expr)}[{key!r}]")

    def table(self, expr: ast.expr, scope: _Scope, depth: int = 0) -> set[str]:
        """The table kind that a `TableName` expression evaluates to."""
        self._guard(expr, depth)
        if isinstance(expr, ast.IfExp):
            return self.table(expr.body, scope, depth + 1) | self.table(
                expr.orelse, scope, depth + 1
            )
        text = ast.unparse(expr)
        if text in _AUDIT_TABLE_EXPRESSIONS:
            return {"audit"}
        if text in _DOMAIN_TABLE_EXPRESSIONS:
            return {"domain"}
        if isinstance(expr, ast.Name):
            return self._name(expr.id, scope, depth, self.table)
        if isinstance(expr, ast.Call):
            return self._returns(expr, scope, depth, self.table)
        raise AssertionError(f"unknown table expression {text}")

    def _guard(self, expr: ast.expr, depth: int) -> None:
        assert depth <= _MAX_DEPTH, f"resolution too deep at {ast.unparse(expr)}"

    def _name(
        self,
        name: str,
        scope: _Scope,
        depth: int,
        resolve: Callable[[ast.expr, _Scope, int], set[str]],
    ) -> set[str]:
        current: _Scope | None = scope
        while current is not None:
            if name in current.bindings:
                expr, caller = current.bindings[name]
                return resolve(expr, caller, depth + 1)
            function = current.function
            if function is None:
                break
            assigned = [
                node.value
                for node in _own_nodes(function.node)
                if (
                    isinstance(node, ast.Assign)
                    and any(isinstance(t, ast.Name) and t.id == name for t in node.targets)
                )
                or (
                    isinstance(node, (ast.AnnAssign, ast.NamedExpr))
                    and isinstance(node.target, ast.Name)
                    and node.target.id == name
                    and node.value is not None
                )
            ]
            if name in function.params():
                # A rebound parameter holds either the caller's value or the new one.
                result = self._call_sites(function, name, depth, resolve)
                return result.union(*(resolve(value, current, depth + 1) for value in assigned))
            if assigned:
                return set().union(*(resolve(value, current, depth + 1) for value in assigned))
            current = _Scope(function.parent) if function.parent else None
        raise AssertionError(f"cannot resolve the name {name}")

    def _returns(
        self,
        call: ast.Call,
        scope: _Scope,
        depth: int,
        resolve: Callable[[ast.expr, _Scope, int], set[str]],
    ) -> set[str]:
        name = _name_of(call.func)
        module = scope.function.module if scope.function else None
        candidates = self.lookup(name, module) if name else []
        assert candidates, f"cannot resolve the call {ast.unparse(call)}"
        result: set[str] = set()
        for function in candidates:
            returns = [
                node.value
                for node in _own_nodes(function.node)
                if isinstance(node, ast.Return) and node.value is not None
            ]
            assert returns, f"{function.qualname} returns nothing"
            bound = self.bind(function, call, scope)
            for value in returns:
                result |= resolve(value, bound, depth + 1)
        return result

    def _call_sites(
        self,
        function: _Function,
        param: str,
        depth: int,
        resolve: Callable[[ast.expr, _Scope, int], set[str]],
    ) -> set[str]:
        result: set[str] = set()
        for call, caller in self.calls.get(function.node.name, []):
            caller_module = caller.module if caller else None
            if not any(f is function for f in self.lookup(function.node.name, caller_module)):
                continue
            bound = self.bind(function, call, _Scope(caller))
            assert param in bound.bindings, f"{ast.unparse(call)} leaves {param} unbound"
            expr, caller_scope = bound.bindings[param]
            result |= resolve(expr, caller_scope, depth + 1)
        assert result, f"no call site binds {function.qualname}({param})"
        return result

    # Writes -----------------------------------------------------------------------------------

    def _write_parts(
        self, call: ast.Call, methods: dict[str, str]
    ) -> Iterator[tuple[str, list[ast.expr], ast.expr | None]]:
        """(method, request expressions, TableName keyword) of each write that `call` makes."""
        name = _name_of(call.func)
        if name in methods:
            requests = [*call.args, *(kw.value for kw in call.keywords if kw.arg is None)]
            table = next((kw.value for kw in call.keywords if kw.arg == "TableName"), None)
            yield name, requests, table
        for argument in call.args:
            reference = _name_of(argument)
            if reference in methods and isinstance(argument, (ast.Attribute, ast.Name)):
                others = [arg for arg in call.args if arg is not argument]
                yield reference, [*others, *(kw.value for kw in call.keywords)], None

    def _write_sites(
        self,
    ) -> list[tuple[str, str, list[ast.expr], ast.expr | None, _Function, str]]:
        methods = dict(PY_WRITE_METHODS)
        while True:
            sites = []
            forwarders: dict[str, str] = {}
            for call, function, where in self.all_calls:
                for method, requests, table in self._write_parts(call, methods):
                    assert function is not None, f"{where}: a write outside a function"
                    forwards = (
                        table is None
                        and requests
                        and all(
                            isinstance(r, ast.Name)
                            and r.id in function.params()
                            and not self._rebinds(function, r.id)
                            for r in requests
                        )
                    )
                    if forwards:
                        forwarders[function.node.name] = methods[method]
                    else:
                        sites.append((method, methods[method], requests, table, function, where))
            for name, action in forwarders.items():
                assert methods.get(name, action) == action, f"{name} forwards two actions"
            if set(forwarders) <= set(methods):
                return sites
            methods.update(forwarders)

    @staticmethod
    def _rebinds(function: _Function, name: str) -> bool:
        for node in _own_nodes(function.node):
            targets = (
                node.targets
                if isinstance(node, ast.Assign)
                else [node.target]
                if isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr))
                else []
            )
            if any(isinstance(target, ast.Name) and target.id == name for target in targets):
                return True
        return False

    def writes(self, reached: set[_Function] | None = None) -> list[_Write]:
        """Every derived write, or with `reached` only those built in one of these functions.

        Writes outside `reached` are skipped before resolution: their call sites may lie outside
        the sources.
        """
        writes: list[_Write] = []
        for operation, value, function, where in self.items:
            assert function is not None, f"{where}: a transaction item outside a function"
            if reached is not None and function not in reached:
                continue
            tables = self.request_tables(value, _Scope(function))
            site = f"{function.module}::{function.qualname}"
            writes.append(
                _Write(site, operation, ITEM_ACTIONS[operation], frozenset(tables), False)
            )
        for method, action, requests, table, function, where in self._write_sites():
            if reached is not None and function not in reached:
                continue
            scope = _Scope(function)
            if table is not None:
                tables = self.table(table, scope)
            else:
                assert requests, f"{where}: cannot resolve the table of {method}"
                tables = set().union(*(self.request_tables(r, scope) for r in requests))
            site = f"{function.module}::{function.qualname}"
            writes.append(_Write(site, method, action, frozenset(tables), True))
        return writes


@functools.cache
def _api_sources() -> _PythonSources:
    return _PythonSources.from_paths(_api_modules())


@functools.cache
def _api_writes() -> tuple[_Write, ...]:
    return tuple(_api_sources().writes())


# --- Go: transaction items and standalone writes -----------------------------------------------

_GO_TYPES = "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
_GO_DYNAMODB = "github.com/aws/aws-sdk-go-v2/service/dynamodb"
_GO_TABLE_NAMES = {"aws.String(store.Table)", "&store.Table", "mutation.TableName"}
# Values of `Table:` fields, captured up to the first comma.
_GO_TABLE_SOURCES = {"config.DynamoDBTable", "table", 'envOr("DYNAMODB_DOMAIN_TABLE"'}


def _go_files() -> list[Path]:
    files: list[Path] = []
    for directory, subdirectories, names in os.walk(ROOT):
        subdirectories[:] = [
            name
            for name in subdirectories
            if not name.startswith(".") and name not in {"node_modules", "vendor"}
        ]
        files.extend(
            Path(directory) / name
            for name in names
            if name.endswith(".go") and not name.endswith("_test.go")
        )
    return sorted(files)


def _strip_go_comments(text: str, *, blank_strings: bool = False) -> str:
    """Drop // and /* */ comments outside string, rune and raw-string literals; keep newlines.

    With `blank_strings`, literal contents are dropped too, so only code remains.
    """
    kept: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char in "\"'`":
            if char == "`":
                end = text.index("`", index + 1)
            else:
                end = index + 1
                while text[end] != char:
                    end += 2 if text[end] == "\\" else 1
            literal = text[index : end + 1]
            if blank_strings:
                literal = char + "\n" * literal.count("\n") + char
            kept.append(literal)
            index = end + 1
        elif text.startswith("//", index):
            newline = text.find("\n", index)
            index = len(text) if newline == -1 else newline
        elif text.startswith("/*", index):
            end = text.index("*/", index + 2)
            kept.append("\n" * text.count("\n", index, end))
            index = end + 2
        else:
            kept.append(char)
            index += 1
    return "".join(kept)


@functools.cache
def _go_sources() -> tuple[tuple[str, str], ...]:
    return tuple(
        (path.relative_to(ROOT).as_posix(), _strip_go_comments(path.read_text(encoding="utf-8")))
        for path in _go_files()
    )


def _go_alias(text: str, import_path: str) -> str | None:
    match = re.search(
        rf'^\s*(?:import\s+)?([\w.]+\s+)?"{re.escape(import_path)}"', text, re.MULTILINE
    )
    if match is None:
        return None
    alias = (match.group(1) or import_path.rsplit("/", 1)[1]).strip()
    assert alias != ".", f"dot import of {import_path}"
    return alias


def _go_writes_in(relative: str, text: str) -> list[_Write]:
    """Every mention of a transaction item type or a write input type, all on the domain table.

    `text` has its comments stripped; the mentions are searched in code only, outside literals.
    """
    writes: list[_Write] = []
    imports = text
    text = _strip_go_comments(text, blank_strings=True)
    types_alias = _go_alias(imports, _GO_TYPES)
    if types_alias:
        pattern = rf"\b{re.escape(types_alias)}\.(Put|Update|Delete|ConditionCheck)\b"
        for match in re.finditer(pattern, text):
            line = text.count("\n", 0, match.start()) + 1
            operation = match.group(1)
            writes.append(
                _Write(
                    f"{relative}:{line}",
                    operation,
                    ITEM_ACTIONS[operation],
                    frozenset({"domain"}),
                    False,
                )
            )
    dynamodb_alias = _go_alias(imports, _GO_DYNAMODB)
    if dynamodb_alias:
        names = "|".join(GO_STANDALONE_WRITES)
        pattern = rf"\b{re.escape(dynamodb_alias)}\.({names})Input\b"
        for match in re.finditer(pattern, text):
            line = text.count("\n", 0, match.start()) + 1
            operation = match.group(1)
            writes.append(
                _Write(
                    f"{relative}:{line}",
                    operation,
                    GO_STANDALONE_WRITES[operation],
                    frozenset({"domain"}),
                    True,
                )
            )
    return writes


@functools.cache
def _go_writes() -> tuple[_Write, ...]:
    return tuple(write for path, text in _go_sources() for write in _go_writes_in(path, text))


# --- iam_runtime.tf ----------------------------------------------------------------------------


def _iam_blocks() -> list:
    return _parse_hcl_body(IAM_RUNTIME.read_text(encoding="utf-8"))[1]


def _statement_grants(document) -> set[tuple[str, str]]:
    """The DynamoDB grants of a policy document; other statements must not touch DynamoDB."""
    assert set(document.attrs) <= {"version"}, document.labels
    assert {block.kind for block in document.blocks} == {"statement"}, document.labels
    grants: set[tuple[str, str]] = set()
    for statement in document.nested("statement"):
        actions = [_unquote(item) for item in _list_items(statement.attrs["actions"])]
        if not any(action.lower().startswith("dynamodb:") for action in actions):
            scope = [statement.attrs["actions"], statement.attrs.get("resources", "")]
            assert "dynamodb" not in repr(scope).lower(), statement.attrs
            continue
        assert set(statement.attrs) <= {"sid", "effect", "actions", "resources"}, statement.attrs
        assert statement.blocks == [], f"{document.labels}: conditions are not modelled here"
        assert statement.attrs.get("effect", '"Allow"') == '"Allow"'
        for resource in _list_items(statement.attrs["resources"]):
            assert resource in _RESOURCES, f"unexpected resource {resource}"
            for action in actions:
                assert action.lower().startswith("dynamodb:"), f"mixed statement: {action}"
                assert "*" not in action, action
                grants.add((action.lower(), _RESOURCES[resource]))
    return grants


@functools.cache
def _attachments() -> tuple[dict[str, set[tuple[str, str]]], frozenset[tuple[str, str, str]]]:
    """Unconditional DynamoDB grants per IAM user, and the flag-gated attachments."""
    blocks = _iam_blocks()
    kinds = {(block.kind, block.labels[0]) for block in blocks}
    assert kinds <= IAM_RUNTIME_BLOCK_KINDS, kinds - IAM_RUNTIME_BLOCK_KINDS
    documents = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "data" and block.labels[0] == "aws_iam_policy_document"
    }
    policies = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "resource" and block.labels[0] == "aws_iam_policy"
    }
    grants: dict[str, set[tuple[str, str]]] = {}
    gated: set[tuple[str, str, str]] = set()
    for block in blocks:
        if block.kind != "resource" or block.labels[0] != "aws_iam_user_policy_attachment":
            continue
        user = re.fullmatch(r"aws_iam_user\.(\w+)\.name", block.attrs["user"])
        policy = re.fullmatch(r"aws_iam_policy\.(\w+)(\[0\])?\.arn", block.attrs["policy_arn"])
        assert user is not None and policy is not None, block.labels
        assert "for_each" not in block.attrs, block.labels
        if "count" in block.attrs:
            # Flag-gated: the base grants must not depend on an optional feature.
            assert policy.group(2) == "[0]", block.labels
            gated.add((block.labels[1], user.group(1), policy.group(1)))
            continue
        document = re.fullmatch(
            r"data\.aws_iam_policy_document\.(\w+)\.json", policies[policy.group(1)].attrs["policy"]
        )
        assert document is not None, policy.group(1)
        grants.setdefault(user.group(1), set()).update(
            _statement_grants(documents[document.group(1)])
        )
    return grants, frozenset(gated)


def _runtime_grants() -> dict[str, set[tuple[str, str]]]:
    return _attachments()[0]


def _required(writes: tuple[_Write, ...] | list[_Write]) -> set[tuple[str, str]]:
    return {(write.action, table) for write in writes for table in write.tables}


def _table_grants(grants: set[tuple[str, str]]) -> set[tuple[str, str]]:
    return {(action, resource) for action, resource in grants if resource in _TABLES}


def _uncovered(writes: tuple[_Write, ...], granted: set[tuple[str, str]]) -> list[str]:
    return sorted(
        f"{write.site} {write.operation} -> {write.action} on {table}"
        for write in writes
        for table in write.tables
        if (write.action.lower(), table) not in granted
    )


# --- Tests: grants cover every derived write ---------------------------------------------------


def test_api_policy_grants_every_transaction_item_and_write_on_its_table() -> None:
    granted = _table_grants(_runtime_grants()["api"])

    assert _uncovered(_api_writes(), granted) == []


def test_workers_policy_grants_every_transaction_item_and_write_on_its_table() -> None:
    granted = _table_grants(_runtime_grants()["workers"])

    assert _uncovered(_go_writes(), granted) == []


def test_unconditional_dynamodb_grants_stay_within_least_privilege_bounds() -> None:
    grants, gated = _attachments()

    assert gated == GATED_ATTACHMENTS
    for user, required in REQUIRED_DYNAMODB_GRANTS.items():
        actual = grants[user]
        # IAM has no dynamodb:TransactWriteItems action: granting it authorizes nothing.
        assert not {a for a, _ in actual if a.startswith("dynamodb:transact")}, user
        missing = _norm(required) - actual
        extra = actual - _norm(required | LEGACY_INDEX_GRANTS[user])
        assert (missing, extra) == (set(), set()), user


def test_runtime_write_grants_are_all_used_by_a_derived_write() -> None:
    grants = _runtime_grants()
    derived = {"api": _required(_api_writes()), "workers": _required(_go_writes())}

    for user, required in derived.items():
        writes = {grant for grant in _table_grants(grants[user]) if grant[0] in WRITE_ACTIONS}
        assert writes <= _norm(required), user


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


# --- telemetry_ingest: the writes the ingest worker reaches ------------------------------------

TOFU_DIR = ROOT / "infra" / "opentofu"
# The module the compose services run (`python -m limnopulse_workers.telemetry_ingest`).
TELEMETRY_INGEST_ENTRY = ENTRYPOINT[-1]
OPERATOR_MODULES = frozenset(
    {
        "packages/workers/src/limnopulse_workers/admin/__init__.py",
        "packages/workers/src/limnopulse_workers/admin/telemetry_dlq.py",
        "packages/workers/src/limnopulse_workers/admin/telemetry_quarantine.py",
        "packages/workers/src/limnopulse_workers/services/ingress_redrive.py",
    }
)
TELEMETRY_INGEST_FLOOR = {
    ("dynamodb:ConditionCheckItem", "domain"),
    ("dynamodb:PutItem", "domain"),
    ("dynamodb:UpdateItem", "domain"),
}
TELEMETRY_INGEST_WRITE_SITES = {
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
TELEMETRY_INGEST_REACHED = {
    ("packages/workers/src/limnopulse_workers/telemetry_ingest.py", "main"),
    ("packages/workers/src/limnopulse_workers/telemetry_ingest.py", "build_worker"),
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
# Calls that name an attribute or a module at run time. A constant name counts as a mention.
# Anything else must be reviewed here by hand, because the walk cannot follow it.
_DYNAMIC_ATTRIBUTE_CALLS = {"getattr", "attrgetter", "methodcaller"}
_DYNAMIC_CODE = {"__import__", "import_module", "exec", "eval"}
DYNAMIC_ATTRIBUTE_SITES = {
    # Reads the pydantic fields of the envelope it serializes: no function is reached.
    "packages/core/src/limnopulse_core/domain/ingestion.py::IngressEnvelope.to_json",
}


def _module_path(name: str) -> Path | None:
    path = PACKAGE_SOURCES[name.split(".")[0]].joinpath(*name.split("."))
    if (path / "__init__.py").is_file():
        return path / "__init__.py"
    module = path.parent / f"{path.name}.py"
    return module if module.is_file() else None


def _imported_names(name: str, path: Path, tree: ast.Module) -> Iterator[str]:
    """Dotted names that `tree` imports, anywhere in it. Not all of them are modules."""
    package = name.split(".") if path.name == "__init__.py" else name.split(".")[:-1]
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = package[: len(package) - node.level + 1] if node.level else []
            module = ".".join([*base, *([node.module] if node.module else [])])
            yield module
            yield from (f"{module}.{alias.name}" for alias in node.names)


@functools.cache
def _telemetry_ingest_modules() -> tuple[tuple[str, str], ...]:
    """(path, text) of every package module the worker entry imports, transitively.

    Imports inside functions count as well. A package module outside this set never runs in the
    worker process, unless it is imported dynamically, which `_dynamic_sites` rejects.
    """
    return _closure_modules(TELEMETRY_INGEST_ENTRY)


@functools.cache
def _closure_modules(entry: str) -> tuple[tuple[str, str], ...]:
    found: dict[str, Path] = {}
    pending = [entry]
    while pending:
        name = pending.pop()
        if name in found or name.split(".")[0] not in PACKAGE_SOURCES:
            continue
        path = _module_path(name)
        if path is None:
            continue  # a function, class or constant imported from a module
        found[name] = path
        parts = name.split(".")
        pending.extend(".".join(parts[:index]) for index in range(1, len(parts)))
        pending.extend(_imported_names(name, path, ast.parse(path.read_text(encoding="utf-8"))))
    assert entry in found
    return tuple(
        sorted(
            (path.relative_to(ROOT).as_posix(), path.read_text(encoding="utf-8"))
            for path in found.values()
        )
    )


def _node_mentions(node: ast.AST) -> set[str]:
    if isinstance(node, ast.Name):
        return {node.id}
    if isinstance(node, ast.Attribute):
        return {node.attr}
    if isinstance(node, ast.Call) and _name_of(node.func) in _DYNAMIC_ATTRIBUTE_CALLS:
        return {
            part
            for argument in node.args
            if isinstance(argument, ast.Constant) and isinstance(argument.value, str)
            for part in argument.value.split(".")
        }
    return set()


def _mentions(node: ast.AST) -> set[str]:
    return set().union(*(_node_mentions(child) for child in ast.walk(node)))


def _import_time_mentions(tree: ast.Module) -> set[str]:
    """Names mentioned by what runs on import: module and class bodies (the `__main__` guard among
    them), decorators and default values, but no function body."""
    names: set[str] = set()
    pending: list[ast.AST] = [tree]
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            pending.extend(node.decorator_list)
            pending.extend(node.args.defaults)
            pending.extend(default for default in node.args.kw_defaults if default is not None)
            continue
        names |= _node_mentions(node)
        pending.extend(ast.iter_child_nodes(node))
    return names


def _reached(sources: _PythonSources, modules: Iterable[tuple[str, str]]) -> set[_Function]:
    aliases: dict[str, set[str]] = {}
    names: set[str] = set()
    for _, text in modules:
        tree = ast.parse(text)
        names |= _import_time_mentions(tree)
        for node in ast.walk(tree):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias in node.names:
                    if alias.asname:
                        aliases.setdefault(alias.asname, set()).add(alias.name.rsplit(".")[-1])
    functions = [function for candidates in sources.functions.values() for function in candidates]
    nested: dict[_Function, list[_Function]] = {}
    for function in functions:
        if function.parent is not None:
            nested.setdefault(function.parent, []).append(function)

    def named(mentioned: set[str]) -> Iterator[_Function]:
        targets = set(mentioned)
        pending = list(mentioned)
        while pending:
            for target in aliases.get(pending.pop(), set()) - targets:
                targets.add(target)
                pending.append(target)
        for target in targets:
            yield from sources.functions.get(target, [])

    pending = [
        function
        for function in functions
        if function.node.decorator_list
        or (function.node.name.startswith("__") and function.node.name.endswith("__"))
    ]
    pending.extend(named(names))
    reached: set[_Function] = set()
    while pending:
        function = pending.pop()
        if function in reached:
            continue
        reached.add(function)
        pending.extend(named(_mentions(function.node)))
        pending.extend(nested.get(function, []))
    return reached


def _dynamic_sites(modules: Iterable[tuple[str, str]]) -> set[str]:
    """`module::qualname` of every attribute or module named at run time, which the walk cannot
    follow.

    A dynamic helper counts only when it is called by its own name. One that is imported under
    another name (`from builtins import getattr as lookup`) or used as a value (`lookup =
    getattr`, `partial(getattr, ...)`) is a site itself, because its calls are invisible here and
    to the walk.
    """
    sites: set[str] = set()
    helpers = {*_DYNAMIC_ATTRIBUTE_CALLS, *_DYNAMIC_CODE}

    def constant_names(call: ast.Call) -> bool:
        name = _name_of(call.func)
        named = (
            call.args[1:2]
            if name == "getattr"
            else call.args[:1]
            if name == "methodcaller"
            else call.args
        )
        return bool(named) and all(
            isinstance(argument, ast.Constant) and isinstance(argument.value, str)
            for argument in named
        )

    def dynamic(node: ast.AST, called: set[int]) -> bool:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            return any(
                alias.asname not in {None, alias.name} and alias.name.rsplit(".")[-1] in helpers
                for alias in node.names
            )
        if isinstance(node, (ast.Name, ast.Attribute)):
            name = _name_of(node)
            return name in _DYNAMIC_CODE or (
                name in _DYNAMIC_ATTRIBUTE_CALLS and id(node) not in called
            )
        return (
            isinstance(node, ast.Call)
            and _name_of(node.func) in _DYNAMIC_ATTRIBUTE_CALLS
            and not constant_names(node)
        )

    def visit(node: ast.AST, module: str, owner: str, called: set[int]) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                visit(child, module, f"{owner}.{child.name}" if owner else child.name, called)
                continue
            if dynamic(child, called):
                sites.add(f"{module}::{owner or '<module>'}")
            visit(child, module, owner, called)

    for module, text in modules:
        tree = ast.parse(text)
        called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
        visit(tree, module, "", called)
    return sites


def _worker_writes(modules: tuple[tuple[str, str], ...]) -> tuple[_Write, ...]:
    sources = _PythonSources(list(modules))
    return tuple(sources.writes(_reached(sources, modules)))


@functools.cache
def _telemetry_ingest_sources() -> _PythonSources:
    return _PythonSources(list(_telemetry_ingest_modules()))


@functools.cache
def _telemetry_ingest_writes() -> tuple[_Write, ...]:
    sources = _telemetry_ingest_sources()
    return tuple(sources.writes(_reached(sources, _telemetry_ingest_modules())))


# --- telemetry_ingest: the grants of its user --------------------------------------------------


def _tofu_texts() -> dict[str, str]:
    return {path.name: path.read_text(encoding="utf-8") for path in sorted(TOFU_DIR.glob("*.tf"))}


def _references(block, needle: str) -> bool:
    return any(needle in value for value in block.attrs.values()) or any(
        _references(inner, needle) for inner in block.blocks
    )


def _gated_user_grants(texts: Mapping[str, str], label: str) -> set[tuple[str, str]]:
    blocks = [block for text in texts.values() for block in _parse_hcl_body(text)[1]]
    reference = f"aws_iam_user.{label}"
    users = [
        block
        for block in blocks
        if block.kind == "resource" and block.labels == ("aws_iam_user", label)
    ]
    assert len(users) == 1, f"exactly one {label} user"
    (user,) = users
    assert "permissions_boundary" not in user.attrs, "a permissions boundary is not modelled"
    gate = user.attrs.get("count")
    index = "[0]" if gate is not None else ""
    documents = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "data" and block.labels[0] == "aws_iam_policy_document"
    }
    policies = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "resource" and block.labels[0] == "aws_iam_policy"
    }
    grants: set[tuple[str, str]] = set()
    for block in blocks:
        if block is user or block.kind == "output" or not _references(block, reference):
            continue
        assert block.kind == "resource" and block.labels[0] == "aws_iam_user_policy_attachment", (
            f"unmodelled reference to the {label} user: {block.kind} {block.labels}"
        )
        assert block.attrs["user"] == f"{reference}{index}.name", block.labels
        policy = re.fullmatch(
            rf"aws_iam_policy\.(\w+){re.escape(index)}\.arn", block.attrs["policy_arn"]
        )
        assert policy is not None, block.labels
        document = re.fullmatch(
            rf"data\.aws_iam_policy_document\.(\w+){re.escape(index)}\.json",
            policies[policy.group(1)].attrs["policy"],
        )
        assert document is not None, policy.group(1)
        statements = documents[document.group(1)]
        for gated in (block, policies[policy.group(1)], statements):
            assert gated.attrs.get("count") == gate, (
                f"{gated.labels[1]} is gated on {gated.attrs.get('count')}, not on {gate}"
            )
        for statement in statements.nested("statement"):
            for action in _list_items(statement.attrs["actions"]):
                assert "*" not in action, (
                    f"wildcard action {_unquote(action)} in {statements.labels[1]}"
                )
        # `_statement_grants` reads an unconditional document; the gate was checked above.
        plain = copy.copy(statements)
        plain.attrs = {name: value for name, value in statements.attrs.items() if name != "count"}
        grants |= _statement_grants(plain)
    assert grants, f"no DynamoDB grant reaches the {label} user"
    return grants


def _telemetry_ingest_problems(texts: Mapping[str, str], writes: tuple[_Write, ...]) -> list[str]:
    return _gated_user_problems(texts, "telemetry_ingest", writes)


def _gated_user_problems(
    texts: Mapping[str, str], label: str, writes: tuple[_Write, ...]
) -> list[str]:
    granted = _gated_user_grants(texts, label)
    derived = _norm(_required(writes))
    unused = sorted(
        f"unused write grant: {action} on {table}"
        for action, table in _table_grants(granted)
        if action in WRITE_ACTIONS and (action, table) not in derived
    )
    return [*(f"uncovered: {line}" for line in _uncovered(writes, granted)), *unused]


# --- Tests: telemetry_ingest -------------------------------------------------------------------


def test_telemetry_ingest_policy_grants_every_write_the_worker_reaches() -> None:
    assert _telemetry_ingest_problems(_tofu_texts(), _telemetry_ingest_writes()) == []


def test_telemetry_ingest_derivation_reaches_the_known_reads_and_writes() -> None:
    sources = _telemetry_ingest_sources()
    reached = {(f.module, f.qualname) for f in _reached(sources, _telemetry_ingest_modules())}
    writes = _telemetry_ingest_writes()

    assert reached >= TELEMETRY_INGEST_REACHED
    assert _required(writes) >= TELEMETRY_INGEST_FLOOR
    assert {tuple(write.site.split("::")) for write in writes} >= TELEMETRY_INGEST_WRITE_SITES


AWS_IOT_PROVISIONING_MODULES = frozenset(
    {
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning.py",
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning_liveness.py",
        "packages/workers/src/limnopulse_workers/aws_iot_provisioning_loop.py",
        "packages/workers/src/limnopulse_workers/services/provisioning_flows.py",
        "packages/workers/src/limnopulse_workers/services/provisioning_messages.py",
    }
)


def test_telemetry_ingest_scan_covers_every_worker_module_and_fails_closed() -> None:
    modules = dict(_telemetry_ingest_modules())
    sources = _telemetry_ingest_sources()

    # The api scan never sees the workers package, so every worker module must run under this
    # principal, except the operator tools, which must never run in the worker.
    workers = {path.relative_to(ROOT).as_posix() for path in WORKERS_PACKAGE.rglob("*.py")}
    assert OPERATOR_MODULES <= workers
    assert AWS_IOT_PROVISIONING_MODULES <= workers
    assert OPERATOR_MODULES.isdisjoint(AWS_IOT_PROVISIONING_MODULES)
    assert workers - OPERATOR_MODULES - AWS_IOT_PROVISIONING_MODULES <= set(modules)
    assert OPERATOR_MODULES.isdisjoint(modules)
    assert AWS_IOT_PROVISIONING_MODULES.isdisjoint(modules)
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


_WORKER_DOCUMENT = 'data "aws_iam_policy_document" "telemetry_ingest_worker" {'
_WORKER_ATTACHMENT = 'resource "aws_iam_user_policy_attachment" "telemetry_ingest_worker" {'
_DOMAIN_RESOURCES = "resources = [aws_dynamodb_table.domain.arn]"
_QUARANTINE_PUT = (
    "packages/workers/src/limnopulse_workers/adapters/dynamodb_quarantine.py::"
    "DynamoQuarantineRepository.put_quarantine_entries put_item -> dynamodb:PutItem on domain"
)
_STATE_UPDATE = (
    "packages/workers/src/limnopulse_workers/adapters/dynamodb_ingest_state.py::"
    "DynamoIngestStateRepository._advance update_item -> dynamodb:UpdateItem on domain"
)


def _edit_block(text: str, header: str, old: str, new: str) -> str:
    """Replace `old` once inside the block that opens with `header`, and nowhere else."""
    assert text.count(header) == 1, header
    start = text.index(header)
    end = _matching_brace(text, start + len(header) - 1)
    block = text[start:end]
    assert block.count(old) == 1, f"the mutant anchor {old!r} drifted in {header}"
    return text[:start] + block.replace(old, new) + text[end:]


@pytest.mark.parametrize(
    ("header", "old", "new", "expected"),
    [
        pytest.param(
            _WORKER_DOCUMENT,
            '"dynamodb:PutItem",',
            "",
            f"uncovered: {_QUARANTINE_PUT}",
            id="drop-put-item",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            '"dynamodb:UpdateItem",',
            "",
            f"uncovered: {_STATE_UPDATE}",
            id="drop-update-item",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            _DOMAIN_RESOURCES,
            "resources = [aws_dynamodb_table.audit.arn]",
            f"uncovered: {_QUARANTINE_PUT}",
            id="wrong-table",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            _DOMAIN_RESOURCES,
            'resources = ["${aws_dynamodb_table.domain.arn}/index/*"]',
            f"uncovered: {_STATE_UPDATE}",
            id="index-instead-of-table",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            '"dynamodb:PutItem",',
            '"dynamodb:*",',
            "wildcard action dynamodb:* in telemetry_ingest_worker",
            id="widen-action",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            _DOMAIN_RESOURCES,
            'resources = ["*"]',
            'unexpected resource "*"',
            id="widen-resource",
        ),
        pytest.param(
            _WORKER_DOCUMENT,
            '"dynamodb:UpdateItem",',
            '"dynamodb:UpdateItem", "dynamodb:DeleteItem",',
            "unused write grant: dynamodb:deleteitem on domain",
            id="unused-write-grant",
        ),
        pytest.param(
            _WORKER_ATTACHMENT,
            "count = var.telemetry_ingress ? 1 : 0",
            "count = var.telemetry_ingress_worker_grants ? 1 : 0",
            "telemetry_ingest_worker is gated on var.telemetry_ingress_worker_grants ? 1 : 0",
            id="other-gate",
        ),
        pytest.param(
            _WORKER_ATTACHMENT,
            "aws_iam_user.telemetry_ingest[0].name",
            "aws_iam_user.api.name",
            "no DynamoDB grant reaches the telemetry_ingest user",
            id="detached",
        ),
    ],
)
def test_telemetry_ingest_policy_mutants_fail(
    header: str, old: str, new: str, expected: str
) -> None:
    texts = _tofu_texts()
    texts["ingestion_queues.tf"] = _edit_block(texts["ingestion_queues.tf"], header, old, new)

    try:
        problems = _telemetry_ingest_problems(texts, _telemetry_ingest_writes())
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems


INGRESS_ENTRY = "limnopulse_ingress.main"
INGRESS_FACTORY = ("<uvicorn --factory>", "create_app()")
INGRESS_FLOOR = {("dynamodb:PutItem", "domain"), ("dynamodb:UpdateItem", "domain")}
INGRESS_RECEIPTS = "packages/ingress/src/limnopulse_ingress/adapters/dynamodb_ingress_receipts.py"
INGRESS_WRITE_SITES = {
    (INGRESS_RECEIPTS, "DynamoIngressReceiptRepository.claim_ingress_receipt"),
    (INGRESS_RECEIPTS, "DynamoIngressReceiptRepository.mark_ingress_receipt_enqueued"),
}
INGRESS_REACHED = {
    ("packages/ingress/src/limnopulse_ingress/main.py", "create_app"),
    ("packages/ingress/src/limnopulse_ingress/main.py", "_wire_ingestion"),
    (INGRESS_RECEIPTS, "DynamoIngressReceiptRepository.get_ingress_receipt"),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_ingest_credentials.py",
        "DynamoIngestCredentialRepository.get_ingest_credential",
    ),
    (
        "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py",
        "DynamoIntegrationRepository.resolve_external_identity",
    ),
}
INGRESS_DYNAMIC_ATTRIBUTE_SITES = {
    *DYNAMIC_ATTRIBUTE_SITES,
    "packages/ingress/src/limnopulse_ingress/api/ingestion_dependencies.py::_state",
}
_INGRESS_DOCUMENT = 'data "aws_iam_policy_document" "ingress" {'
_INGRESS_ATTACHMENT = 'resource "aws_iam_user_policy_attachment" "ingress" {'
_RECEIPT_CLAIM = (
    f"{INGRESS_RECEIPTS}::DynamoIngressReceiptRepository.claim_ingress_receipt "
    "put_item -> dynamodb:PutItem on domain"
)
_RECEIPT_ENQUEUED = (
    f"{INGRESS_RECEIPTS}::DynamoIngressReceiptRepository.mark_ingress_receipt_enqueued "
    "update_item -> dynamodb:UpdateItem on domain"
)


def _ingress_modules() -> tuple[tuple[str, str], ...]:
    return _closure_modules(INGRESS_ENTRY)


@functools.cache
def _ingress_sources() -> _PythonSources:
    return _PythonSources(list(_ingress_modules()))


def _ingress_reached() -> set[_Function]:
    return _reached(_ingress_sources(), (*_ingress_modules(), INGRESS_FACTORY))


@functools.cache
def _ingress_writes() -> tuple[_Write, ...]:
    return tuple(_ingress_sources().writes(_ingress_reached()))


def test_ingress_policy_grants_every_write_the_ingress_reaches() -> None:
    assert _gated_user_problems(_tofu_texts(), "ingress", _ingress_writes()) == []


def test_ingress_derivation_reaches_the_known_reads_and_writes() -> None:
    reached = {(function.module, function.qualname) for function in _ingress_reached()}
    writes = _ingress_writes()

    assert reached >= INGRESS_REACHED
    assert _required(writes) == INGRESS_FLOOR
    assert {tuple(write.site.split("::")) for write in writes} == INGRESS_WRITE_SITES


def test_ingress_scan_covers_every_ingress_module_and_fails_closed() -> None:
    modules = dict(_ingress_modules())
    sources = _ingress_sources()

    ingress = {path.relative_to(ROOT).as_posix() for path in INGRESS_PACKAGE.rglob("*.py")}
    assert ingress <= set(modules)
    assert not [
        module
        for module in modules
        if not module.startswith(("packages/ingress/src/", "packages/core/src/"))
    ]
    assert sources.stray_operations == []
    assert sources.unclassified_access == []
    assert sources.table_mutations == []
    assert _dynamic_sites(modules.items()) == INGRESS_DYNAMIC_ATTRIBUTE_SITES


def test_the_api_principal_holds_no_ingress_grant() -> None:
    blocks = [block for text in _tofu_texts().values() for block in _parse_hcl_body(text)[1]]

    assert not [
        block.labels
        for block in blocks
        if block.kind == "resource"
        and block.labels[0] == "aws_iam_user_policy_attachment"
        and _references(block, "aws_iam_user.api")
        and _references(block, "telemetry_ingress")
    ]


def test_the_api_principal_holds_no_iot_grant_and_sends_only_provisioning_commands() -> None:
    blocks = [block for text in _tofu_texts().values() for block in _parse_hcl_body(text)[1]]
    policies = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "resource" and block.labels[0] == "aws_iam_policy"
    }
    documents = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "data" and block.labels[0] == "aws_iam_policy_document"
    }
    sends: set[str] = set()
    for block in blocks:
        if block.labels[:1] != ("aws_iam_user_policy_attachment",):
            continue
        if block.attrs["user"] != "aws_iam_user.api.name":
            continue
        policy = re.fullmatch(r"aws_iam_policy\.(\w+)(\[0\])?\.arn", block.attrs["policy_arn"])
        assert policy is not None, block.labels
        document = re.fullmatch(
            r"data\.aws_iam_policy_document\.(\w+)(\[0\])?\.json",
            policies[policy.group(1)].attrs["policy"],
        )
        assert document is not None, policy.group(1)
        for statement in documents[document.group(1)].nested("statement"):
            actions = [_unquote(item).lower() for item in _list_items(statement.attrs["actions"])]
            assert not [action for action in actions if action.startswith("iot")], block.labels
            if "sqs:sendmessage" in actions:
                sends.update(_list_items(statement.attrs["resources"]))
    assert sends == {"aws_sqs_queue.provisioning_commands[0].arn"}


@pytest.mark.parametrize(
    ("header", "old", "new", "expected"),
    [
        pytest.param(
            _INGRESS_DOCUMENT,
            '"dynamodb:PutItem",',
            "",
            f"uncovered: {_RECEIPT_CLAIM}",
            id="drop-put-item",
        ),
        pytest.param(
            _INGRESS_DOCUMENT,
            '"dynamodb:UpdateItem",',
            "",
            f"uncovered: {_RECEIPT_ENQUEUED}",
            id="drop-update-item",
        ),
        pytest.param(
            _INGRESS_DOCUMENT,
            _DOMAIN_RESOURCES,
            "resources = [aws_dynamodb_table.audit.arn]",
            f"uncovered: {_RECEIPT_CLAIM}",
            id="wrong-table",
        ),
        pytest.param(
            _INGRESS_DOCUMENT,
            '"dynamodb:UpdateItem",',
            '"dynamodb:UpdateItem", "dynamodb:DeleteItem",',
            "unused write grant: dynamodb:deleteitem on domain",
            id="unused-write-grant",
        ),
        pytest.param(
            _INGRESS_DOCUMENT,
            '"dynamodb:PutItem",',
            '"dynamodb:*",',
            "wildcard action dynamodb:* in ingress",
            id="widen-action",
        ),
        pytest.param(
            _INGRESS_ATTACHMENT,
            "aws_iam_user.ingress[0].name",
            "aws_iam_user.api.name",
            "no DynamoDB grant reaches the ingress user",
            id="detached",
        ),
    ],
)
def test_ingress_policy_mutants_fail(header: str, old: str, new: str, expected: str) -> None:
    texts = _tofu_texts()
    texts["ingestion_queues.tf"] = _edit_block(texts["ingestion_queues.tf"], header, old, new)

    try:
        problems = _gated_user_problems(texts, "ingress", _ingress_writes())
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems


_WORKER_MODULE = "packages/workers/src/limnopulse_workers/telemetry_ingest.py"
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
        pytest.param(
            "DynamoIngestCredentialRepository(table, dynamodb).revoke_ingest_credential",
            "packages/core/src/limnopulse_core/adapters/dynamodb_ingest_credentials.py::"
            "DynamoIngestCredentialRepository.revoke_ingest_credential Delete"
            " -> dynamodb:DeleteItem on domain",
            "from limnopulse_core.adapters.dynamodb_ingest_credentials import"
            " DynamoIngestCredentialRepository\n",
            id="ingest-credentials",
        ),
    ],
)
def test_a_transactional_write_the_worker_starts_to_reach_fails(
    reference: str, expected: str, imports: str
) -> None:
    """The worker uses these repositories for reads only. Reaching one of their transactions
    needs an item action that `telemetry_ingest` lacks, and would fail with AccessDenied."""
    modules = dict(_telemetry_ingest_modules())
    assert modules[_WORKER_MODULE].count(_WORKER_ANCHOR) == 1
    adapter = expected.split("::")[0]
    modules.setdefault(adapter, (ROOT / adapter).read_text(encoding="utf-8"))
    modules[_WORKER_MODULE] = (
        modules[_WORKER_MODULE]
        .replace(_WORKER_IMPORT_ANCHOR, f"{_WORKER_IMPORT_ANCHOR}{imports}")
        .replace(_WORKER_ANCHOR, f"    write = {reference}\n{_WORKER_ANCHOR}")
    )

    problems = _telemetry_ingest_problems(_tofu_texts(), _worker_writes(tuple(modules.items())))

    assert f"uncovered: {expected}" in problems


_WORKER_IMPORT_ANCHOR = "import asyncio\n"


def test_a_write_reached_through_a_chained_re_export_fails() -> None:
    """`hidden_write` is renamed twice on its way to the worker; the walk must still reach it."""
    modules = dict(_telemetry_ingest_modules())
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

    problems = _telemetry_ingest_problems(_tofu_texts(), _worker_writes(tuple(modules.items())))

    assert (
        "uncovered: packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
        "DynamoIntegrationRepository.transition_device_integration Put"
        " -> dynamodb:PutItem on audit"
    ) in problems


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
            f"{_WORKER_MODULE}::build_worker",
            id="helper-as-value",
        ),
    ],
)
def test_a_dynamic_lookup_the_worker_hides_behind_another_name_fails(
    imports: str, lines: str, site: str
) -> None:
    """A renamed `getattr` reaches `create_component` invisibly to the walk, so it must be
    reported as a dynamic site that nobody has reviewed."""
    modules = dict(_telemetry_ingest_modules())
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


# --- ADR-020: one IAM principal per Go worker role ---------------------------------------------
#
# The derivation reads every non-test file of every module package `cmd/<role>` links
# (`go_sources.closure_files`). It names an AWS operation wherever the code names its input type,
# `<service>.<Op>Input`, and a transaction item wherever it names `types.Put` and friends. So an
# operation counts whether it is called, declared in a client interface or built and passed on. A
# package the role links but never runs still adds grants, which keeps the scan on the safe side.
# The one narrowing is GO_ROLE_UNRUN_FILES: a file listed there drops out of that role's scan, and
# `_assert_never_run` fails unless no code reachable from the role's `main`, an `init` or a
# package variable can run one of the file's AWS-naming functions.

GO_AWS_OPERATIONS: dict[str, dict[str, str | None]] = {
    "dynamodb": {
        "GetItem": "dynamodb:GetItem",
        "PutItem": "dynamodb:PutItem",
        "UpdateItem": "dynamodb:UpdateItem",
        "DeleteItem": "dynamodb:DeleteItem",
        "Query": "dynamodb:Query",
        # Authorized per item (ITEM_ACTIONS); IAM has no action for the call itself.
        "TransactWriteItems": None,
    },
    "sqs": {
        "ReceiveMessage": "sqs:ReceiveMessage",
        "DeleteMessage": "sqs:DeleteMessage",
        "ChangeMessageVisibility": "sqs:ChangeMessageVisibility",
        "SendMessage": "sqs:SendMessage",
    },
    # IAM authorizes the SES v2 API under the `ses:` prefix.
    "sesv2": {"SendEmail": "ses:SendEmail"},
    "secretsmanager": {"GetSecretValue": "secretsmanager:GetSecretValue"},
    "cloudwatch": {"PutMetricData": "cloudwatch:PutMetricData"},
}
# SDK packages that make no API call of their own. Any other AWS package fails the scan.
GO_AWS_PLUMBING = {
    "github.com/aws/aws-sdk-go-v2/aws",
    "github.com/aws/aws-sdk-go-v2/aws/signer/v4",
    "github.com/aws/aws-sdk-go-v2/config",
    "github.com/aws/aws-sdk-go-v2/credentials",
    "github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue",
    "github.com/aws/smithy-go",
}
_GO_SERVICE = "github.com/aws/aws-sdk-go-v2/service/"
SQS_ACCESS_ACTIONS = {
    "consume": {"sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"},
    "produce": {"sqs:SendMessage"},
}
# SendEmail is authorized on the sending identity (the From mailbox, or its domain when only the
# domain is verified) and on the configuration set the send names; the condition pins the mailbox.
SES_IDENTITIES = {"ses/identity/address", "ses/identity/domain"}
SES_FROM_CONDITION = ("StringEquals", "ses:FromAddress", ("var.ses_from_address",))
GO_ROLE_NAMES = tuple(
    role["name"] for role in load_roles()["roles"] if role["entrypoint"].startswith("cmd/")
)
# Hand inventory: the derived grants must contain at least these, so a scanner that silently
# loses a shape cannot pass.
GO_ROLE_FLOORS = {
    "alert-evaluator": {
        ("dynamodb:Query", "index/AlertEvaluationByDue"),
        ("dynamodb:PutItem", "table"),
        ("dynamodb:UpdateItem", "table"),
    },
    "notification-relay": {
        ("dynamodb:Query", "index/NotificationRelayByAvailableAt"),
        ("dynamodb:ConditionCheckItem", "table"),
        ("sqs:SendMessage", "queue/notification_jobs"),
        ("sqs:SendMessage", "queue/telegram_notification_jobs"),
    },
    "email-worker": {
        ("ses:SendEmail", "ses/configuration-set/notifications"),
        ("ses:SendEmail", "ses/identity/address"),
        ("sqs:ReceiveMessage", "queue/notification_jobs"),
        ("dynamodb:PutItem", "table"),
    },
    "ses-feedback-worker": {
        ("sqs:ReceiveMessage", "queue/ses_events"),
        ("dynamodb:ConditionCheckItem", "table"),
        ("dynamodb:PutItem", "table"),
    },
    "telegram-worker": {
        ("secretsmanager:GetSecretValue", "secret/telegram_bot_token"),
        ("sqs:ReceiveMessage", "queue/telegram_notification_jobs"),
        ("dynamodb:PutItem", "table"),
    },
    "worker-monitor": {("cloudwatch:PutMetricData", "*")},
    "limnopulse-admin": {("dynamodb:Query", "table"), ("dynamodb:UpdateItem", "table")},
}
# Files a role links, through a package it needs, but never runs. internal/alertevaluator/dynamo
# holds both the evaluator's store and the schedule backfills, and only limnopulse-admin calls the
# backfills.
GO_ROLE_UNRUN_FILES = {
    "alert-evaluator": frozenset({"internal/alertevaluator/dynamo/backfill.go"}),
    "limnopulse-admin": frozenset({"internal/alertevaluator/dynamo/store.go"}),
}
# Methods the runtime, the standard library or the AWS SDK may call through an interface the
# module never names. Each counts as reachable from the start.
GO_IMPLICIT_METHODS = frozenset(
    {
        "As",
        "Close",
        "Do",
        "Error",
        "Format",
        "GoString",
        "Is",
        "Len",
        "Less",
        "LogValue",
        "MarshalBinary",
        "MarshalJSON",
        "MarshalText",
        "Read",
        "Retrieve",
        "RoundTrip",
        "Scan",
        "ServeHTTP",
        "Set",
        "String",
        "Swap",
        "UnmarshalBinary",
        "UnmarshalJSON",
        "UnmarshalText",
        "Unwrap",
        "Value",
        "Write",
    }
)

_SES_IDENTITY_ARN = (
    '"arn:aws:ses:${var.aws_region}:${data.aws_caller_identity.workers.account_id}:identity/'
)
_WORKER_LITERAL_RESOURCES = {
    _SES_IDENTITY_ARN + '${var.ses_from_address}"': "ses/identity/address",
    _SES_IDENTITY_ARN + '${local.workers_ses_from_domain}"': "ses/identity/domain",
    '"*"': "*",
}
_WORKER_RESOURCE_PATTERNS = (
    (r"aws_dynamodb_table\.domain\.arn", "table"),
    (r"aws_dynamodb_table\.audit\.arn", "audit"),
    (r'"\$\{aws_dynamodb_table\.domain\.arn\}/index/([A-Za-z0-9_.-]+)"', "index/{}"),
    (r"aws_sqs_queue\.(\w+)(?:\[0\])?\.arn", "queue/{}"),
    (r"aws_secretsmanager_secret\.(\w+)(?:\[0\])?\.arn", "secret/{}"),
    (r"aws_sesv2_configuration_set\.(\w+)(?:\[0\])?\.arn", "ses/configuration-set/{}"),
)
_OUTPUT_RESOURCE_KINDS = {
    "sqs_queue": "queue",
    "secretsmanager_secret": "secret",
    "sesv2_configuration_set": "ses/configuration-set",
}

Grant = tuple[str, str, tuple]


@dataclass(frozen=True)
class _GoRole:
    # IAM actions of the operations and transaction items the closure names.
    operations: frozenset[str]
    # "table" or "index/<name>", one per Query literal.
    queries: frozenset[str]
    # Every UPPER_SNAKE string literal: the settings the closure may read.
    env_keys: frozenset[str]


def _blank_go_literals(code: str) -> str:
    """`code` with the inside of every string, rune and raw-string literal blanked, offsets kept."""
    out: list[str] = []
    index = 0
    while index < len(code):
        char = code[index]
        if char not in "\"'`":
            out.append(char)
            index += 1
            continue
        if char == "`":
            end = code.index("`", index + 1)
        else:
            end = index + 1
            while code[end] != char:
                end += 2 if code[end] == "\\" else 1
        out.append(char + re.sub(r"[^\n]", " ", code[index + 1 : end]) + char)
        index = end + 1
    return "".join(out)


def _go_closing_brace(blank: str, index: int) -> int:
    depth = 0
    for position in range(index, len(blank)):
        if blank[position] == "{":
            depth += 1
        elif blank[position] == "}":
            depth -= 1
            if depth == 0:
                return position
    raise AssertionError("unbalanced braces")


def _go_constant(
    file: go_sources.GoFile, expression: str, packages: Mapping[str, list[go_sources.GoFile]]
) -> str:
    """The string value of a package constant named `Name` or `alias.Name`."""
    package, name = file.package, expression
    if "." in expression:
        alias, name = expression.split(".", 1)
        owners = [path for path, names in file.imports.items() if alias in names]
        assert len(owners) == 1, f"{file.relative}: cannot resolve the index constant {expression}"
        package = owners[0]
    pattern = rf'(?m)^\s*(?:const\s+)?{re.escape(name)}\s*(?:string\s*)?=\s*"([^"]+)"'
    values = {value for f in packages.get(package, []) for value in re.findall(pattern, f.code)}
    assert len(values) == 1, f"{file.relative}: cannot resolve the index constant {expression}"
    return values.pop()


def _go_queries(
    file: go_sources.GoFile,
    name: str,
    blank: str,
    packages: Mapping[str, list[go_sources.GoFile]],
) -> tuple[set[str], int]:
    """The table or index of every `<name>.QueryInput{...}` literal, and its IndexName fields."""
    targets: set[str] = set()
    fields = 0
    for match in re.finditer(rf"(?<![\w.]){re.escape(name)}\s*\.\s*QueryInput\b", blank):
        rest = blank[match.end() :]
        if not rest.lstrip().startswith("{"):
            # A pointer in a signature or an interface. A value built any other way would get
            # its fields set outside this scan.
            assert blank[: match.start()].rstrip().endswith("*"), (
                f"{file.relative}: a QueryInput built outside a literal"
            )
            continue
        start = match.end() + len(rest) - len(rest.lstrip())
        end = _go_closing_brace(blank, start)
        named = re.findall(r"\bIndexName\b", blank[start:end])
        fields += len(named)
        if not named:
            targets.add("table")
            continue
        index = re.search(
            r"\bIndexName\s*:\s*\w+\.String\(\s*([A-Za-z_][\w.]*)\s*\)", file.code[start:end]
        )
        assert index is not None and len(named) == 1, f"{file.relative}: unmodelled IndexName"
        targets.add("index/" + _go_constant(file, index.group(1), packages))
    return targets, fields


def _derive_go_role(
    files: Iterable[go_sources.GoFile], linked: Iterable[str], unrun: frozenset[str] = frozenset()
) -> _GoRole:
    for package in linked:
        if not package.startswith("github.com/aws/"):
            continue
        service, _, sub = package.removeprefix(_GO_SERVICE).partition("/")
        modelled = package.startswith(_GO_SERVICE) and service in GO_AWS_OPERATIONS
        assert package in GO_AWS_PLUMBING or (modelled and sub in {"", "types"}), (
            f"unmodelled AWS package {package}"
        )
    files = list(files)
    # Constants resolve against every file, an unrun one too: it still compiles into the binary.
    packages: dict[str, list[go_sources.GoFile]] = {}
    for file in files:
        packages.setdefault(file.package, []).append(file)
    operations: set[str] = set()
    queries: set[str] = set()
    env_keys: set[str] = set()
    for file in files:
        if file.relative in unrun:
            continue
        blank = _blank_go_literals(file.code)
        env_keys |= set(re.findall(r'"([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)"', file.code))
        index_fields = 0
        for path, names in file.imports.items():
            if not path.startswith(_GO_SERVICE):
                continue
            service, _, sub = path.removeprefix(_GO_SERVICE).partition("/")
            assert "." not in names, f"{file.relative}: dot import of {path}"
            for name in names - {"_"}:
                qualified = rf"(?<![\w.]){re.escape(name)}\s*\.\s*"
                if sub == "types":
                    if service == "dynamodb":
                        for match in re.finditer(
                            qualified + r"(Put|Update|Delete|ConditionCheck)\b", blank
                        ):
                            operations.add(ITEM_ACTIONS[match.group(1)])
                    # SendEmail authorizes a template resource too, which no policy grants.
                    assert service != "sesv2" or not re.search(qualified + r"Template\b", blank), (
                        f"{file.relative}: a templated send needs the SES template resource"
                    )
                    continue
                for match in re.finditer(qualified + r"(\w+)Input\b", blank):
                    operation = match.group(1)
                    assert operation in GO_AWS_OPERATIONS.get(service, {}), (
                        f"{file.relative}: unmodelled {service} operation {operation}"
                    )
                    if action := GO_AWS_OPERATIONS[service][operation]:
                        operations.add(action)
                assert re.search(qualified + r"New\w+Waiter\b", blank) is None, (
                    f"{file.relative}: a waiter calls operations of its own"
                )
                if service == "dynamodb":
                    targets, fields = _go_queries(file, name, blank, packages)
                    queries |= targets
                    index_fields += fields
        assert len(re.findall(r"\bIndexName\b", blank)) == index_fields, (
            f"{file.relative}: IndexName outside a Query literal"
        )
    return _GoRole(frozenset(operations), frozenset(queries), frozenset(env_keys))


def _go_declarations(file: go_sources.GoFile) -> Iterator[tuple[str, str | None, str]]:
    """(kind, name, blanked text) of every top-level func, method and var declaration.

    gofmt starts every top-level declaration in column 0 and indents everything inside one.
    """
    blank = _blank_go_literals(file.code)
    starts = [match.start() for match in re.finditer(r"(?m)^[A-Za-z]", blank)] + [len(blank)]
    for start, end in itertools.pairwise(starts):
        text = blank[start:end]
        if match := re.match(r"func\s*(\([^)]*\)\s*)?(\w+)", text):
            yield ("method" if match.group(1) else "func", match.group(2), text)
        elif text.startswith("var"):
            yield ("var", None, text)


# A named func or method declaration. A func literal has no name before its parameters, and
# what follows them is a result type, never `name(`; methods take no type parameters.
_GO_NAMED_FUNC = re.compile(
    r"\bfunc\s+[A-Za-z_]\w*\s*[\[(]|\bfunc\s*\([^)]*\)\s*(?!func\b)[A-Za-z_]\w*\s*\("
)
_GoDeclaration = tuple[str, str | None, str]


def _go_reachable(
    files: Sequence[go_sources.GoFile], main_package: str
) -> dict[_GoDeclaration, _GoDeclaration | None]:
    """Every declaration that code reachable from `main` may run, mapped to its first caller.

    A declaration is (file, name, text). The roots, with no caller, are `main`, every `init`,
    every package variable and every GO_IMPLICIT_METHODS method. A bare `name` reaches that
    package function, `alias.name` the function in the imported package, and any `.name`
    every method of that name in the closure, so a name collision can only add reach. The
    search is breadth first, so the callers trace a shortest chain from a root.
    """
    functions: dict[tuple[str, str], list[_GoDeclaration]] = {}
    methods: dict[str, list[_GoDeclaration]] = {}
    files_by_name = {file.relative: file for file in files}
    roots: list[_GoDeclaration] = []
    for file in files:
        # Calls the name-based search cannot follow fail the scan instead.
        for path, names in file.imports.items():
            assert path not in {"reflect", "plugin"}, (
                f"{file.relative}: imports {path}, which can call code the scan cannot see"
            )
            assert "." not in names or not path.startswith(go_sources.MODULE), (
                f"{file.relative}: dot import of {path} hides which package a call reaches"
            )
        blank = _blank_go_literals(file.code)
        for match in _GO_NAMED_FUNC.finditer(blank):
            assert match.start() == 0 or blank[match.start() - 1] == "\n", (
                f"{file.relative}: a func declared outside column 0, which the scan cannot see;"
                " run gofmt"
            )
        for kind, name, text in _go_declarations(file):
            declaration = (file.relative, name, text)
            if kind == "func":
                functions.setdefault((file.package, name), []).append(declaration)
            elif kind == "method":
                methods.setdefault(name, []).append(declaration)
            if (
                kind == "var"
                or (kind == "func" and name == "init")
                or (kind == "func" and name == "main" and file.package == main_package)
                or (kind == "method" and name in GO_IMPLICIT_METHODS)
            ):
                roots.append(declaration)
    reached: dict[_GoDeclaration, _GoDeclaration | None] = {}
    pending: collections.deque[tuple[_GoDeclaration, _GoDeclaration | None]] = collections.deque(
        (root, None) for root in roots
    )
    while pending:
        declaration, caller = pending.popleft()
        if declaration in reached:
            continue
        reached[declaration] = caller
        file = files_by_name[declaration[0]]
        aliases = {alias: path for path, names in file.imports.items() for alias in names}
        text = declaration[2]
        callees: list[_GoDeclaration] = []
        for match in re.finditer(r"(?<![\w.])([A-Za-z_]\w*)(?:\s*\.\s*([A-Za-z_]\w*))?", text):
            first, second = match.groups()
            if second and first in aliases:
                callees += functions.get((aliases[first], second), [])
            else:
                callees += functions.get((file.package, first), [])
        for name in re.findall(r"\.\s*([A-Za-z_]\w*)", text):
            callees += methods.get(name, [])
        pending.extend((callee, declaration) for callee in callees)
    return reached


def _go_chain(
    reached: Mapping[_GoDeclaration, _GoDeclaration | None], declaration: _GoDeclaration
) -> str:
    """`root (file) -> ... -> declaration (file)`, the path the search took to it."""
    links: list[str] = []
    current: _GoDeclaration | None = declaration
    while current is not None:
        links.append(f"{current[1] or 'a package variable'} ({current[0]})")
        current = reached[current]
    return " -> ".join(reversed(links))


def _names_aws_operation(file: go_sources.GoFile, text: str) -> bool:
    """Whether `text` names an AWS operation input or a DynamoDB transaction item."""
    for path, names in file.imports.items():
        if not path.startswith(_GO_SERVICE):
            continue
        sub = path.removeprefix(_GO_SERVICE).partition("/")[2]
        shape = r"(?:Put|Update|Delete|ConditionCheck)\b" if sub == "types" else r"\w+Input\b"
        for name in names - {"_"}:
            if re.search(rf"(?<![\w.]){re.escape(name)}\s*\.\s*{shape}", text):
                return True
    return False


def _go_embedded_files(files: Sequence[go_sources.GoFile]) -> dict[str, str]:
    """Path -> text of every file a closure file embeds with `//go:embed`.

    A binary file decodes with replacement characters: its text parts are still scanned.
    """

    def shown(path: Path) -> str:
        return path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else str(path)

    embedded: dict[str, str] = {}
    for file in files:
        # The directive is a comment, so it is read from the source, not from file.code.
        source = file.path.read_text(encoding="utf-8")
        for patterns in re.findall(r"(?m)^//go:embed\s+(.+)$", source):
            for pattern in patterns.split():
                matches = sorted(file.path.parent.glob(pattern.strip('"`')))
                assert matches, f"{shown(file.path)}: //go:embed {pattern} matches nothing"
                for match in matches:
                    for path in sorted(match.rglob("*")) if match.is_dir() else [match]:
                        if path.is_file():
                            embedded[shown(path)] = path.read_bytes().decode(errors="replace")
    return embedded


def _go_string_literals(code: str) -> list[str]:
    """Every interpreted and raw string literal in `code`; rune literals are skipped.

    The spans come from `_blank_go_literals`, which reads escapes and runes such as `'"'`.
    """
    blank = _blank_go_literals(code)
    return [
        code[match.start() : match.end()]
        for match in re.finditer(r"\"[^\"\n]*\"|`[^`]*`|'[^'\n]*'", blank)
        if not match.group().startswith("'")
    ]


def _go_template_methods(
    files: Sequence[go_sources.GoFile], templates: Mapping[str, str]
) -> dict[str, set[str]]:
    """Exported name -> where a template action names it as `.Name`.

    The templates are the embedded files and every Go string literal holding an action.
    """
    texts = dict(templates)
    for file in files:
        literals = _go_string_literals(file.code)
        for index, literal in enumerate(text for text in literals if "{{" in text):
            texts[f"{file.relative} template literal {index}"] = literal
    named: dict[str, set[str]] = {}
    for where, text in texts.items():
        for action in re.findall(r"\{\{.*?\}\}", text, re.DOTALL):
            for name in re.findall(r"\.([A-Z]\w*)", action):
                named.setdefault(name, set()).add(where)
    return named


def _assert_never_run(
    files: Sequence[go_sources.GoFile],
    main_package: str,
    unrun: frozenset[str],
    templates: Mapping[str, str],
) -> None:
    """Fail unless each unrun file is linked, names an AWS operation and none of it is reached.

    `templates` are the files the closure embeds (`_go_embedded_files`).
    """
    if not unrun:
        return
    by_name = {file.relative: file for file in files}
    reached = _go_reachable(files, main_package)
    # text/template and html/template call a method that a template names on whatever value
    # the template is given, and that call appears nowhere in Go code. So no template action
    # may name an exported method of an unrun file. internal/notifications/templates.go links
    # both packages into every closure; its embedded templates name only view-model fields.
    template_methods = _go_template_methods(files, templates)
    for relative in sorted(unrun):
        assert relative in by_name, f"{relative} is not in the closure any more"
        file = by_name[relative]
        naming = {
            (relative, name, text)
            for _, name, text in _go_declarations(file)
            if _names_aws_operation(file, text)
        }
        assert naming, f"{relative} names no AWS operation, so excluding it changes nothing"
        # Method edges match on the name alone, so a call on an unrelated type with the same
        # method name fails here too; the chain shows which call the search followed.
        ran = sorted(
            f"{declaration[1] or 'a package variable'} via {_go_chain(reached, declaration)}"
            for declaration in naming & reached.keys()
        )
        assert not ran, f"{relative} is not unrun: {main_package} reaches {'; '.join(ran)}"
        exported = {
            name
            for kind, name, _ in _go_declarations(file)
            if kind == "method" and name and name[0].isupper()
        }
        called = sorted(
            f"{name} ({', '.join(sorted(template_methods[name]))})"
            for name in exported & template_methods.keys()
        )
        assert not called, f"{relative} is not unrun: a template names {'; '.join(called)}"


@functools.cache
def _go_role(name: str) -> _GoRole:
    entrypoint = roles_by_name(load_roles())[name]["entrypoint"]
    files = go_sources.closure_files(entrypoint)
    unrun = GO_ROLE_UNRUN_FILES.get(name, frozenset())
    _assert_never_run(files, go_sources.MODULE + entrypoint, unrun, _go_embedded_files(files))
    return _derive_go_role(files, go_sources.closure(entrypoint), unrun)


def _setting_resources(texts: Mapping[str, str]) -> dict[str, str]:
    """Runtime setting -> the queue, secret or configuration set its output carries.

    outputs.tf describes each runtime output by the setting it feeds, e.g. SQS_SES_EVENTS_URL.
    """
    mapping: dict[str, str] = {}
    for block in _parse_hcl_body(texts["outputs.tf"])[1]:
        description = block.attrs.get("description", "")
        if block.kind != "output" or not re.fullmatch(r'"[A-Z][A-Z0-9_]+"', description):
            continue
        kinds = "|".join(_OUTPUT_RESOURCE_KINDS)
        match = re.search(rf"\baws_({kinds})\.(\w+)", block.attrs["value"])
        if match:
            mapping[_unquote(description)] = (
                f"{_OUTPUT_RESOURCE_KINDS[match.group(1)]}/{match.group(2)}"
            )
    return mapping


def _role_requirements(
    role: Mapping, go: _GoRole, settings: Mapping[str, str], namespace: str
) -> set[Grant]:
    """The grants a Go role's closure needs, each scoped to the resource the role uses."""
    name = role["name"]
    reached = {settings[key] for key in go.env_keys if key in settings}
    required: set[Grant] = set()
    assert ("dynamodb:Query" in go.operations) == bool(go.queries), name
    for action in go.operations:
        if action == "dynamodb:Query":
            required |= {(action, target, ()) for target in go.queries}
        elif action.startswith("dynamodb:"):
            required.add((action, "table", ()))
    sqs = {action for action in go.operations if action.startswith("sqs:")}
    queues = role["queues"]
    assert bool(sqs) == bool(queues), f"{name}: SQS calls {sorted(sqs)} but queues {queues}"
    if queues:
        modes = {queue["access"] for queue in queues}
        assert len(modes) == 1, f"{name}: one queue access mode per role is modelled"
        (mode,) = modes
        assert sqs <= SQS_ACCESS_ACTIONS[mode], f"{name}: {sorted(sqs)} do not only {mode}"
        for queue in queues:
            resource = f"queue/{queue['queue']}"
            assert resource in reached, f"{name}: its closure never reads the URL of {resource}"
            required |= {(action, resource, ()) for action in sqs}
    if "ses:SendEmail" in go.operations:
        sets = {resource for resource in reached if resource.startswith("ses/configuration-set/")}
        assert sets, f"{name}: sends email without a configuration set setting"
        required |= {
            ("ses:SendEmail", resource, SES_FROM_CONDITION) for resource in SES_IDENTITIES | sets
        }
    if "secretsmanager:GetSecretValue" in go.operations:
        secrets = {resource for resource in reached if resource.startswith("secret/")}
        assert secrets, f"{name}: reads a secret without a secret ARN setting"
        required |= {("secretsmanager:GetSecretValue", secret, ()) for secret in secrets}
    if "cloudwatch:PutMetricData" in go.operations:
        condition = ("StringEquals", "cloudwatch:namespace", (f'"{namespace}"',))
        required.add(("cloudwatch:PutMetricData", "*", condition))
    modelled = {"dynamodb", "sqs", "ses", "secretsmanager", "cloudwatch"}
    assert {action.split(":")[0] for action in go.operations} <= modelled, name
    return required


def _block_values(block) -> Iterator[str]:
    yield from block.attrs.values()
    for inner in block.blocks:
        yield from _block_values(inner)


def _names(block, reference: str) -> bool:
    pattern = re.compile(rf"(?<![\w.]){re.escape(reference)}(?!\w)")
    return any(pattern.search(value) for value in _block_values(block))


def _worker_resource(expression: str, resources: Mapping, gate: str | None) -> str:
    """The resource kind a policy statement names; a gated target must share the policy's gate."""
    if expression in _WORKER_LITERAL_RESOURCES:
        return _WORKER_LITERAL_RESOURCES[expression]
    for pattern, kind in _WORKER_RESOURCE_PATTERNS:
        match = re.fullmatch(pattern, expression)
        if match is None:
            continue
        target = re.search(r"\b(aws_\w+)\.(\w+)(\[0\])?", expression)
        assert target is not None, expression
        block = resources.get((target.group(1), target.group(2)))
        assert block is not None, f"unknown resource {expression}"
        target_gate = block.attrs.get("count")
        assert (target.group(3) is not None) == (target_gate is not None), expression
        assert target_gate in {None, gate}, f"{expression} is gated on {target_gate}, not on {gate}"
        return kind.format(*match.groups())
    raise AssertionError(f"unexpected resource {expression}")


def _document_statements(document, resource: Callable[[str], str]) -> set[tuple]:
    assert set(document.attrs) <= {"count"}, f"{document.labels}: only literal statements"
    assert {block.kind for block in document.blocks} == {"statement"}, document.labels
    found: set[tuple] = set()
    for statement in document.nested("statement"):
        assert set(statement.attrs) <= {"sid", "effect", "actions", "resources"}, statement.attrs
        effect = _unquote(statement.attrs.get("effect", '"Allow"'))
        assert effect in {"Allow", "Deny"}, document.labels
        assert {block.kind for block in statement.blocks} <= {"condition"}, document.labels
        conditions = statement.nested("condition")
        assert len(conditions) <= 1, f"{document.labels}: one condition per statement is modelled"
        condition: tuple = ()
        for block in conditions:
            assert set(block.attrs) == {"test", "variable", "values"}, block.attrs
            condition = (
                _unquote(block.attrs["test"]),
                _unquote(block.attrs["variable"]),
                tuple(_list_items(block.attrs["values"])),
            )
        actions = [_unquote(item) for item in _list_items(statement.attrs["actions"])]
        for action in actions:
            assert "*" not in action, f"wildcard action {action} in {document.labels[1]}"
        for expression in _list_items(statement.attrs["resources"]):
            target = resource(expression)
            found |= {(effect, action, target, condition) for action in actions}
    return found


def _document_grants(document, resources: Mapping, gate: str | None) -> set[Grant]:
    grants: set[Grant] = set()
    statements = _document_statements(
        document, functools.partial(_worker_resource, resources=resources, gate=gate)
    )
    for effect, action, resource, condition in statements:
        assert effect == "Allow", document.labels
        assert resource != "*" or condition, f"{document.labels[1]}: a * resource needs a condition"
        grants.add((action, resource, condition))
    return grants


def _principal_grants(
    texts: Mapping[str, str],
    principal: str,
    read: Callable[[object, Mapping, str | None], set[tuple]] = _document_grants,
) -> tuple[set[tuple], list[str]]:
    """Every grant attached to the ADR-020 user or role `principal`, and its policy labels.

    Only policy attachments may name the principal (outputs aside), and each one must be gated
    exactly like its policy, its document, the principal and every gated resource it names.
    """
    blocks = [block for text in texts.values() for block in _parse_hcl_body(text)[1]]
    owners = [
        block
        for block in blocks
        if block.kind == "resource"
        and block.labels[0] in {"aws_iam_user", "aws_iam_role"}
        and block.labels[1] == principal
    ]
    assert len(owners) == 1, f"exactly one IAM user or role {principal}"
    (owner,) = owners
    assert "permissions_boundary" not in owner.attrs, "a permissions boundary is not modelled"
    reference = f"{owner.labels[0]}.{principal}"
    gate = owner.attrs.get("count")
    index = "[0]" if gate is not None else ""
    kind, key = (
        ("aws_iam_user_policy_attachment", "user")
        if owner.labels[0] == "aws_iam_user"
        else ("aws_iam_role_policy_attachment", "role")
    )
    resources = {block.labels[:2]: block for block in blocks if block.kind == "resource"}
    documents = {
        block.labels[1]: block
        for block in blocks
        if block.kind == "data" and block.labels[0] == "aws_iam_policy_document"
    }
    grants: set[tuple] = set()
    policies: list[str] = []
    for block in blocks:
        if block is owner or block.kind == "output" or not _names(block, reference):
            continue
        assert block.kind == "resource" and block.labels[0] == kind, (
            f"unmodelled reference to {reference}: {block.kind} {block.labels}"
        )
        assert block.attrs[key] == f"{reference}{index}.name", block.labels
        attachment_gate = block.attrs.get("count")
        assert gate is None or attachment_gate == gate, (
            f"{block.labels[1]} is gated on {attachment_gate}, not on the principal's {gate}"
        )
        suffix = r"(\[0\])?"
        policy = re.fullmatch(rf"aws_iam_policy\.(\w+){suffix}\.arn", block.attrs["policy_arn"])
        assert policy is not None, f"{block.labels[1]}: only this module's policies are modelled"
        policy_block = resources[("aws_iam_policy", policy.group(1))]
        document = re.fullmatch(
            rf"data\.aws_iam_policy_document\.(\w+){suffix}\.json", policy_block.attrs["policy"]
        )
        assert document is not None, policy.group(1)
        statements = documents[document.group(1)]
        for gated in (policy_block, statements):
            assert gated.attrs.get("count") == attachment_gate, (
                f"{gated.labels[1]} is gated on {gated.attrs.get('count')}, "
                f"not on {attachment_gate}"
            )
        indexed = attachment_gate is not None
        assert (policy.group(2) is not None) == indexed == (document.group(2) is not None)
        grants |= read(statements, resources, attachment_gate)
        policies.append(policy.group(1))
    assert grants, f"no grant reaches {reference}"
    return grants, policies


def _show(role: str, grant: Grant) -> str:
    action, resource, condition = grant
    shown = f"{role}: {action} on {resource}"
    return f"{shown} if {condition[1]} = {', '.join(condition[2])}" if condition else shown


def _required_for(texts: Mapping[str, str], name: str) -> set[Grant]:
    table = load_roles()
    role = roles_by_name(table)[name]
    return _role_requirements(
        role,
        _go_role(name),
        _setting_resources(texts),
        table["unit_health"]["namespace"],
    )


def _worker_role_problems(texts: Mapping[str, str], name: str) -> list[str]:
    required = _required_for(texts, name)
    granted, _ = _principal_grants(texts, roles_by_name(load_roles())[name]["iam_principal"])
    return sorted(
        [f"missing: {_show(name, grant)}" for grant in required - granted]
        + [f"extra: {_show(name, grant)}" for grant in granted - required]
    )


# --- Tests: per-role principals ------------------------------------------------------------------


@pytest.mark.parametrize("role", GO_ROLE_NAMES)
def test_each_go_role_principal_grants_exactly_its_closure(role: str) -> None:
    assert _worker_role_problems(_tofu_texts(), role) == []


def test_every_go_role_has_a_principal_in_workers_tf_and_nothing_else_does() -> None:
    table = roles_by_name(load_roles())
    assert set(GO_ROLE_NAMES) == set(GO_ROLE_FLOORS)
    blocks = _parse_hcl_body((TOFU_DIR / "workers.tf").read_text(encoding="utf-8"))[1]
    declared = {
        block.labels[1]
        for block in blocks
        if block.kind == "resource" and block.labels[0] in {"aws_iam_user", "aws_iam_role"}
    }
    assert declared == {table[name]["iam_principal"] for name in GO_ROLE_NAMES}
    for name in GO_ROLE_NAMES:
        assert table[name]["entrypoint"] == f"cmd/{name}"


@pytest.mark.parametrize("role", GO_ROLE_NAMES)
def test_the_derivation_reaches_the_known_grants(role: str) -> None:
    required = {(action, resource) for action, resource, _ in _required_for(_tofu_texts(), role)}

    assert required >= GO_ROLE_FLOORS[role]


def test_the_ses_consumers_share_only_what_both_derive() -> None:
    texts = _tofu_texts()
    roles = roles_by_name(load_roles())
    email, email_policies = _principal_grants(texts, roles["email-worker"]["iam_principal"])
    feedback, feedback_policies = _principal_grants(
        texts, roles["ses-feedback-worker"]["iam_principal"]
    )

    shared = email & feedback
    assert shared == _required_for(texts, "email-worker") & _required_for(
        texts, "ses-feedback-worker"
    )
    assert {resource for _, resource, _ in shared} == {"table"}
    assert set(email_policies).isdisjoint(feedback_policies)
    assert {resource for _, resource, _ in email if resource.startswith("queue/")} == {
        "queue/notification_jobs"
    }
    assert {resource for _, resource, _ in feedback if resource.startswith("queue/")} == {
        "queue/ses_events"
    }
    assert not any(resource.startswith("ses/") for _, resource, _ in feedback)


def test_no_policy_serves_two_principals_or_a_legacy_one() -> None:
    texts = _tofu_texts()
    roles = roles_by_name(load_roles())
    seen: dict[str, str] = {}
    for name in GO_ROLE_NAMES:
        _, policies = _principal_grants(texts, roles[name]["iam_principal"])
        for policy in policies:
            assert seen.setdefault(policy, name) == name, (
                f"{policy} serves {seen[policy]} and {name}"
            )
    # The shared workers policies (iam_runtime.tf, ses.tf, telegram.tf) stay off the new
    # principals, and the new policies off the legacy users.
    legacy = {
        "dynamodb_domain_access_workers",
        "notification_jobs_access",
        "email_worker",
        "telegram_worker",
    }
    assert legacy.isdisjoint(seen)
    for path in sorted(TOFU_DIR.glob("*.tf")):
        for block in _parse_hcl_body(path.read_text(encoding="utf-8"))[1]:
            if any(_names(block, f"aws_iam_policy.{policy}") for policy in seen):
                assert path.name == "workers.tf", (path.name, block.labels)


def test_derived_indexes_are_domain_table_indexes() -> None:
    dynamodb = _parse_hcl_body((TOFU_DIR / "dynamodb.tf").read_text(encoding="utf-8"))[1]
    (domain,) = [block for block in dynamodb if block.labels == ("aws_dynamodb_table", "domain")]
    indexes = {_unquote(block.attrs["name"]) for block in domain.nested("global_secondary_index")}
    derived = {
        target.removeprefix("index/")
        for name in GO_ROLE_NAMES
        for target in _go_role(name).queries
        if target.startswith("index/")
    }

    assert derived == {"AlertEvaluationByDue", "NotificationRelayByAvailableAt"}
    assert derived <= indexes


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
            'import sestypes "github.com/aws/aws-sdk-go-v2/service/sesv2/types"\n'
            "func s() { _ = sestypes.EmailContent{Template: &sestypes.Template{}} }",
            {"github.com/aws/aws-sdk-go-v2/service/sesv2/types"},
            "a templated send needs the SES template resource",
            id="ses-template",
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


_EMAIL_DOCUMENT = 'data "aws_iam_policy_document" "email_worker_runtime" {'
_EMAIL_JOBS = "resources = [aws_sqs_queue.notification_jobs.arn]"
_RELAY_DOCUMENT = 'data "aws_iam_policy_document" "notification_relay_runtime" {'
_MONITOR_DOCUMENT = 'data "aws_iam_policy_document" "worker_monitor_runtime" {'
_EVALUATOR_DOCUMENT = 'data "aws_iam_policy_document" "alert_evaluator_runtime" {'
_RELAY_TELEGRAM = 'resource "aws_iam_user_policy_attachment" "notification_relay_telegram" {'
_FEEDBACK_ATTACHMENT = 'resource "aws_iam_user_policy_attachment" "ses_feedback_worker_runtime" {'


@pytest.mark.parametrize(
    ("role", "header", "old", "new", "expected"),
    [
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            '"dynamodb:PutItem",',
            "",
            "missing: email-worker: dynamodb:PutItem on table",
            id="drop-action",
        ),
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            '"dynamodb:UpdateItem",',
            '"dynamodb:UpdateItem", "dynamodb:DeleteItem",',
            "extra: email-worker: dynamodb:DeleteItem on table",
            id="unused-action",
        ),
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            _EMAIL_JOBS,
            'resources = ["*"]',
            "email_worker_runtime: a * resource needs a condition",
            id="widen-resource",
        ),
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            _EMAIL_JOBS,
            "resources = [aws_sqs_queue.ses_events[0].arn]",
            "extra: email-worker: sqs:ReceiveMessage on queue/ses_events",
            id="wrong-queue",
        ),
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            "      aws_sesv2_configuration_set.notifications[0].arn,\n",
            "",
            "missing: email-worker: ses:SendEmail on ses/configuration-set/notifications",
            id="drop-configuration-set",
        ),
        pytest.param(
            "email-worker",
            _EMAIL_DOCUMENT,
            'variable = "ses:FromAddress"',
            'variable = "ses:FromDisplayName"',
            "missing: email-worker: ses:SendEmail on ses/identity/address if ses:FromAddress",
            id="wrong-ses-condition",
        ),
        pytest.param(
            "email-worker",
            _FEEDBACK_ATTACHMENT,
            "aws_iam_user.ses_feedback_worker[0].name",
            "aws_iam_user.email_worker[0].name",
            "extra: email-worker: sqs:ReceiveMessage on queue/ses_events",
            id="other-role-policy",
        ),
        pytest.param(
            "worker-monitor",
            _MONITOR_DOCUMENT,
            'variable = "cloudwatch:namespace"',
            'variable = "aws:RequestedRegion"',
            "missing: worker-monitor: cloudwatch:PutMetricData on * if cloudwatch:namespace",
            id="drop-namespace-condition",
        ),
        pytest.param(
            "alert-evaluator",
            _EVALUATOR_DOCUMENT,
            '/index/AlertEvaluationByDue"',
            '/index/*"',
            "unexpected resource",
            id="index-wildcard",
        ),
        pytest.param(
            "alert-evaluator",
            _EVALUATOR_DOCUMENT,
            '/index/AlertEvaluationByDue"',
            '/index/AlertEventsByTenantTime"',
            "extra: alert-evaluator: dynamodb:Query on index/AlertEventsByTenantTime",
            id="wrong-index",
        ),
        pytest.param(
            "notification-relay",
            _RELAY_DOCUMENT,
            'actions   = ["sqs:SendMessage"]',
            'actions   = ["sqs:*"]',
            "wildcard action sqs:*",
            id="wildcard-action",
        ),
        pytest.param(
            "notification-relay",
            _RELAY_TELEGRAM,
            "count = var.telegram_delivery ? 1 : 0",
            "count = var.email_delivery ? 1 : 0",
            "is gated on var.telegram_delivery ? 1 : 0, not on var.email_delivery ? 1 : 0",
            id="other-gate",
        ),
        pytest.param(
            "notification-relay",
            _RELAY_DOCUMENT,
            "resources = [aws_sqs_queue.notification_jobs.arn]",
            "resources = [aws_sqs_queue.telegram_notification_jobs[0].arn]",
            "is gated on var.telegram_delivery ? 1 : 0, not on None",
            id="ungated-grant-on-gated-queue",
        ),
    ],
)
def test_worker_principal_mutants_fail(
    role: str, header: str, old: str, new: str, expected: str
) -> None:
    texts = _tofu_texts()
    texts["workers.tf"] = _edit_block(texts["workers.tf"], header, old, new)

    try:
        problems = _worker_role_problems(texts, role)
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems


@pytest.mark.parametrize(
    "smuggled",
    [
        (
            'resource "aws_iam_access_key" "worker_monitor" {\n'
            "  user = aws_iam_user.worker_monitor.name\n"
            "}\n"
        ),
        (
            'resource "aws_iam_user_policy" "worker_monitor" {\n'
            "  user   = aws_iam_user.worker_monitor.name\n"
            '  policy = "{}"\n'
            "}\n"
        ),
    ],
    ids=["access-key", "inline-policy"],
)
def test_anything_else_naming_a_principal_fails(smuggled: str) -> None:
    texts = _tofu_texts()
    texts["workers.tf"] += "\n" + smuggled

    with pytest.raises(AssertionError, match="unmodelled reference to aws_iam_user.worker_monitor"):
        _worker_role_problems(texts, "worker-monitor")


AWS_IOT_PROVISIONING_ENTRY = "limnopulse_workers.aws_iot_provisioning"
AWS_IOT_PROVISIONING_PRINCIPAL = "aws_iot_provisioning"
AWS_CLIENT_SERVICES = ("dynamodb", "iot", "sqs")
CLIENT_RECEIVERS = frozenset({"client", "_client", "self.client", "self._client"})
CLIENT_ATTRIBUTES = frozenset({"meta"})
DYNAMODB_TABLE_KINDS = {"domain": "table", "audit": "audit"}
DYNAMODB_ITEM_SCANNED = frozenset({*PY_WRITE_METHODS.values(), "dynamodb:TransactWriteItems"})
IOT_RESOURCE_KINDS = {
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:thing/lp-${var.environment}-di_*"': (
        "iot/thing"
    ),
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:cert/*"': "iot/cert",
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:thinggroup/*"': "iot/thinggroup",
}
_ON_ENVIRONMENT_THINGS = ("ArnLike", "iot:thingArn", ("iot/thing",))
IOT_ACTION_RESOURCES = {
    "iot:AttachPolicy": ("iot/cert", ()),
    "iot:AttachThingPrincipal": ("iot/cert", _ON_ENVIRONMENT_THINGS),
    "iot:CreateCertificateFromCsr": ("*", ()),
    "iot:CreateThing": ("iot/thing", ()),
    "iot:DeleteCertificate": ("iot/cert", ()),
    "iot:DeleteThing": ("iot/thing", ()),
    "iot:DetachPolicy": ("iot/cert", ()),
    "iot:DetachThingPrincipal": ("iot/cert", _ON_ENVIRONMENT_THINGS),
    "iot:ListAttachedPolicies": ("*", ()),
    "iot:ListPrincipalThings": ("iot/cert", ()),
    "iot:ListThingPrincipals": ("iot/thing", ()),
    "iot:ListThings": ("*", ()),
    "iot:UpdateCertificate": ("iot/cert", ()),
}
AWS_IOT_PROVISIONING_DENIES = {
    ("iot:AttachPrincipalPolicy", "*", ()),
    ("iot:CreateKeysAndCertificate", "*", ()),
    ("iot:CreatePolicy", "*", ()),
    ("iot:CreatePolicyVersion", "*", ()),
    ("iot:SetDefaultPolicyVersion", "*", ()),
    ("iot:UpdateThing", "*", ()),
    ("iot:AttachPolicy", "iot/thinggroup", ()),
}
AWS_IOT_PROVISIONING_FORBIDDEN = frozenset({"iot:updatething", "iot:createkeysandcertificate"})
AWS_IOT_PROVISIONING_QUEUES = frozenset(
    {"queue/provisioning_commands", "queue/device_connection_events"}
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
        for action in SQS_ACCESS_ACTIONS["consume"]
        for queue in AWS_IOT_PROVISIONING_QUEUES
    ),
    *((action, *target) for action, target in IOT_ACTION_RESOURCES.items()),
}
_AWS_IOT_ADAPTER = "packages/core/src/limnopulse_core/adapters/aws_iot.py"
_AWS_IOT_WORKER = "packages/workers/src/limnopulse_workers/aws_iot_provisioning.py"
_SQS_ADAPTER = "packages/core/src/limnopulse_core/adapters/sqs_ingestion.py"
_DEVICE_CREDENTIALS = "packages/core/src/limnopulse_core/repositories/device_credentials.py"
AWS_IOT_PROVISIONING_REACHED = {
    (_AWS_IOT_WORKER, "main"),
    (_AWS_IOT_WORKER, "build_worker"),
    (_AWS_IOT_ADAPTER, "AwsIotDeviceIdentityProvider.create_certificate"),
    (_AWS_IOT_ADAPTER, "AwsIotDeviceIdentityProvider.list_device_integration_ids"),
    (_SQS_ADAPTER, "SqsIngressQueue.receive"),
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


@functools.cache
def _client_operations() -> dict[str, frozenset[str]]:
    session = botocore.session.get_session()
    operations: dict[str, set[str]] = collections.defaultdict(set)
    for service in AWS_CLIENT_SERVICES:
        for name in session.get_service_model(service).operation_names:
            operations[botocore.xform_name(name)].add(f"{service}:{name}")
    return {method: frozenset(actions) for method, actions in operations.items()}


@functools.cache
def _aws_services() -> frozenset[str]:
    return frozenset(botocore.session.get_session().get_available_services())


@functools.cache
def _worker_setting_fields() -> frozenset[str]:
    tree = ast.parse((WORKERS_PACKAGE / "settings.py").read_text(encoding="utf-8"))
    (settings,) = [
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "WorkerSettings"
    ]
    return frozenset(
        node.target.id
        for node in settings.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    )


def _body_nodes(root: ast.AST) -> Iterator[ast.AST]:
    pending = list(ast.iter_child_nodes(root))
    while pending:
        node = pending.pop()
        yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            pending.extend(ast.iter_child_nodes(node))


def _client_references(
    sources: _PythonSources, reached: set[_Function], modules: Iterable[tuple[str, str]]
) -> list[tuple[_Function, ast.Attribute, ast.Call, str]]:
    operations = _client_operations()
    roots: list[tuple[str, _Function | None, ast.AST]] = [
        (module, None, ast.parse(text)) for module, text in modules
    ]
    roots += [(function.module, function, function.node) for function in reached]
    references: list[tuple[_Function, ast.Attribute, ast.Call, str]] = []
    problems: list[str] = []
    for module, function, root in roots:
        site = f"{module}::{function.qualname if function else '<module>'}"
        nodes = list(_body_nodes(root))
        calls: dict[int, ast.Call] = {}
        for node in nodes:
            if isinstance(node, ast.Call):
                calls.update((id(position), node) for position in (node.func, *node.args))
                named = node.args[0] if node.args else None
                if (
                    isinstance(named, ast.Constant)
                    and named.value in _aws_services()
                    and named.value not in AWS_CLIENT_SERVICES
                ):
                    problems.append(f"{site}: a {named.value} client is not modelled")
            if (isinstance(node, ast.Constant) and node.value == "IndexName") or (
                isinstance(node, ast.keyword) and node.arg == "IndexName"
            ):
                problems.append(f"{site}: an index request is not modelled")
        for node in nodes:
            if not isinstance(node, ast.Attribute):
                continue
            actions = operations.get(node.attr, frozenset())
            if ast.unparse(node.value) not in CLIENT_RECEIVERS:
                if actions and node.attr not in sources.functions:
                    problems.append(
                        f"{site}: {ast.unparse(node)} may call {sorted(actions)} on a client "
                        "the scan cannot see"
                    )
                continue
            if node.attr in CLIENT_ATTRIBUTES:
                continue
            if len(actions) != 1 or function is None or id(node) not in calls:
                problems.append(f"{site}: unmodelled client use {ast.unparse(node)}")
                continue
            (action,) = actions
            references.append((function, node, calls[id(node)], action))
    assert problems == [], problems
    return references


def _constructed(
    sources: _PythonSources,
    function: _Function,
    attribute: str,
    depth: int,
    resolve: Callable[[ast.expr, _Scope, int], set[str]],
) -> set[str]:
    owner = function.qualname.split(".")[0]
    target = f"self.{attribute}"
    assigned = [
        (method, node)
        for candidates in sources.functions.values()
        for method in candidates
        if method.module == function.module and method.qualname.startswith(f"{owner}.")
        for node in _own_nodes(method.node)
        if isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign))
        and target
        in {
            ast.unparse(item)
            for item in (node.targets if isinstance(node, ast.Assign) else [node.target])
        }
    ]
    assert assigned, f"nothing assigns {target} in {owner}"
    constructions = sources.calls.get(owner, [])
    assert constructions, f"nothing constructs {owner}"
    found: set[str] = set()
    for method, node in assigned:
        assert (
            method.qualname == f"{owner}.__init__"
            and isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Name)
            and node.value.id in method.params()
        ), f"{target} is not a constructor parameter of {owner}"
        for call, caller in constructions:
            assert not any(isinstance(argument, ast.Starred) for argument in call.args)
            bound: dict[str | None, ast.expr] = dict(
                zip(method.positional()[1:], call.args, strict=False)
            )
            bound.update((keyword.arg, keyword.value) for keyword in call.keywords)
            assert None not in bound, ast.unparse(call)
            assert node.value.id in bound, f"{ast.unparse(call)} leaves {node.value.id} unbound"
            found |= resolve(bound[node.value.id], _Scope(caller), depth + 1)
    return found


def _queue_settings(
    sources: _PythonSources, expr: ast.expr, scope: _Scope, depth: int = 0
) -> set[str]:
    sources._guard(expr, depth)
    resolve = functools.partial(_queue_settings, sources)
    if isinstance(expr, ast.Attribute) and ast.unparse(expr.value) == "self" and scope.function:
        return _constructed(sources, scope.function, expr.attr, depth, resolve)
    if (
        isinstance(expr, ast.Attribute)
        and expr.attr in _worker_setting_fields()
        and expr.attr.endswith("_queue_url")
    ):
        return {expr.attr.upper()}
    if isinstance(expr, ast.Name):
        return sources._name(expr.id, scope, depth, resolve)
    raise AssertionError(f"cannot resolve the queue {ast.unparse(expr)}")


def _python_principal_required(
    modules: tuple[tuple[str, str], ...], texts: Mapping[str, str]
) -> set[Grant]:
    sources = _PythonSources(list(modules))
    reached = _reached(sources, modules)
    required: set[Grant] = {
        (write.action, DYNAMODB_TABLE_KINDS[table], ())
        for write in sources.writes(reached)
        for table in write.tables
    }
    queues = _setting_resources(texts)
    for function, node, call, action in _client_references(sources, reached, modules):
        scope = _Scope(function)
        where = f"{function.module}::{function.qualname} {action}"
        if action.startswith("iot:"):
            assert action in IOT_ACTION_RESOURCES, f"{where}: no resource model"
            required.add((action, *IOT_ACTION_RESOURCES[action]))
        elif action.startswith("sqs:"):
            urls = [keyword.value for keyword in call.keywords if keyword.arg == "QueueUrl"]
            assert len(urls) == 1, f"{where}: the queue is not a QueueUrl keyword"
            for setting in _queue_settings(sources, urls[0], scope):
                assert setting in queues, f"{where}: no output names the queue {setting}"
                required.add((action, queues[setting], ()))
        elif action not in DYNAMODB_ITEM_SCANNED:
            for _, requests, table in sources._write_parts(call, {node.attr: action}):
                tables = (
                    sources.table(table, scope)
                    if table is not None
                    else set().union(*(sources.request_tables(item, scope) for item in requests))
                )
                assert tables, f"{where}: no table"
                required |= {(action, DYNAMODB_TABLE_KINDS[kind], ()) for kind in tables}
    return required


@functools.cache
def _aws_iot_provisioning_required() -> frozenset[Grant]:
    return frozenset(
        _python_principal_required(_closure_modules(AWS_IOT_PROVISIONING_ENTRY), _tofu_texts())
    )


def _tofu_locals(texts: Mapping[str, str]) -> dict[str, str]:
    values: dict[str, str] = {}
    for text in texts.values():
        for block in _parse_hcl_body(text)[1]:
            if block.kind != "locals":
                continue
            for name, value in block.attrs.items():
                assert name not in values, f"local.{name} is declared twice"
                values[name] = value
    return values


def _expand_locals(expression: str, values: Mapping[str, str]) -> str:
    strings = {
        f"${{local.{name}}}": value[1:-1]
        for name, value in values.items()
        if re.fullmatch(r'"[^"]*"', value)
    }
    expanded = f'"${{{expression}}}"' if re.fullmatch(r"local\.\w+", expression) else expression
    for _ in range(_MAX_DEPTH):
        replaced = re.sub(
            r"\$\{local\.\w+\}", lambda match: strings.get(match.group(0), match.group(0)), expanded
        )
        if replaced == expanded:
            return expanded
        expanded = replaced
    raise AssertionError(f"locals nest too deep in {expression}")


def _provisioning_statements(
    document, resources: Mapping, gate: str | None, *, local_values: Mapping[str, str]
) -> set[tuple]:
    def resource(expression: str) -> str:
        expanded = _expand_locals(expression, local_values)
        if expanded in IOT_RESOURCE_KINDS:
            return IOT_RESOURCE_KINDS[expanded]
        return _worker_resource(expanded, resources, gate)

    found: set[tuple] = set()
    for effect, action, target, condition in _document_statements(document, resource):
        if condition:
            test, variable, values = condition
            condition = (test, variable, tuple(resource(value) for value in values))
        found.add((document.labels[1], effect, action, target, condition))
    return found


def _aws_iot_provisioning_statements(texts: Mapping[str, str]) -> tuple[set[tuple], list[str]]:
    read = functools.partial(_provisioning_statements, local_values=_tofu_locals(texts))
    return _principal_grants(texts, AWS_IOT_PROVISIONING_PRINCIPAL, read)


def _aws_iot_provisioning_problems(
    texts: Mapping[str, str], required: Iterable[Grant]
) -> list[str]:
    name = AWS_IOT_PROVISIONING_PRINCIPAL
    statements, _ = _aws_iot_provisioning_statements(texts)
    effects: dict[str, set[str]] = collections.defaultdict(set)
    allows: set[Grant] = set()
    denies: set[Grant] = set()
    for document, effect, action, resource, condition in statements:
        effects[document].add(effect)
        (allows if effect == "Allow" else denies).add((action, resource, condition))
    problems = [
        f"{document} mixes Allow and Deny" for document, found in effects.items() if len(found) > 1
    ]
    problems += [f"conditional deny: {_show(name, grant)}" for grant in denies if grant[2]]

    def denied(grant: Grant) -> bool:
        return any(
            action.lower() == grant[0].lower() and resource in {"*", grant[1]}
            for action, resource, _ in denies
        )

    effective = {grant for grant in allows if not denied(grant)}
    problems += [
        f"{'denied' if grant in allows else 'missing'}: {_show(name, grant)}"
        for grant in set(required) - effective
    ]
    problems += [f"extra: {_show(name, grant)}" for grant in allows - set(required)]
    problems += [
        f"guardrail missing: {_show(name, grant)}" for grant in AWS_IOT_PROVISIONING_DENIES - denies
    ]
    problems += [
        f"unexpected deny: {_show(name, grant)}" for grant in denies - AWS_IOT_PROVISIONING_DENIES
    ]
    problems += [
        f"forbidden: {_show(name, grant)}"
        for grant in effective
        if grant[0].lower() in AWS_IOT_PROVISIONING_FORBIDDEN
        or grant[1].startswith("queue/telemetry_ingress")
    ]
    return sorted(problems)


def test_aws_iot_provisioning_policy_grants_exactly_what_the_worker_reaches() -> None:
    assert _aws_iot_provisioning_problems(_tofu_texts(), _aws_iot_provisioning_required()) == []


def test_aws_iot_provisioning_derivation_reaches_the_known_actions() -> None:
    modules = _closure_modules(AWS_IOT_PROVISIONING_ENTRY)
    sources = _PythonSources(list(modules))
    reached = {(function.module, function.qualname) for function in _reached(sources, modules)}
    required = _aws_iot_provisioning_required()

    assert reached >= AWS_IOT_PROVISIONING_REACHED
    assert required >= AWS_IOT_PROVISIONING_FLOOR
    assert {target for _, target, _ in required if target.startswith("queue/")} == (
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


def test_aws_iot_provisioning_holds_no_ingress_grant_and_keeps_its_guardrails() -> None:
    statements, policies = _aws_iot_provisioning_statements(_tofu_texts())
    documents = {
        effect: {document for document, found, *_ in statements if found == effect}
        for effect in ("Allow", "Deny")
    }
    denied = {(action, target) for _, effect, action, target, _ in statements if effect == "Deny"}

    assert sorted(policies) == ["aws_iot_provisioning", "aws_iot_provisioning_guardrails"]
    assert documents == {
        "Allow": {"aws_iot_provisioning"},
        "Deny": {"aws_iot_provisioning_guardrails"},
    }
    assert not [statement for statement in statements if "telemetry" in statement[3]]
    assert {("iot:UpdateThing", "*"), ("iot:CreateKeysAndCertificate", "*")} <= denied


_IOT_DOCUMENT = 'data "aws_iam_policy_document" "aws_iot_provisioning" {'
_IOT_GUARDRAILS = 'data "aws_iam_policy_document" "aws_iot_provisioning_guardrails" {'
_IOT_GUARDRAILS_ATTACHMENT = (
    'resource "aws_iam_user_policy_attachment" "aws_iot_provisioning_guardrails" {'
)
_IOT_CERTIFICATE_RESOURCES = (
    '"iot:UpdateCertificate",\n    ]\n    resources = [local.iot_certificate_arn]'
)
_IOT_THING_CONDITION = (
    "\n    condition {\n"
    '      test     = "ArnLike"\n'
    '      variable = "iot:thingArn"\n'
    "      values   = [local.iot_thing_arn]\n"
    "    }\n"
)


@pytest.mark.parametrize(
    ("edits", "expected"),
    [
        pytest.param(
            [(_IOT_DOCUMENT, '      "iot:ListThings",\n', "")],
            "missing: aws_iot_provisioning: iot:ListThings on *",
            id="drop-iot-action",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, '      "dynamodb:ConditionCheckItem",\n', "")],
            "missing: aws_iot_provisioning: dynamodb:ConditionCheckItem on table",
            id="drop-dynamodb-action",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, "      aws_sqs_queue.device_connection_events[0].arn,\n", "")],
            "missing: aws_iot_provisioning: sqs:ReceiveMessage on queue/device_connection_events",
            id="drop-queue",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, '"iot:ListThings",', '"iot:ListThings", "iot:DescribeThing",')],
            "extra: aws_iot_provisioning: iot:DescribeThing on *",
            id="unused-iot-action",
        ),
        pytest.param(
            [
                (
                    _IOT_DOCUMENT,
                    '"iot:DeleteCertificate",',
                    '"iot:DeleteCertificate", "iot:DescribeCertificate",',
                )
            ],
            "extra: aws_iot_provisioning: iot:DescribeCertificate on iot/cert",
            id="unused-describe-certificate",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, '"sqs:ReceiveMessage",', '"sqs:ReceiveMessage", "sqs:SendMessage",')],
            "extra: aws_iot_provisioning: sqs:SendMessage on queue/provisioning_commands",
            id="unused-sqs-action",
        ),
        pytest.param(
            [
                (
                    _IOT_DOCUMENT,
                    _IOT_CERTIFICATE_RESOURCES,
                    _IOT_CERTIFICATE_RESOURCES.replace("local.iot_certificate_arn", '"*"'),
                )
            ],
            "extra: aws_iot_provisioning: iot:UpdateCertificate on *",
            id="widen-certificate-resource",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, "resources = [local.iot_thing_arn]", 'resources = ["*"]')],
            "extra: aws_iot_provisioning: iot:CreateThing on *",
            id="widen-thing-resource",
        ),
        pytest.param(
            [
                (
                    "locals {",
                    '"${local.iot_arn_prefix}:cert/*"',
                    '"${local.iot_arn_prefix}:*"',
                )
            ],
            "unexpected resource",
            id="widen-certificate-local",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, '"iot:ListThings",', '"iot:*",')],
            "wildcard action iot:* in aws_iot_provisioning",
            id="wildcard-action",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, _IOT_THING_CONDITION, "")],
            "extra: aws_iot_provisioning: iot:AttachThingPrincipal on iot/cert",
            id="drop-thing-condition",
        ),
        pytest.param(
            [(_IOT_DOCUMENT, "values   = [local.iot_thing_arn]", 'values   = ["*"]')],
            "extra: aws_iot_provisioning: iot:DetachThingPrincipal on iot/cert if iot:thingArn = *",
            id="widen-thing-condition",
        ),
        pytest.param(
            [
                (
                    _IOT_DOCUMENT,
                    "resources = [aws_dynamodb_table.audit.arn]",
                    "resources = [aws_dynamodb_table.domain.arn]",
                )
            ],
            "missing: aws_iot_provisioning: dynamodb:PutItem on audit",
            id="audit-on-domain",
        ),
        pytest.param(
            [
                (
                    _IOT_DOCUMENT,
                    "aws_sqs_queue.device_connection_events[0].arn,",
                    "aws_sqs_queue.telemetry_ingress[0].arn,",
                )
            ],
            "aws_sqs_queue.telemetry_ingress[0].arn is gated on var.telemetry_ingress ? 1 : 0",
            id="telemetry-ingress-queue",
        ),
        pytest.param(
            [(_IOT_GUARDRAILS, '      "iot:UpdateThing",\n', "")],
            "guardrail missing: aws_iot_provisioning: iot:UpdateThing on *",
            id="drop-guardrail-deny",
        ),
        pytest.param(
            [
                (
                    _IOT_GUARDRAILS,
                    'resources = ["${local.iot_arn_prefix}:thinggroup/*"]',
                    "resources = [local.iot_certificate_arn]",
                )
            ],
            "guardrail missing: aws_iot_provisioning: iot:AttachPolicy on iot/thinggroup",
            id="move-thing-group-deny",
        ),
        pytest.param(
            [
                (
                    _IOT_GUARDRAILS_ATTACHMENT,
                    "aws_iam_user.aws_iot_provisioning[0].name",
                    "aws_iam_user.api.name",
                )
            ],
            "guardrail missing: aws_iot_provisioning: iot:CreateKeysAndCertificate on *",
            id="detach-guardrails",
        ),
        pytest.param(
            [(_IOT_GUARDRAILS, '"iot:CreatePolicy",', '"iot:CreatePolicy", "iot:DeleteThing",')],
            "denied: aws_iot_provisioning: iot:DeleteThing on iot/thing",
            id="deny-a-needed-action",
        ),
        pytest.param(
            [(_IOT_GUARDRAILS, 'effect    = "Deny"', 'effect    = "Allow"')],
            "aws_iot_provisioning_guardrails mixes Allow and Deny",
            id="allow-in-guardrails",
        ),
        pytest.param(
            [
                (_IOT_DOCUMENT, '"iot:CreateThing",', '"iot:CreateThing", "iot:UpdateThing",'),
                (_IOT_GUARDRAILS, '      "iot:UpdateThing",\n', ""),
            ],
            "forbidden: aws_iot_provisioning: iot:UpdateThing on iot/thing",
            id="allow-update-thing",
        ),
    ],
)
def test_aws_iot_provisioning_policy_mutants_fail(
    edits: list[tuple[str, str, str]], expected: str
) -> None:
    texts = _tofu_texts()
    for header, old, new in edits:
        texts["iot.tf"] = _edit_block(texts["iot.tf"], header, old, new)

    try:
        problems = _aws_iot_provisioning_problems(texts, _aws_iot_provisioning_required())
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems


@pytest.mark.parametrize(
    ("module", "old", "new", "expected"),
    [
        pytest.param(
            _SQS_ADAPTER,
            "    ) -> list[IngressQueueMessage]:\n",
            "    ) -> list[IngressQueueMessage]:\n"
            "        self._client.get_queue_attributes(QueueUrl=self._queue_url)\n",
            "missing: aws_iot_provisioning: sqs:GetQueueAttributes on queue/provisioning_commands",
            id="queue-attributes",
        ),
        pytest.param(
            _AWS_IOT_WORKER,
            "queue_url=settings.device_connection_events_queue_url",
            "queue_url=settings.sqs_telemetry_ingress_queue_url",
            "missing: aws_iot_provisioning: sqs:ReceiveMessage on queue/telemetry_ingress",
            id="telemetry-ingress-lane",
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
def test_a_call_the_provisioning_policy_does_not_cover_fails(
    module: str, old: str, new: str, expected: str
) -> None:
    modules = dict(_closure_modules(AWS_IOT_PROVISIONING_ENTRY))
    assert modules[module].count(old) == 1
    modules[module] = modules[module].replace(old, new)
    texts = _tofu_texts()

    try:
        problems = _aws_iot_provisioning_problems(
            texts, _python_principal_required(tuple(modules.items()), texts)
        )
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems
