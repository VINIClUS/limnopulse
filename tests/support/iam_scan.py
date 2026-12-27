import ast
import collections
import functools
import itertools
import json
import os
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import botocore.session

from limnopulse_workers.billing_cloudwatch import MetricsNamespace
from tests.support import go_sources
from tests.support.worker_roles import load_roles, roles_by_name

ROOT = Path(__file__).resolve().parents[2]
API_PACKAGE = ROOT / "packages" / "api" / "src" / "limnopulse_api"
CORE_PACKAGE = ROOT / "packages" / "core" / "src" / "limnopulse_core"
WORKERS_PACKAGE = ROOT / "packages" / "workers" / "src" / "limnopulse_workers"
STREAM_PACKAGE = ROOT / "packages" / "stream" / "src" / "limnopulse_stream"
PACKAGE_SOURCES = {
    package.name: package.parent
    for package in (API_PACKAGE, CORE_PACKAGE, WORKERS_PACKAGE, STREAM_PACKAGE)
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


# --- Python: transaction items and standalone writes -------------------------------------------

_DOMAIN_TABLE_EXPRESSIONS = {"self.table_name", "self.domain_table_name"}
_AUDIT_TABLE_EXPRESSIONS = {"self.audit_table_name"}
_TABLE_ATTRIBUTES = {"table_name", "domain_table_name", "audit_table_name"}
_MAX_DEPTH = 25


Grant = tuple[str, str, tuple]
SETTING_RESOURCE = "setting/"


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


WORKER_ONLY_CORE_WRITES = frozenset(
    {
        "DynamoBillingRepository.create_enterprise_plan_version",
        "DynamoBillingRepository.record_event_receipt",
        "DynamoBillingRepository.save_recount",
        "DynamoBillingRepository.settle_event_receipt",
    }
)


def _writes_outside_the_api(
    modules: Iterable[tuple[str, str]], writes: Iterable[_Write], unrun: frozenset[str]
) -> tuple[_Write, ...]:
    names = {qualname.rsplit(".", 1)[-1]: qualname for qualname in unrun}
    called = sorted(
        f"{module} names {names[name]}"
        for module, text in modules
        for name in _mentions(ast.parse(text)) & names.keys()
    )
    assert called == [], called
    listed = tuple(writes)
    found = {write.site.split("::")[1] for write in listed}
    assert unrun <= found, f"no longer a write: {sorted(unrun - found)}"
    return tuple(write for write in listed if write.site.split("::")[1] not in unrun)


@functools.cache
def _api_writes() -> tuple[_Write, ...]:
    modules = [
        (path.relative_to(ROOT).as_posix(), path.read_text(encoding="utf-8"))
        for path in _api_modules()
    ]
    return _writes_outside_the_api(modules, _api_sources().writes(), WORKER_ONLY_CORE_WRITES)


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


def _required(writes: tuple[_Write, ...] | list[_Write]) -> set[tuple[str, str]]:
    return {(write.action, table) for write in writes for table in write.tables}


TELEMETRY_STREAM_ENTRY = "limnopulse_stream.__main__"
FLINK_CALLBACKS = frozenset({"open", "close", "process_element", "on_timer"})
STREAM_MODULE_MARKER = "/limnopulse_stream/"
STREAM_UNRUN_FUNCTIONS = frozenset(
    {
        "S3TelemetryArchive.archived_bodies",
        "S3TelemetryArchive.dead_letters",
        "S3TelemetryArchive.delete_dead_letter",
        "S3TelemetryArchive._keys",
        "S3TelemetryArchive._read",
    }
)
# Calls that name an attribute or a module at run time. A constant name counts as a mention.
# Anything else must be reviewed here by hand, because the walk cannot follow it.
_DYNAMIC_ATTRIBUTE_CALLS = {"getattr", "attrgetter", "methodcaller"}
_DYNAMIC_CODE = {"__import__", "import_module", "exec", "eval"}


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
def _telemetry_stream_modules() -> tuple[tuple[str, str], ...]:
    """(path, text) of every package module the worker entry imports, transitively.

    Imports inside functions count as well. A package module outside this set never runs in the
    worker process, unless it is imported dynamically, which `_dynamic_sites` rejects.
    """
    return _closure_modules(TELEMETRY_STREAM_ENTRY)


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


def _reached(
    sources: _PythonSources,
    modules: Iterable[tuple[str, str]],
    unrun: frozenset[str] = frozenset(),
) -> set[_Function]:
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
    functions = [
        function
        for candidates in sources.functions.values()
        for function in candidates
        if function.qualname not in unrun
    ]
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
            yield from (
                function
                for function in sources.functions.get(target, [])
                if function.qualname not in unrun
            )

    pending = [
        function
        for function in functions
        if function.node.decorator_list
        or (function.node.name.startswith("__") and function.node.name.endswith("__"))
        or (function.node.name in FLINK_CALLBACKS and STREAM_MODULE_MARKER in function.module)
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
def _telemetry_stream_sources() -> _PythonSources:
    return _PythonSources(list(_telemetry_stream_modules()))


@functools.cache
def _telemetry_stream_writes() -> tuple[_Write, ...]:
    sources = _telemetry_stream_sources()
    reached = _reached(sources, _telemetry_stream_modules(), STREAM_UNRUN_FUNCTIONS)
    return tuple(sources.writes(reached))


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
GO_ROLE_NAMES = tuple(
    role["name"] for role in load_roles()["roles"] if role["entrypoint"].startswith("cmd/")
)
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


AWS_IOT_PROVISIONING_ENTRY = "limnopulse_workers.aws_iot_provisioning"
BILLING_WORKER_ENTRY = "limnopulse_workers.billing"
API_ENTRY = "limnopulse_api.main"
AWS_CLIENT_SERVICES = ("cloudwatch", "dynamodb", "iot", "sqs", "s3", "kinesis")
KINESIS_RESOURCE = "kinesis/stream"
KINESIS_CONSUMER_ACTIONS = (
    "kinesis:DescribeStreamSummary",
    "kinesis:GetRecords",
    "kinesis:GetShardIterator",
    "kinesis:ListShards",
)
KINESIS_CONSUMER_JAVA_CALLS = {
    "describeStreamSummary": "kinesis:DescribeStreamSummary",
    "getRecords": "kinesis:GetRecords",
    "getShardIterator": "kinesis:GetShardIterator",
    "listShards": "kinesis:ListShards",
}
S3_ACTION_RESOURCES = {"s3:PutObject": ("s3/dead_letter_objects", ())}
DEAD_LETTER_KEY_CALL = "self._dead_letter_key(letter)"
METRICS_NAMESPACE_VALUE = "self._namespace.value"
CLOUDWATCH_ACTION_RESOURCES = {
    "cloudwatch:PutMetricData": (
        "*",
        (
            "StringEquals",
            "cloudwatch:namespace",
            tuple(namespace.value for namespace in MetricsNamespace),
        ),
    )
}
CLIENT_RECEIVERS = frozenset({"client", "_client", "self.client", "self._client"})
CLIENT_ATTRIBUTES = frozenset({"meta", "close"})
DYNAMODB_TABLE_KINDS = {"domain": "table", "audit": "audit"}
DYNAMODB_ITEM_SCANNED = frozenset({*PY_WRITE_METHODS.values(), "dynamodb:TransactWriteItems"})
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


def _annotated_fields(node: ast.ClassDef) -> tuple[str, ...]:
    return tuple(
        item.target.id
        for item in node.body
        if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name)
    )


def _setting_fields(path: Path, name: str) -> frozenset[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    (settings,) = [
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == name
    ]
    return frozenset(_annotated_fields(settings))


@functools.cache
def _worker_setting_fields() -> frozenset[str]:
    return _setting_fields(WORKERS_PACKAGE / "settings.py", "WorkerSettings")


@functools.cache
def _api_setting_fields() -> frozenset[str]:
    return _setting_fields(API_SETTINGS, "Settings")


def _is_dataclass(node: ast.ClassDef) -> bool:
    return any(
        _name_of(found.func if isinstance(found, ast.Call) else found) == "dataclass"
        for found in node.decorator_list
    )


def _dataclass_fields(modules: Iterable[tuple[str, str]]) -> dict[str, tuple[str, ...]]:
    return {
        node.name: _annotated_fields(node)
        for _, text in modules
        for node in ast.parse(text).body
        if isinstance(node, ast.ClassDef) and _is_dataclass(node)
    }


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
        if STREAM_MODULE_MARKER in module:
            continue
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


def _record_values(
    sources: _PythonSources,
    owner: str,
    fields: tuple[str, ...],
    name: str,
    depth: int,
    resolve: Callable[[ast.expr, _Scope, int], set[str]],
) -> set[str]:
    constructions = sources.calls.get(owner, [])
    assert constructions, f"nothing constructs {owner}"
    found: set[str] = set()
    for call, caller in constructions:
        assert not any(isinstance(argument, ast.Starred) for argument in call.args)
        bound: dict[str | None, ast.expr] = dict(zip(fields, call.args, strict=False))
        bound.update((keyword.arg, keyword.value) for keyword in call.keywords)
        assert name in bound, f"{ast.unparse(call)} leaves {name} unbound"
        found |= resolve(bound[name], _Scope(caller), depth + 1)
    return found


def _queue_grants(
    sources: _PythonSources,
    call: ast.Call,
    scope: _Scope,
    action: str,
    where: str,
    settings: frozenset[str],
    records: Mapping[str, tuple[str, ...]],
) -> set[Grant]:
    urls = [keyword.value for keyword in call.keywords if keyword.arg == "QueueUrl"]
    assert len(urls) == 1, f"{where}: the queue is not a QueueUrl keyword"
    found = _queue_settings(sources, urls[0], scope, settings=settings, records=records)
    return {(action, f"{SETTING_RESOURCE}{setting}", ()) for setting in found}


def _api_queue_required(modules: tuple[tuple[str, str], ...]) -> set[Grant]:
    sources = _PythonSources(list(modules))
    records = _dataclass_fields(modules)
    roots: list[tuple[str, _Function | None, ast.AST]] = [
        (module, None, ast.parse(text)) for module, text in modules
    ]
    roots += [
        (function.module, function, function.node)
        for functions in sources.functions.values()
        for function in functions
    ]
    required: set[Grant] = set()
    for module, function, root in roots:
        nodes = list(_body_nodes(root))
        calls = {
            id(position): node
            for node in nodes
            if isinstance(node, ast.Call)
            for position in (node.func, *node.args)
        }
        for node in nodes:
            if (
                isinstance(node, ast.Call)
                and ast.unparse(node.func) == "getattr"
                and len(node.args) >= 2
                and isinstance(name := node.args[1], ast.Constant)
            ):
                assert not any(
                    action.startswith("sqs:")
                    for action in _client_operations().get(str(name.value), frozenset())
                ), f"{module}: a queue call that the scan cannot see"
            if not isinstance(node, ast.Attribute):
                continue
            on_a_client = ast.unparse(node.value) in CLIENT_RECEIVERS
            sends = id(node) in calls and any(
                keyword.arg == "QueueUrl" for keyword in calls[id(node)].keywords
            )
            if not on_a_client and not sends and node.attr in sources.functions:
                continue
            for action in _client_operations().get(node.attr, frozenset()):
                if not action.startswith("sqs:"):
                    continue
                where = f"{module}::{function.qualname if function else '<module>'} {action}"
                assert function is not None and id(node) in calls and on_a_client, (
                    f"{where}: a queue call that the scan cannot see"
                )
                required |= _queue_grants(
                    sources,
                    calls[id(node)],
                    _Scope(function),
                    action,
                    where,
                    _api_setting_fields(),
                    records,
                )
    return required


def _queue_settings(
    sources: _PythonSources,
    expr: ast.expr,
    scope: _Scope,
    depth: int = 0,
    *,
    settings: frozenset[str],
    records: Mapping[str, tuple[str, ...]],
) -> set[str]:
    sources._guard(expr, depth)
    resolve = functools.partial(_queue_settings, sources, settings=settings, records=records)
    if isinstance(expr, ast.Call) and ast.unparse(expr).endswith(".strip()"):
        assert isinstance(expr.func, ast.Attribute)
        return resolve(expr.func.value, scope, depth + 1)
    if isinstance(expr, ast.Attribute) and ast.unparse(expr.value) == "self" and scope.function:
        return _constructed(sources, scope.function, expr.attr, depth, resolve)
    if (
        isinstance(expr, ast.Attribute)
        and expr.attr in settings
        and expr.attr.endswith("_queue_url")
    ):
        return {expr.attr.upper()}
    if isinstance(expr, ast.Attribute):
        owners = [name for name, fields in records.items() if expr.attr in fields]
        if len(owners) == 1:
            return _record_values(sources, owners[0], records[owners[0]], expr.attr, depth, resolve)
    if isinstance(expr, ast.Name):
        return sources._name(expr.id, scope, depth, resolve)
    raise AssertionError(f"cannot resolve the queue {ast.unparse(expr)}")


def _python_principal_required(
    modules: tuple[tuple[str, str], ...], unrun: frozenset[str] = frozenset()
) -> set[Grant]:
    sources = _PythonSources(list(modules))
    reached = _reached(sources, modules, unrun)
    required: set[Grant] = {
        (write.action, DYNAMODB_TABLE_KINDS[table], ())
        for write in sources.writes(reached)
        for table in write.tables
    }
    for function, node, call, action in _client_references(sources, reached, modules):
        scope = _Scope(function)
        where = f"{function.module}::{function.qualname} {action}"
        if action.startswith("iot:"):
            assert action in IOT_ACTION_RESOURCES, f"{where}: no resource model"
            required.add((action, *IOT_ACTION_RESOURCES[action]))
        elif action.startswith("cloudwatch:"):
            assert action in CLOUDWATCH_ACTION_RESOURCES, f"{where}: no resource model"
            named = [keyword.value for keyword in call.keywords if keyword.arg == "Namespace"]
            assert len(named) == 1 and ast.unparse(named[0]) == METRICS_NAMESPACE_VALUE, (
                f"{where}: the namespace is not the one of the setting"
            )
            required.add((action, *CLOUDWATCH_ACTION_RESOURCES[action]))
        elif action.startswith("s3:"):
            assert action in S3_ACTION_RESOURCES, f"{where}: no resource model"
            keys = [keyword.value for keyword in call.keywords if keyword.arg == "Key"]
            assert len(keys) == 1 and ast.unparse(keys[0]) == DEAD_LETTER_KEY_CALL, (
                f"{where}: the object key is not a dead letter key"
            )
            required.add((action, *S3_ACTION_RESOURCES[action]))
        elif action.startswith("kinesis:"):
            raise AssertionError(f"{where}: a Kinesis client call outside the stream source")
        elif action.startswith("sqs:"):
            required |= _queue_grants(
                sources, call, scope, action, where, _worker_setting_fields(), {}
            )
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
def _telemetry_stream_required() -> frozenset[Grant]:
    consumer = {(action, KINESIS_RESOURCE, ()) for action in KINESIS_CONSUMER_ACTIONS}
    scanned = _python_principal_required(_telemetry_stream_modules(), STREAM_UNRUN_FUNCTIONS)
    return frozenset(scanned | consumer)


@functools.cache
def _aws_iot_provisioning_required() -> frozenset[Grant]:
    return frozenset(_python_principal_required(_closure_modules(AWS_IOT_PROVISIONING_ENTRY)))


@functools.cache
def _billing_worker_required() -> frozenset[Grant]:
    return frozenset(_python_principal_required(_closure_modules(BILLING_WORKER_ENTRY)))


def _write_entries(writes: Iterable[_Write]) -> list[dict[str, object]]:
    entries = {
        (
            re.sub(r":\d+$", "", write.site),
            write.operation,
            write.action,
            tuple(sorted(write.tables)),
            write.standalone,
        )
        for write in writes
    }
    return [
        {
            "site": site,
            "operation": operation,
            "action": action,
            "tables": list(tables),
            "standalone": standalone,
        }
        for site, operation, action, tables, standalone in sorted(entries)
    ]


def _grant_entry(grant: Grant) -> tuple[str, str, list[object]]:
    action, resource, condition = grant
    if not condition:
        return action, resource, []
    test, variable, values = condition
    return action, resource, [test, variable, list(values)]


def _grant_entries(grants: Iterable[Grant]) -> list[list[object]]:
    return [
        list(entry)
        for entry in sorted(
            (_grant_entry(grant) for grant in grants), key=lambda entry: json.dumps(entry)
        )
    ]


def contract() -> dict[str, object]:
    return {
        "dynamodb_writes": {
            "api": _write_entries(_api_writes()),
            "workers": _write_entries(_go_writes()),
            "telemetry_stream": _write_entries(_telemetry_stream_writes()),
        },
        "go_roles": {
            name: {
                "operations": sorted(role.operations),
                "queries": sorted(role.queries),
                "env_keys": sorted(role.env_keys),
            }
            for name in GO_ROLE_NAMES
            for role in (_go_role(name),)
        },
        "api": _grant_entries(_api_queue_required(_closure_modules(API_ENTRY))),
        "aws_iot_provisioning": _grant_entries(_aws_iot_provisioning_required()),
        "billing_worker": _grant_entries(_billing_worker_required()),
        "telemetry_stream": _grant_entries(_telemetry_stream_required()),
    }
