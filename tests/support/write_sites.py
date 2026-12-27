import ast
import re
from collections.abc import Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW_WRITES = frozenset(
    {
        "transact_write_items",
        "put_item",
        "update_item",
        "delete_item",
        "batch_write_item",
        "batch_writer",
        "execute_statement",
        "execute_transaction",
        "batch_execute_statement",
        "transact_write",
        "transact_write_sync",
        "put_item_sync",
        "update_item_sync",
        "delete_item_sync",
    }
)
GO_WRITE = re.compile(
    r"\.(?:TransactWriteItems|PutItem|UpdateItem|DeleteItem|BatchWriteItem|ExecuteStatement"
    r"|ExecuteTransaction|BatchExecuteStatement)\("
)


def _functions(node: ast.AST, scope: tuple[str, ...]) -> Iterator[tuple[tuple[str, ...], ast.AST]]:
    for child in ast.iter_child_nodes(node):
        inner = scope
        if isinstance(child, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            inner = (*scope, child.name)
        yield inner, child
        yield from _functions(child, inner)


def python_write_sites(root: Path, *folders: str) -> set[str]:
    sites = set()
    for folder in folders:
        for path in sorted((root / folder).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for scope, node in _functions(tree, ()):
                name = node.attr if isinstance(node, ast.Attribute) else None
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    name = node.value
                if name in RAW_WRITES:
                    sites.add(f"{path.relative_to(root)}::{'.'.join(scope)}")
    return sites


def go_write_files(root: Path, *folders: str) -> set[str]:
    return {
        str(path.relative_to(root))
        for folder in folders
        for path in sorted((root / folder).rglob("*.go"))
        if not path.name.endswith("_test.go") and GO_WRITE.search(path.read_text(encoding="utf-8"))
    }
