import ast
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ROOT / "packages"
DYNAMIC_IMPORT_FUNCTIONS = frozenset({"import_module", "__import__"})
CURRENT_PACKAGE_NAMES = frozenset({"__package__", "__name__"})


@dataclass(frozen=True)
class Import:
    importer: str
    target: str | None
    line: int
    type_checking_only: bool


def package_sources() -> dict[str, Path]:
    return {source.name: source for source in sorted(PACKAGES.glob("*/src/limnopulse_*"))}


def modules_in(source: Path) -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for path in sorted(source.rglob("*.py")):
        parts = path.relative_to(source).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        if parts:
            modules[".".join((source.name, *parts))] = path
    return modules


def _package_of(module: str, path: Path) -> list[str]:
    parts = module.split(".")
    return parts if path.name == "__init__.py" else parts[:-1]


def _resolve_relative(package: list[str], level: int, name: str | None) -> str:
    base = package[: len(package) - level + 1]
    return ".".join([*base, name] if name else base)


def _guards_type_checking(test: ast.expr) -> bool:
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    return isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"


def _nodes(node: ast.AST, guarded: bool) -> Iterator[tuple[ast.AST, bool]]:
    yield node, guarded
    if isinstance(node, ast.If) and _guards_type_checking(node.test):
        for child in node.body:
            yield from _nodes(child, True)
        for child in node.orelse:
            yield from _nodes(child, guarded)
        return
    for child in ast.iter_child_nodes(node):
        yield from _nodes(child, guarded)


def _called_name(call: ast.Call) -> str:
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return ""


def _literal(node: ast.expr | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _dynamic_anchor(call: ast.Call, package: list[str]) -> list[str] | None:
    anchor = call.args[1] if len(call.args) > 1 else None
    for keyword in call.keywords:
        if keyword.arg == "package":
            anchor = keyword.value
    if isinstance(anchor, ast.Name) and anchor.id in CURRENT_PACKAGE_NAMES:
        return package
    named = _literal(anchor)
    return named.split(".") if named else None


def _dynamic_targets(call: ast.Call, package: list[str]) -> Iterator[str | None]:
    name = _literal(call.args[0]) if call.args else None
    if name is None:
        yield None
    elif _called_name(call) == "import_module" and name.startswith("."):
        anchor = _dynamic_anchor(call, package)
        stripped = name.lstrip(".")
        level = len(name) - len(stripped)
        yield _resolve_relative(anchor, level, stripped or None) if anchor else None
    else:
        yield name


def _targets(node: ast.AST, package: list[str]) -> Iterator[str | None]:
    if isinstance(node, ast.Import):
        yield from (alias.name for alias in node.names)
    elif isinstance(node, ast.ImportFrom):
        if node.level:
            target = _resolve_relative(package, node.level, node.module)
        else:
            target = node.module or ""
        yield target
        yield from (f"{target}.{alias.name}" for alias in node.names)
    elif isinstance(node, ast.Call) and _called_name(node) in DYNAMIC_IMPORT_FUNCTIONS:
        yield from _dynamic_targets(node, package)


def imports_of(module: str, path: Path) -> Iterator[Import]:
    package = _package_of(module, path)
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node, type_checking_only in _nodes(tree, False):
        for target in _targets(node, package):
            yield Import(module, target, getattr(node, "lineno", 0), type_checking_only)


def imported_modules(module: str, path: Path) -> Iterator[str]:
    for found in imports_of(module, path):
        if found.target is not None:
            yield found.target


def package_imports(source: Path) -> list[Import]:
    return [
        found for module, path in modules_in(source).items() for found in imports_of(module, path)
    ]
