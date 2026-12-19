import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DYNAMODB_IMPORT_PATH = "github.com/aws/aws-sdk-go-v2/service/dynamodb"
DYNAMODB_IMPORT_MARKER = "__DYNAMODB_IMPORT__"
GO_SCAN_PAGINATOR_CALL = re.compile(r"\bNewScanPaginator\s*\(")
GO_PAGINATOR_DECLARATION_PREFIX = re.compile(
    r"\bfunc(?:\s*\([^)]*\))?\s*$"
)
GO_TOKEN = re.compile(
    r"(?P<line_comment>//[^\n]*)"
    r"|(?P<block_comment>/\*.*?\*/)"
    r"|(?P<raw_string>`[^`]*`)"
    r'|(?P<string>"(?:\\.|[^"\\])*")'
    r"|(?P<rune>'(?:\\.|[^'\\])*')",
    re.DOTALL,
)
GO_IMPORT_BLOCK = re.compile(r"\bimport\s*\((?P<body>.*?)\)", re.DOTALL)
GO_DYNAMODB_IMPORT_SPEC = re.compile(
    rf"^\s*(?:(?P<alias>\.|[A-Za-z_][A-Za-z0-9_]*)\s+)?"
    rf"{DYNAMODB_IMPORT_MARKER}\s*$",
    re.MULTILINE,
)
GO_DYNAMODB_SINGLE_IMPORT = re.compile(
    rf"^\s*import\s+(?:(?P<alias>\.|[A-Za-z_][A-Za-z0-9_]*)\s+)?"
    rf"{DYNAMODB_IMPORT_MARKER}\s*$",
    re.MULTILINE,
)


def _is_scan_paginator_call(node: ast.Call) -> bool:
    if not isinstance(node.func, ast.Attribute) or node.func.attr != "get_paginator":
        return False
    positional_name = node.args[0] if node.args else None
    keyword_name = next(
        (
            keyword.value
            for keyword in node.keywords
            if keyword.arg == "operation_name"
        ),
        None,
    )
    return any(
        isinstance(value, ast.Constant) and value.value == "scan"
        for value in (positional_name, keyword_name)
    )


def _hidden(root: Path, path: Path) -> bool:
    return any(part.startswith(".") for part in path.relative_to(root).parts)


def python_offenders(root: Path) -> list[str]:
    offenders: list[str] = []
    for path in root.rglob("*.py"):
        if _hidden(root, path):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        scan_aliases: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, ast.AnnAssign):
                targets = (node.target,)
            else:
                continue
            if not isinstance(node.value, ast.Attribute) or node.value.attr != "scan":
                continue
            scan_aliases.update(
                target.id for target in targets if isinstance(target, ast.Name)
            )
        if any(
            isinstance(node, ast.Call)
            and (
                (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "scan"
                )
                or (
                    isinstance(node.func, ast.Name)
                    and node.func.id in scan_aliases
                )
                or _is_scan_paginator_call(node)
            )
            for node in ast.walk(tree)
        ):
            offenders.append(str(path.relative_to(ROOT)))
    return offenders


def _blank_go_token(value: str) -> str:
    return "".join("\n" if char == "\n" else " " for char in value)


def _go_import_structure(source: str) -> str:
    return GO_TOKEN.sub(
        lambda match: (
            DYNAMODB_IMPORT_MARKER
            if match.lastgroup in {"string", "raw_string"}
            and match.group()[1:-1] == DYNAMODB_IMPORT_PATH
            else _blank_go_token(match.group())
        ),
        source,
    )


def _dynamodb_import_aliases(source: str) -> set[str]:
    aliases: set[str] = set()

    def add_alias(match: re.Match[str]) -> None:
        alias = match.group("alias") or "dynamodb"
        if alias != "_":
            aliases.add(alias)

    for match in GO_DYNAMODB_SINGLE_IMPORT.finditer(source):
        add_alias(match)
    for block in GO_IMPORT_BLOCK.finditer(source):
        for match in GO_DYNAMODB_IMPORT_SPEC.finditer(block.group("body")):
            add_alias(match)
    return aliases


def _dynamodb_client_names(code: str, aliases: set[str]) -> set[str]:
    client_types = [
        rf"{re.escape(alias)}\s*\.\s*Client"
        for alias in aliases
        if alias != "."
    ]
    if "." in aliases:
        client_types.append(r"Client")
    if not client_types:
        return set()

    type_pattern = re.compile(
        rf"\b(?P<name>[A-Za-z_]\w*)\s+(?:\*\s*)?(?:{'|'.join(client_types)})\b"
    )
    names = {match.group("name") for match in type_pattern.finditer(code)}
    for alias in aliases - {"."}:
        names.update(
            match.group("name")
            for match in re.finditer(
                rf"\b(?P<name>[A-Za-z_]\w*)\s*:=\s*"
                rf"{re.escape(alias)}\s*\.\s*NewFromConfig\s*\(",
                code,
            )
        )
    if "." in aliases:
        names.update(
            match.group("name")
            for match in re.finditer(
                r"\b(?P<name>[A-Za-z_]\w*)\s*:=\s*NewFromConfig\s*\(",
                code,
            )
        )
    return names


def _has_unqualified_scan_paginator_call(code: str) -> bool:
    for match in GO_SCAN_PAGINATOR_CALL.finditer(code):
        prefix = code[: match.start()]
        if re.search(r"\.\s*$", prefix):
            continue
        if GO_PAGINATOR_DECLARATION_PREFIX.search(prefix):
            continue
        return True
    return False


def _has_go_scan_call(source: str) -> bool:
    aliases = _dynamodb_import_aliases(_go_import_structure(source))
    code = GO_TOKEN.sub(lambda match: _blank_go_token(match.group()), source)
    client_names = _dynamodb_client_names(code, aliases)
    client_scan_call = any(
        re.search(rf"\b{re.escape(name)}\s*\.\s*Scan\b", code)
        for name in client_names
    )
    qualified_paginator_call = any(
        re.search(rf"\b{re.escape(alias)}\s*\.\s*NewScanPaginator\s*\(", code)
        for alias in aliases - {"."}
    )
    return (
        client_scan_call
        or (
            "." in aliases
            and _has_unqualified_scan_paginator_call(code)
        )
        or qualified_paginator_call
    )


def go_offenders(root: Path) -> list[str]:
    return [
        str(path.relative_to(ROOT))
        for path in root.rglob("*.go")
        if not path.name.endswith("_test.go")
        and _has_go_scan_call(path.read_text(encoding="utf-8"))
    ]


def test_python_offenders_detect_only_scan_attribute_calls(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    root.mkdir()
    (root / "offender.py").write_text("client . scan ({} )\n", encoding="utf-8")
    (root / "allowed.py").write_text("scan()\nclient.Scan()\n", encoding="utf-8")

    assert python_offenders(root) == ["src/offender.py"]


def test_python_offenders_skip_hidden_directories_such_as_a_local_venv(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    site = root / "stream" / ".venv" / "lib"
    site.mkdir(parents=True)
    (site / "vendored.py").write_text("client.scan()\n", encoding="utf-8")
    (root / "offender.py").write_text("client.scan()\n", encoding="utf-8")

    assert python_offenders(root) == ["src/offender.py"]


def test_python_offenders_detect_scan_method_values(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    root.mkdir()
    (root / "offender.py").write_text(
        "scan = client.scan\nscan({})\n",
        encoding="utf-8",
    )

    assert python_offenders(root) == ["src/offender.py"]


def test_python_offenders_detect_annotated_scan_method_values(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    root.mkdir()
    (root / "offender.py").write_text(
        "scan: Callable = client.scan\nscan({})\n",
        encoding="utf-8",
    )

    assert python_offenders(root) == ["src/offender.py"]


def test_python_offenders_detect_scan_paginator_calls(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    root.mkdir()
    (root / "offender.py").write_text(
        'client.get_paginator("scan").paginate()\n',
        encoding="utf-8",
    )
    (root / "allowed.py").write_text(
        'client.get_paginator("query").paginate()\n',
        encoding="utf-8",
    )

    assert python_offenders(root) == ["src/offender.py"]


def test_python_offenders_detect_keyword_scan_paginator_calls(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "src"
    root.mkdir()
    (root / "offender.py").write_text(
        'client.get_paginator(operation_name="scan").paginate()\n',
        encoding="utf-8",
    )

    assert python_offenders(root) == ["src/offender.py"]


def test_go_offenders_detect_scan_calls_but_exclude_test_files(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "func f(client *dynamodb.Client) { client . Scan (nil) }\n"
    )
    (root / "store.go").write_text(source, encoding="utf-8")
    (root / "store_test.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == ["internal/store.go"]


def test_go_offenders_ignore_non_dynamodb_scan_methods(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import "database/sql"\n'
        "func f(rows *sql.Rows) { rows.Scan(nil) }\n"
    )
    (root / "store.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == []


def test_go_offenders_detect_scan_method_values(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "func f(client *dynamodb.Client) { scan := client.Scan; scan(nil) }\n"
    )
    (root / "store.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == ["internal/store.go"]


def test_go_offenders_detect_scan_paginator_but_exclude_test_files(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "func f(client *dynamodb.Client) { dynamodb.NewScanPaginator(client, nil) }\n"
    )
    (root / "store.go").write_text(source, encoding="utf-8")
    (root / "store_test.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == ["internal/store.go"]


def test_go_offenders_detect_scan_paginator_import_alias_without_comments(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        "import (\n"
        '    ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        ")\n"
        "func f(client *ddb.Client) { ddb.NewScanPaginator(client, nil) }\n"
    )
    allowed = (
        "package store\n"
        "import (\n"
        '    ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        ")\n"
        "// ddb.NewScanPaginator(client, nil)\n"
        "/* ddb.NewScanPaginator(client, nil) */\n"
        'var example = "ddb.NewScanPaginator(client, nil)"\n'
    )
    (root / "store.go").write_text(source, encoding="utf-8")
    (root / "allowed.go").write_text(allowed, encoding="utf-8")
    (root / "store_test.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == ["internal/store.go"]


def test_go_offenders_detect_scan_paginator_dot_import(tmp_path, monkeypatch) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import . "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "func f(client *Client) { NewScanPaginator(client, nil) }\n"
    )
    (root / "store.go").write_text(source, encoding="utf-8")
    (root / "store_test.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == ["internal/store.go"]


def test_go_offenders_ignore_local_paginator_method_with_dot_import(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import . "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "var _ Client\n"
        "type local struct{}\n"
        "func (local) NewScanPaginator() {}\n"
    )
    (root / "allowed.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == []


def test_go_offenders_ignore_other_package_paginator_selectors_with_dot_import(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        "import (\n"
        '    . "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        '    other "example.com/other"\n'
        ")\n"
        "var _ Client\n"
        "func f() {\n"
        "    other . NewScanPaginator(nil, nil)\n"
        "    other./* qualifier */NewScanPaginator(nil, nil)\n"
        "}\n"
    )
    (root / "allowed.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == []


def test_go_offenders_ignore_dynamodb_import_fabricated_by_raw_string(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setitem(globals(), "ROOT", tmp_path)
    root = tmp_path / "internal"
    root.mkdir()
    source = (
        "package store\n"
        'import ddb "example.com/not-dynamodb"\n'
        "var example = `\n"
        'import ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"\n'
        "`\n"
        "func f() { ddb.NewScanPaginator(nil, nil) }\n"
    )
    (root / "allowed.go").write_text(source, encoding="utf-8")

    assert go_offenders(root) == []


def test_no_dynamodb_scan_in_application_code() -> None:
    for root, pattern in (
        (ROOT / "packages", "*.py"),
        (ROOT / "scripts", "*.py"),
        (ROOT / "cmd", "*.go"),
        (ROOT / "internal", "*.go"),
    ):
        assert any(root.rglob(pattern)), root
    offenders = (
        python_offenders(ROOT / "packages")
        + python_offenders(ROOT / "scripts")
        + go_offenders(ROOT / "cmd")
        + go_offenders(ROOT / "internal")
    )
    assert offenders == []
