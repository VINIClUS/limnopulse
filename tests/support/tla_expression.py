import operator
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass

type Value = int | str | frozenset[Value] | dict[str, Value]
type Scope = Mapping[str, Value]
type Expression = Callable[[Scope], Value]

_TOKEN = re.compile(
    r'\s*(?P<token>"[^"]*"|\d+|\\in\b|\\notin\b|\\E\b|\\A\b|[A-Za-z_]\w*'
    r"|\|->|==|=>|/\\|\\/|>=|<=|\\|[#=<>+\-~()\[\]{},.!:@])"
)
_HEADER = re.compile(r"^(\w+)(?:\(([^)]*)\))? ==", flags=re.MULTILINE)
_BOUNDARY = re.compile(r"-{4}|={4}|\\\*|\(\*|(?:VARIABLES?|CONSTANTS?|EXTENDS|ASSUME|RECURSIVE)\b")
_NAME = re.compile(r"[A-Za-z_]\w*\Z")
_COMPARISONS: dict[str, Callable[[Value, Value], bool]] = {
    "=": operator.eq,
    "#": operator.ne,
    ">": lambda left, right: _integer(left) > _integer(right),
    ">=": lambda left, right: _integer(left) >= _integer(right),
    "<": lambda left, right: _integer(left) < _integer(right),
    "<=": lambda left, right: _integer(left) <= _integer(right),
    "\\in": lambda left, right: left in _set(right),
    "\\notin": lambda left, right: left not in _set(right),
}


def _integer(value: Value) -> int:
    assert isinstance(value, int), value
    return value


def _set(value: Value) -> frozenset[Value]:
    assert isinstance(value, frozenset), value
    return value


def _record(value: Value) -> dict[str, Value]:
    assert isinstance(value, dict), value
    return value


def _boolean(value: Value) -> bool:
    assert isinstance(value, bool), value
    return value


@dataclass(frozen=True)
class _Token:
    text: str
    column: int


@dataclass(frozen=True)
class _Definition:
    parameters: tuple[str, ...]
    body: Expression


def _tokens(block: str) -> list[_Token]:
    tokens: list[_Token] = []
    for line in block.split("\n"):
        position = 0
        while line[position:].strip():
            found = _TOKEN.match(line, position)
            assert found is not None, line
            tokens.append(_Token(found.group("token"), found.start("token")))
            position = found.end()
    return tokens


class _Parser:
    def __init__(self, module: "TlaModule", tokens: list[_Token]) -> None:
        self._module = module
        self._tokens = tokens
        self._position = 0
        self._margin = -1

    def complete(self) -> Expression:
        expression = self._expression()
        assert self._position == len(self._tokens), self._tokens[self._position :]
        return expression

    def _peek(self, offset: int = 0) -> str | None:
        index = self._position + offset
        if index >= len(self._tokens) or self._tokens[index].column <= self._margin:
            return None
        return self._tokens[index].text

    def _take(self, expected: str | None = None) -> str:
        text = self._peek()
        assert text is not None and expected in (None, text), (expected, text)
        self._position += 1
        return text

    def _expression(self) -> Expression:
        left = self._junction()
        if self._peek() != "=>":
            return left
        self._take()
        right = self._expression()
        return lambda scope: not _boolean(left(scope)) or _boolean(right(scope))

    def _junction(self) -> Expression:
        operands = [self._negation()]
        symbol = self._peek()
        if symbol not in ("/\\", "\\/"):
            return operands[0]
        while self._peek() == symbol:
            self._take()
            operands.append(self._negation())
        assert self._peek() not in ("/\\", "\\/"), "mixed junctions need parentheses"
        return self._joined(symbol, operands)

    def _joined(self, symbol: str, operands: list[Expression]) -> Expression:
        combine = all if symbol == "/\\" else any
        return lambda scope: combine(_boolean(operand(scope)) for operand in operands)

    def _bulleted(self) -> Expression:
        bullet = self._tokens[self._position]
        outer = self._margin
        items: list[Expression] = []
        while self._peek() == bullet.text and self._tokens[self._position].column == bullet.column:
            self._take()
            self._margin = bullet.column
            items.append(self._expression())
            self._margin = outer
        return self._joined(bullet.text, items)

    def _negation(self) -> Expression:
        if self._peek() != "~":
            return self._comparison()
        self._take()
        operand = self._negation()
        return lambda scope: not _boolean(operand(scope))

    def _comparison(self) -> Expression:
        left = self._difference()
        symbol = self._peek()
        if symbol is None or symbol not in _COMPARISONS:
            return left
        self._take()
        compare = _COMPARISONS[symbol]
        right = self._difference()
        return lambda scope: compare(left(scope), right(scope))

    def _difference(self) -> Expression:
        left = self._sum()
        while self._peek() == "\\":
            self._take()
            left = self._minus_set(left, self._sum())
        return left

    def _minus_set(self, left: Expression, right: Expression) -> Expression:
        return lambda scope: _set(left(scope)) - _set(right(scope))

    def _sum(self) -> Expression:
        left = self._selection()
        while self._peek() in ("+", "-"):
            sign = 1 if self._take() == "+" else -1
            left = self._added(left, sign, self._selection())
        return left

    def _added(self, left: Expression, sign: int, right: Expression) -> Expression:
        return lambda scope: _integer(left(scope)) + sign * _integer(right(scope))

    def _selection(self) -> Expression:
        value = self._primary()
        while self._peek() == ".":
            self._take()
            value = self._field(value, self._take())
        return value

    def _field(self, record: Expression, name: str) -> Expression:
        return lambda scope: _record(record(scope))[name]

    def _primary(self) -> Expression:
        if self._peek() in ("/\\", "\\/"):
            return self._bulleted()
        text = self._take()
        if text.startswith('"'):
            return self._literal(text[1:-1])
        if text.isdigit():
            return self._literal(int(text))
        if text in ("TRUE", "FALSE"):
            return self._literal(text == "TRUE")
        if text == "(":
            inner = self._expression()
            self._take(")")
            return inner
        if text == "{":
            return self._set_literal()
        if text == "[":
            return self._record_literal()
        if text == "IF":
            return self._conditional()
        if text == "LET":
            return self._let()
        if text in ("\\E", "\\A"):
            return self._quantified(any if text == "\\E" else all)
        if text == "@":
            return lambda scope: scope["@"]
        assert _NAME.match(text), text
        return self._reference(text)

    def _literal(self, value: Value) -> Expression:
        return lambda scope: value

    def _list(self, closing: str) -> list[Expression]:
        items: list[Expression] = []
        while self._peek() != closing:
            items.append(self._expression())
            if self._peek() == ",":
                self._take()
        self._take(closing)
        return items

    def _set_literal(self) -> Expression:
        items = self._list("}")
        return lambda scope: frozenset(item(scope) for item in items)

    def _record_literal(self) -> Expression:
        if self._peek(1) == "|->":
            fields: list[tuple[str, Expression]] = []
            while self._peek() != "]":
                name = self._take()
                self._take("|->")
                fields.append((name, self._expression()))
                if self._peek() == ",":
                    self._take()
            self._take("]")
            return lambda scope: {name: value(scope) for name, value in fields}
        original = self._expression()
        self._take("EXCEPT")
        changes: list[tuple[str, Expression]] = []
        while self._peek() != "]":
            self._take("!")
            self._take(".")
            name = self._take()
            self._take("=")
            changes.append((name, self._expression()))
            if self._peek() == ",":
                self._take()
        self._take("]")

        def changed(scope: Scope) -> Value:
            record = dict(_record(original(scope)))
            for name, value in changes:
                record[name] = value({**scope, "@": record[name]})
            return record

        return changed

    def _conditional(self) -> Expression:
        condition = self._expression()
        self._take("THEN")
        then = self._expression()
        self._take("ELSE")
        otherwise = self._expression()
        return lambda scope: then(scope) if _boolean(condition(scope)) else otherwise(scope)

    def _let(self) -> Expression:
        bindings: list[tuple[str, Expression]] = []
        while self._peek() != "IN":
            name = self._take()
            self._take("==")
            bindings.append((name, self._expression()))
        self._take("IN")
        body = self._expression()

        def bound(scope: Scope) -> Value:
            inner = dict(scope)
            for name, value in bindings:
                inner[name] = value(inner)
            return body(inner)

        return bound

    def _quantified(self, combine: Callable[..., bool]) -> Expression:
        name = self._take()
        self._take("\\in")
        domain = self._expression()
        self._take(":")
        body = self._expression()
        return lambda scope: combine(
            _boolean(body({**scope, name: member})) for member in _set(domain(scope))
        )

    def _reference(self, name: str) -> Expression:
        arguments: list[Expression] = []
        if self._peek() == "(":
            self._take()
            arguments = self._list(")")

        def resolved(scope: Scope) -> Value:
            if not arguments and name in scope:
                return scope[name]
            return self._module.value(name, *[argument(scope) for argument in arguments])

        return resolved


class TlaModule:
    def __init__(self, text: str, constants: Mapping[str, str]) -> None:
        self._constants: dict[str, Value] = {
            name: value == "TRUE" if value in ("TRUE", "FALSE") else int(value)
            for name, value in constants.items()
            if value in ("TRUE", "FALSE") or value.isdigit()
        }
        headers = list(_HEADER.finditer(text))
        defined = text[headers[0].start() :] if headers else ""
        for line in defined.split("\n"):
            if line[:1].strip() and not (_HEADER.match(line) or _BOUNDARY.match(line)):
                raise ValueError(f"unrecognised line at column 0 after a definition: {line!r}")
        self._sources: dict[str, tuple[tuple[str, ...], str]] = {}
        for header in headers:
            end = re.compile(r"\n(?=\S)").search(text, header.end())
            body = text[header.end() : len(text) if end is None else end.start()]
            parameters = tuple(
                part.strip() for part in (header.group(2) or "").split(",") if part.strip()
            )
            self._sources[header.group(1)] = (parameters, " " * len(header.group(0)) + body)
        self._definitions: dict[str, _Definition] = {}

    def value(self, name: str, *arguments: Value) -> Value:
        if name in self._constants:
            return self._constants[name]
        definition = self._definition(name)
        return definition.body(dict(zip(definition.parameters, arguments, strict=True)))

    def _definition(self, name: str) -> _Definition:
        if name not in self._definitions:
            parameters, source = self._sources[name]
            body = _Parser(self, _tokens(source)).complete()
            self._definitions[name] = _Definition(parameters, body)
        return self._definitions[name]
