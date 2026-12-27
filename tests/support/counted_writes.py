import re
from collections.abc import Mapping, Sequence
from typing import Any

from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

from limnopulse_core.adapters.dynamodb_billing import COUNTED_ROWS
from limnopulse_core.adapters.dynamodb_quota import counted_dimension

USAGE_PREFIX = "USAGE#"
PREDICATE_ATTRIBUTES = frozenset({"status", "enabled", "provider_key"})
PREFIXES = tuple(prefix for prefix, _ in COUNTED_ROWS.values())

_DESERIALIZER = TypeDeserializer()
_SERIALIZER = TypeSerializer()


def plain(item: Mapping[str, Any]) -> dict[str, Any]:
    return {name: _DESERIALIZER.deserialize(value) for name, value in item.items()}


def encoded(item: Mapping[str, Any]) -> dict[str, Any]:
    return {name: _SERIALIZER.serialize(value) for name, value in item.items()}


def action_key(action: Mapping[str, Any]) -> tuple[str, str]:
    ((_, request),) = action.items()
    key = plain({name: (request.get("Key") or request["Item"])[name] for name in ("PK", "SK")})
    return key["PK"], key["SK"]


def is_usage(action: Mapping[str, Any]) -> bool:
    return action_key(action)[1].startswith(USAGE_PREFIX)


def split_usage(actions: Sequence[Any]) -> tuple[list[Any], dict[str, int]]:
    host = [action for action in actions if not is_usage(action)]
    assert actions[: len(host)] == host, "the counter actions come after the others"
    return host, {
        action_key(action)[1].removeprefix(USAGE_PREFIX): _net(action)
        for action in actions[len(host) :]
    }


def _net(action: Mapping[str, Any]) -> int:
    if "Put" in action:
        return 0
    return int(plain(action["Update"]["ExpressionAttributeValues"])[":net"])


def updated_usage(existing: Mapping[str, Any] | None, request: Mapping[str, Any]) -> dict[str, Any]:
    names = request["ExpressionAttributeNames"]
    values = plain(request["ExpressionAttributeValues"])
    before = dict(existing or plain(request["Key"]))

    def term(text: str) -> Any:
        default = re.fullmatch(r"if_not_exists\((\S+), (\S+)\)", text)
        if default is None:
            return values[text]
        return before.get(names[default[1]], values[default[2]])

    after = dict(before)
    clauses = re.split(r", (?=#\w+ = )", request["UpdateExpression"].removeprefix("SET "))
    for clause in clauses:
        target, expression = clause.split(" = ")
        first, *rest = (term(part) for part in expression.split(" + "))
        after[names[target]] = first + sum(rest) if rest else first
    return after


def _sets_predicate(request: Mapping[str, Any]) -> bool:
    names = request.get("ExpressionAttributeNames", {})
    targets = re.findall(r"(#?\w+) = ", request["UpdateExpression"])
    return any(names.get(target, target) in PREDICATE_ATTRIBUTES for target in targets)


def uncounted_writes(actions: Sequence[Mapping[str, Any]]) -> list[str]:
    found = []
    counted = {action_key(action)[1] for action in actions if is_usage(action)}
    for action in actions:
        ((kind, request),) = action.items()
        pk, sk = action_key(action)
        table = request["TableName"]
        dimension = counted_dimension(table, table, pk, sk)
        if dimension is None or kind == "ConditionCheck":
            continue
        if kind == "Update" and not _sets_predicate(request):
            continue
        if f"{USAGE_PREFIX}{dimension.value}" not in counted:
            found.append(f"{kind} {sk.split('#')[0]}")
    return found


def assert_counted(actions: Sequence[Mapping[str, Any]]) -> None:
    assert uncounted_writes(actions) == [], "a write of a counted row has no counter action"
