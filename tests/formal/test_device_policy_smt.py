from __future__ import annotations

import copy
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest
import z3

ROOT = Path(__file__).resolve().parents[2]
DEVICE_POLICY = ROOT / "infra/opentofu/policies/device-policy.json"
IOT_TF = ROOT / "infra/opentofu/iot.tf"
THING_NAME = "${iot:Connection.Thing.ThingName}"
DEVICE_INTEGRATION_ID = "${iot:Connection.Thing.Attributes[device_integration_id]}"
POLICY_VARIABLES = frozenset({THING_NAME, DEVICE_INTEGRATION_ID})
PLACEHOLDERS = ("REGION", "ACCOUNT")
RESOURCE_TYPES = {
    "iot:connect": "client",
    "iot:publish": "topic",
    "iot:receive": "topic",
    "iot:retainpublish": "topic",
    "iot:subscribe": "topicfilter",
}
INTENDED_ACTIONS = frozenset({"iot:connect", "iot:publish", "iot:subscribe", "iot:receive"})
STREAMS = ("telemetry", "health", "state/reported")
ATTACHED_CONDITION = {"Bool": {"iot:Connection.Thing.IsAttached": "true"}}
STATEMENT_KEYS = frozenset({"Sid", "Effect", "Action", "Resource", "Condition"})
MAX_POLICY_CHARACTERS = 2048
WIDEST_REGION = "aa-aaaaaaaaaaaaaaaaaaaa-99"
WIDEST_ACCOUNT = "999999999999"
SOLVER_TIMEOUT_MS = 60000
TOKEN = re.compile(r"(\$\{[^}]*\}|REGION|ACCOUNT)")
VARIABLE = re.compile(r"\$\{[^}]*\}")

ANY = z3.AllChar(z3.ReSort(z3.StringSort()))
HEX = z3.Union(z3.Range("0", "9"), z3.Range("a", "f"))
LOWER = z3.Range("a", "z")
DIGIT = z3.Range("0", "9")
DEVICE_INTEGRATION_ID_RE = z3.Concat(z3.Re("di_"), z3.Loop(HEX, 32, 32))
ENVIRONMENT_RE = z3.Concat(LOWER, z3.Loop(z3.Union(LOWER, DIGIT), 0, 15))
REGION_RE = z3.Concat(
    z3.Loop(LOWER, 2, 2),
    z3.Plus(z3.Concat(z3.Re("-"), z3.Plus(LOWER))),
    z3.Re("-"),
    z3.Plus(DIGIT),
)
ACCOUNT_RE = z3.Loop(DIGIT, 12, 12)
RESERVED_TOPICS = z3.Union(
    z3.Concat(z3.Re("$aws/things/"), z3.Star(ANY), z3.Re("/shadow/"), z3.Star(ANY)),
    z3.Concat(z3.Re("$aws/commands/"), z3.Star(ANY)),
    z3.Concat(z3.Re("$aws/rules/"), z3.Star(ANY)),
    z3.Concat(z3.Re("$aws/events/"), z3.Star(ANY)),
)

Document = dict[str, object]


def _glob(pattern: str) -> z3.ReRef:
    parts: list[z3.ReRef] = []
    literal = ""
    for char in pattern:
        if char in "*?":
            if literal:
                parts.append(z3.Re(literal))
                literal = ""
            parts.append(z3.Star(ANY) if char == "*" else ANY)
        else:
            literal += char
    if literal:
        parts.append(z3.Re(literal))
    if not parts:
        return z3.Re("")
    return parts[0] if len(parts) == 1 else z3.Concat(*parts)


def _listed(value: object) -> list[object]:
    return [value] if isinstance(value, str) else list(value)


def _action_matches(pattern: str, action: str) -> bool:
    regex = "".join(
        ".*" if char == "*" else "." if char == "?" else re.escape(char) for char in pattern
    )
    return re.fullmatch(regex, action) is not None


def _solve(constraints: list[z3.BoolRef]) -> tuple[z3.CheckSatResult, z3.Solver]:
    solver = z3.Solver()
    solver.set("timeout", SOLVER_TIMEOUT_MS)
    solver.add(*constraints)
    return solver.check(), solver


def _assert_unsat(constraints: list[z3.BoolRef]) -> None:
    result, solver = _solve(constraints)
    assert result == z3.unsat, (str(result), solver.reason_unknown())


def _policy_size(text: str) -> int:
    widest = text.replace("REGION", WIDEST_REGION).replace("ACCOUNT", WIDEST_ACCOUNT)
    return len(re.sub(r"\s", "", widest))


def _action_problems(pattern: object) -> list[str]:
    if not isinstance(pattern, str):
        return [f"action {pattern!r} is not a string"]
    lowered = pattern.lower()
    if lowered in {"*", "iot:*"}:
        return [f"action {pattern} grants every action"]
    action = z3.String("action")
    beyond = [
        z3.InRe(action, _glob(lowered)),
        *[action != z3.StringVal(a) for a in INTENDED_ACTIONS],
    ]
    result, _ = _solve(beyond)
    if result != z3.unsat:
        return [f"action {pattern} matches beyond {sorted(INTENDED_ACTIONS)}"]
    return []


def _resource_problems(resource: object) -> list[str]:
    if not isinstance(resource, str):
        return [f"resource {resource!r} is not a string"]
    problems = []
    if resource == "*":
        problems.append("resource * grants every resource")
    if not resource.startswith("arn:aws:iot:"):
        problems.append(f"resource {resource} is not an AWS IoT ARN")
    for variable in VARIABLE.findall(resource):
        if variable not in POLICY_VARIABLES:
            problems.append(f"resource {resource} uses the unmodelled variable {variable}")
    return problems


def _statement_problems(statement: object) -> list[str]:
    if not isinstance(statement, dict):
        return [f"statement {statement!r} is not an object"]
    problems = []
    unexpected = set(statement) - STATEMENT_KEYS
    if unexpected:
        problems.append(f"statement keys {sorted(unexpected)} are not allowed")
    if statement.get("Effect") != "Allow":
        problems.append(f"statement effect {statement.get('Effect')!r} is not Allow")
    if statement.get("Condition") != ATTACHED_CONDITION:
        problems.append(f"statement condition {statement.get('Condition')!r} is not IsAttached")
    actions = statement.get("Action")
    resources = statement.get("Resource")
    if not actions or not resources:
        return [*problems, "statement lacks an Action or a Resource"]
    for action in _listed(actions):
        problems.extend(_action_problems(action))
    for resource in _listed(resources):
        problems.extend(_resource_problems(resource))
    return problems


def _structural_problems(document: object) -> list[str]:
    if not isinstance(document, dict) or set(document) != {"Version", "Statement"}:
        return ["the document must hold exactly Version and Statement"]
    problems = []
    if document["Version"] != "2012-10-17":
        problems.append(f"version {document['Version']!r} is not 2012-10-17")
    statements = document["Statement"]
    if not isinstance(statements, list) or not statements:
        return [*problems, "Statement must be a non-empty list"]
    for statement in statements:
        problems.extend(_statement_problems(statement))
    size = _policy_size(json.dumps(document))
    if size > MAX_POLICY_CHARACTERS:
        problems.append(f"the document holds {size} characters beyond {MAX_POLICY_CHARACTERS}")
    return problems


@dataclass(frozen=True)
class _Device:
    thing: z3.SeqRef
    attribute: z3.SeqRef
    identifier: z3.SeqRef


class _Encoding:
    def __init__(self, document: Document) -> None:
        self.document = document
        self.counter = 0
        self.region = z3.String("deployment_region")
        self.account = z3.String("deployment_account")
        self.environment = z3.String("environment")
        self.attached = z3.Bool("attached")
        self.x = self._device("x")
        self.y = self._device("y")

    def _device(self, label: str) -> _Device:
        return _Device(
            z3.String(f"thing_{label}"),
            z3.String(f"attribute_{label}"),
            z3.String(f"identifier_{label}"),
        )

    def _fresh(self, prefix: str) -> z3.SeqRef:
        self.counter += 1
        return z3.String(f"{prefix}_{self.counter}")

    def _arn(self, region: z3.SeqRef, account: z3.SeqRef, kind: str, name: z3.SeqRef) -> z3.SeqRef:
        return z3.Concat(
            z3.StringVal("arn:aws:iot:"),
            region,
            z3.StringVal(":"),
            account,
            z3.StringVal(f":{kind}/"),
            name,
        )

    def deployment(self) -> list[z3.BoolRef]:
        return [z3.InRe(self.region, REGION_RE), z3.InRe(self.account, ACCOUNT_RE)]

    def d14(self, device: _Device) -> list[z3.BoolRef]:
        return [
            z3.InRe(device.identifier, DEVICE_INTEGRATION_ID_RE),
            device.thing
            == z3.Concat(
                z3.StringVal("lp-"), self.environment, z3.StringVal("-"), device.identifier
            ),
            device.attribute == device.identifier,
        ]

    def devices(self) -> list[z3.BoolRef]:
        return [
            *self.deployment(),
            z3.InRe(self.environment, ENVIRONMENT_RE),
            *self.d14(self.x),
            *self.d14(self.y),
        ]

    def request(self, action: str) -> tuple[z3.SeqRef, z3.SeqRef, list[z3.BoolRef]]:
        region, account, name = self._fresh("region"), self._fresh("account"), self._fresh("name")
        shape = [z3.InRe(region, REGION_RE), z3.InRe(account, ACCOUNT_RE)]
        return self._arn(region, account, RESOURCE_TYPES[action], name), name, shape

    def own(self, device: _Device, action: str) -> list[z3.SeqRef]:
        kind = RESOURCE_TYPES[action]
        if action == "iot:connect":
            return [self._arn(self.region, self.account, kind, device.thing)]
        if action == "iot:publish":
            return [
                self._arn(
                    self.region,
                    self.account,
                    kind,
                    z3.Concat(z3.StringVal("lp/v2/"), device.attribute, z3.StringVal(f"/{stream}")),
                )
                for stream in STREAMS
            ]
        return []

    def _pattern(self, pattern: str, device: _Device, constraints: list[z3.BoolRef]) -> z3.SeqRef:
        values = {
            THING_NAME: device.thing,
            DEVICE_INTEGRATION_ID: device.attribute,
            "REGION": self.region,
            "ACCOUNT": self.account,
        }
        pieces: list[z3.SeqRef] = []
        for token in TOKEN.split(pattern):
            if not token:
                continue
            if token in values:
                pieces.append(values[token])
            elif VARIABLE.fullmatch(token):
                pieces.append(self._fresh("unmodelled"))
            elif "*" in token or "?" in token:
                piece = self._fresh("piece")
                constraints.append(z3.InRe(piece, _glob(token)))
                pieces.append(piece)
            else:
                pieces.append(z3.StringVal(token))
        return pieces[0] if len(pieces) == 1 else z3.Concat(*pieces)

    def allowed(
        self, device: _Device, action: str, resource: z3.SeqRef, exact: bool = False
    ) -> z3.BoolRef:
        options = []
        for statement in self.document["Statement"]:
            patterns = [p.lower() for p in _listed(statement["Action"])]
            if not any(_action_matches(p, action) for p in patterns):
                continue
            gate = [self.attached] if statement.get("Condition") == ATTACHED_CONDITION else []
            for pattern in _listed(statement["Resource"]):
                if exact and ("*" in pattern or "?" in pattern):
                    continue
                constraints: list[z3.BoolRef] = []
                matched = resource == self._pattern(pattern, device, constraints)
                options.append(z3.And(*gate, matched, *constraints))
        return z3.Or(*options) if options else z3.BoolVal(False)

    def outside_own(self) -> list[z3.BoolRef]:
        branches = []
        for action in RESOURCE_TYPES:
            resource, _, shape = self.request(action)
            outside = z3.And(*[resource != member for member in self.own(self.x, action)])
            branches.append(
                z3.And(
                    *shape,
                    self.allowed(self.x, action, resource),
                    z3.Or(z3.Not(self.attached), outside),
                )
            )
        return [*self.deployment(), z3.Or(*branches)]

    def own_overlap(self) -> list[z3.BoolRef]:
        overlaps = [
            mine == theirs
            for action in RESOURCE_TYPES
            for mine in self.own(self.x, action)
            for theirs in self.own(self.y, action)
        ]
        return [*self.devices(), self.x.identifier != self.y.identifier, z3.Or(*overlaps)]

    def cross_device(self, actions: tuple[str, ...] = tuple(RESOURCE_TYPES)) -> list[z3.BoolRef]:
        branches = []
        for action in actions:
            owned = self.own(self.y, action)
            if not owned:
                continue
            resource, _, shape = self.request(action)
            branches.append(
                z3.And(
                    *shape,
                    self.allowed(self.x, action, resource),
                    z3.Or(*[resource == member for member in owned]),
                )
            )
        return [*self.devices(), self.attached, z3.Or(*branches)]

    def distinct_split(self) -> z3.BoolRef:
        def ending(digit: str) -> z3.ReRef:
            return z3.Concat(z3.Re("di_"), z3.Loop(HEX, 31, 31), z3.Re(digit))

        return z3.And(
            z3.InRe(self.x.identifier, ending("0")), z3.InRe(self.y.identifier, ending("1"))
        )

    def reserved(self) -> list[z3.BoolRef]:
        branches = []
        for action, kind in RESOURCE_TYPES.items():
            if kind == "client":
                continue
            resource, name, shape = self.request(action)
            branches.append(
                z3.And(
                    *shape, self.allowed(self.x, action, resource), z3.InRe(name, RESERVED_TOPICS)
                )
            )
        return [*self.deployment(), z3.Or(*branches)]

    def own_denied(self) -> list[list[z3.BoolRef]]:
        return [
            [
                *self.deployment(),
                self.attached,
                z3.Not(self.allowed(self.x, action, member, exact=True)),
            ]
            for action in RESOURCE_TYPES
            for member in self.own(self.x, action)
        ]


def _document() -> Document:
    return json.loads(DEVICE_POLICY.read_text(encoding="utf-8"))


def _mutated(mutate: Callable[[Document], None]) -> Document:
    document = copy.deepcopy(_document())
    mutate(document)
    return document


def _arn(rest: str) -> str:
    return f"arn:aws:iot:REGION:ACCOUNT:{rest}"


def _set_publish(index: int, resource: str) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][1]["Resource"][index] = resource

    return mutate


def _set_connect(resource: str) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][0]["Resource"] = resource

    return mutate


def _add_statement(action: str, resource: str) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"].append(
            {
                "Effect": "Allow",
                "Action": action,
                "Resource": resource,
                "Condition": copy.deepcopy(ATTACHED_CONDITION),
            }
        )

    return mutate


def _set_field(index: int, key: str, value: object) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][index][key] = value

    return mutate


def _rename_field(index: int, old: str, new: str) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][index][new] = document["Statement"][index].pop(old)

    return mutate


def _drop_field(index: int, key: str) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][index].pop(key)

    return mutate


def _oversize(document: Document) -> None:
    document["Statement"][1]["Resource"].extend(
        _arn(f"topic/lp/v2/{DEVICE_INTEGRATION_ID}/telemetry{index}") for index in range(40)
    )


def _set_version(document: Document) -> None:
    document["Version"] = "2008-10-17"


def _drop_publish(index: int) -> Callable[[Document], None]:
    def mutate(document: Document) -> None:
        document["Statement"][1]["Resource"].pop(index)

    return mutate


CROSSING_MUTANTS = {
    "publish-telemetry-glob": (_set_publish(0, _arn("topic/lp/v2/*/telemetry")), "iot:publish"),
    "connect-any-client": (_set_connect(_arn("client/*")), "iot:connect"),
    "connect-environment-glob": (_set_connect(_arn("client/lp-*")), "iot:connect"),
    "publish-health-single-character": (
        _set_publish(1, _arn("topic/lp/v2/di_?*/health")),
        "iot:publish",
    ),
}

SEMANTIC_MUTANTS = {
    "publish-telemetry-glob": (_set_publish(0, _arn("topic/lp/v2/*/telemetry")), "outside_own"),
    "connect-any-client": (_set_connect(_arn("client/*")), "outside_own"),
    "connect-environment-glob": (_set_connect(_arn("client/lp-*")), "outside_own"),
    "connect-any-region": (
        _set_connect(f"arn:aws:iot:*:ACCOUNT:client/{THING_NAME}"),
        "outside_own",
    ),
    "connect-any-account": (
        _set_connect(f"arn:aws:iot:REGION:*:client/{THING_NAME}"),
        "outside_own",
    ),
    "connect-fixed-region": (
        _set_connect(f"arn:aws:iot:us-east-2:ACCOUNT:client/{THING_NAME}"),
        "outside_own",
    ),
    "publish-telemetry-question-mark": (
        _set_publish(0, _arn(f"topic/lp/v2/{DEVICE_INTEGRATION_ID}/telemetr?")),
        "outside_own",
    ),
    "publish-under-the-thing-name": (
        _set_publish(0, _arn(f"topic/lp/v2/{THING_NAME}/telemetry")),
        "outside_own",
    ),
    "subscribe-own-filter": (
        _add_statement("iot:Subscribe", _arn(f"topicfilter/lp/v2/{DEVICE_INTEGRATION_ID}/#")),
        "outside_own",
    ),
    "receive-own-topic": (
        _add_statement("iot:Receive", _arn(f"topic/lp/v2/{DEVICE_INTEGRATION_ID}/telemetry")),
        "outside_own",
    ),
    "publish-shadow": (
        _add_statement("iot:Publish", _arn(f"topic/$aws/things/{THING_NAME}/shadow/*")),
        "reserved",
    ),
    "publish-rules": (_add_statement("iot:Publish", _arn("topic/$aws/rules/*")), "reserved"),
    "drop-health": (_drop_publish(1), "own_denied"),
    "drop-telemetry": (_drop_publish(0), "own_denied"),
}

STRUCTURAL_MUTANTS = {
    "deny-effect": _set_field(0, "Effect", "Deny"),
    "not-action": _rename_field(0, "Action", "NotAction"),
    "not-resource": _rename_field(1, "Resource", "NotResource"),
    "principal": _set_field(0, "Principal", "*"),
    "every-iot-action": _set_field(1, "Action", "iot:*"),
    "every-action": _set_field(1, "Action", "*"),
    "publish-prefix-glob": _set_field(1, "Action", "iot:Pub*"),
    "retain-publish": _set_field(1, "Action", ["iot:Publish", "iot:RetainPublish"]),
    "action-single-character": _set_field(0, "Action", "iot:Connec?"),
    "foreign-action": _set_field(1, "Action", "iot:UpdateThingShadow"),
    "every-resource": _set_field(0, "Resource", "*"),
    "string-like-condition": _set_field(0, "Condition", {"StringLike": {"iot:ClientId": "lp-*"}}),
    "detached-condition": _set_field(
        0, "Condition", {"Bool": {"iot:Connection.Thing.IsAttached": "false"}}
    ),
    "extra-condition": _set_field(
        1,
        "Condition",
        {
            "Bool": {"iot:Connection.Thing.IsAttached": "true"},
            "StringEquals": {"iot:Connection.Thing.ThingTypeName": "sensor"},
        },
    ),
    "missing-condition": _drop_field(1, "Condition"),
    "client-id-variable": _set_connect(_arn("client/${iot:ClientId}")),
    "foreign-arn": _set_connect("arn:aws:s3:::limnopulse/*"),
    "oversize": _oversize,
    "old-version": _set_version,
}


def test_the_device_policy_passes_every_structural_rule() -> None:
    assert _structural_problems(_document()) == []


def test_the_device_policy_fits_the_aws_iot_size_limit_in_the_widest_region() -> None:
    assert _policy_size(DEVICE_POLICY.read_text(encoding="utf-8")) <= MAX_POLICY_CHARACTERS


def test_the_device_policy_connects_and_publishes_only() -> None:
    actions = {a.lower() for s in _document()["Statement"] for a in _listed(s["Action"])}
    assert actions == {"iot:connect", "iot:publish"}


def test_every_resource_carries_the_region_and_account_placeholders() -> None:
    for statement in _document()["Statement"]:
        for resource in _listed(statement["Resource"]):
            assert resource.startswith("arn:aws:iot:REGION:ACCOUNT:"), resource


def test_the_module_substitutes_exactly_the_placeholders_the_proof_models() -> None:
    text = IOT_TF.read_text(encoding="utf-8")
    loaded = re.findall(
        r'replace\(\s*replace\(\s*file\("\$\{path\.module\}/policies/device-policy\.json"\)'
        r',\s*"([A-Z]+)",\s*[^,]+\),\s*"([A-Z]+)",',
        text,
    )
    assert len(loaded) == 1
    assert tuple(loaded[0]) == PLACEHOLDERS
    assert text.count("policies/device-policy.json") == 1
    assert "templatefile(" not in text


def test_every_allowed_request_lies_inside_the_device_own_resources() -> None:
    _assert_unsat(_Encoding(_document()).outside_own())


def test_the_own_resources_of_two_devices_never_overlap() -> None:
    _assert_unsat(_Encoding(_document()).own_overlap())


def test_no_device_is_allowed_a_resource_another_device_owns() -> None:
    encoding = _Encoding(_document())
    _assert_unsat([*encoding.cross_device(), encoding.x.identifier != encoding.y.identifier])


def test_no_allowed_pattern_reaches_a_reserved_topic() -> None:
    _assert_unsat(_Encoding(_document()).reserved())


def test_a_device_is_allowed_its_own_connect_and_three_publish_topics() -> None:
    queries = _Encoding(_document()).own_denied()
    assert len(queries) == 1 + len(STREAMS)
    for query in queries:
        _assert_unsat(query)


@pytest.mark.parametrize("mutant", sorted(CROSSING_MUTANTS))
def test_a_widened_device_segment_yields_a_witness_with_two_distinct_devices(
    mutant: str,
) -> None:
    mutate, action = CROSSING_MUTANTS[mutant]
    document = _mutated(mutate)
    assert _structural_problems(document) == []
    encoding = _Encoding(document)
    query = encoding.cross_device((action,))
    result, solver = _solve([*query, encoding.distinct_split()])
    assert result == z3.sat, solver.reason_unknown()
    model = solver.model()
    x = model.eval(encoding.x.identifier, model_completion=True)
    y = model.eval(encoding.y.identifier, model_completion=True)
    assert x.as_string() != y.as_string()
    witness = z3.And(*query, encoding.x.identifier != encoding.y.identifier)
    assert z3.is_true(model.eval(witness, model_completion=True))


@pytest.mark.parametrize("mutant", sorted(SEMANTIC_MUTANTS))
def test_a_semantic_mutant_is_caught_by_the_solver(mutant: str) -> None:
    mutate, proof = SEMANTIC_MUTANTS[mutant]
    document = _mutated(mutate)
    assert _structural_problems(document) == []
    encoding = _Encoding(document)
    if proof == "own_denied":
        results = [_solve(query)[0] for query in encoding.own_denied()]
        assert z3.sat in results
        return
    result, solver = _solve(getattr(encoding, proof)())
    assert result == z3.sat, solver.reason_unknown()


@pytest.mark.parametrize("mutant", sorted(STRUCTURAL_MUTANTS))
def test_a_structural_mutant_is_rejected(mutant: str) -> None:
    assert _structural_problems(_mutated(STRUCTURAL_MUTANTS[mutant])) != []


def test_the_proof_models_the_topic_root_streams_and_thing_prefix_core_names() -> None:
    from limnopulse_core.adapters.aws_iot_naming import (
        DEVICE_PUBLISH_STREAMS,
        DEVICE_TOPIC_ROOT,
        THING_NAME_PREFIX,
    )

    assert STREAMS == DEVICE_PUBLISH_STREAMS
    assert DEVICE_TOPIC_ROOT == "lp/v2"
    assert THING_NAME_PREFIX == "lp"
