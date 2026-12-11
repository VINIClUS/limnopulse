import collections
import copy
import functools
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from tests.support.worker_roles import load_roles, roles_by_name
from tests.unit.test_opentofu_infra import _list_items, _matching_brace, _parse_hcl_body, _unquote

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "testdata" / "infra" / "iam_required.json"
SETTING_RESOURCE = "setting/"
GO_ROLE_NAMES = tuple(
    role["name"] for role in load_roles()["roles"] if role["entrypoint"].startswith("cmd/")
)
INGRESS_RECEIPTS = "packages/ingress/src/limnopulse_ingress/adapters/dynamodb_ingress_receipts.py"
WRITE_ACTIONS = frozenset(
    {
        "dynamodb:putitem",
        "dynamodb:updateitem",
        "dynamodb:deleteitem",
        "dynamodb:conditioncheckitem",
        "dynamodb:batchwriteitem",
        "unclassified:partiql",
    }
)
_DOMAIN_READS = {("dynamodb:GetItem", "domain"), ("dynamodb:Query", "domain")}
_MAX_DEPTH = 25

Grant = tuple[str, str, tuple]


@dataclass(frozen=True)
class _Write:
    site: str
    operation: str
    action: str
    tables: frozenset[str]
    standalone: bool


@dataclass(frozen=True)
class _GoRole:
    operations: frozenset[str]
    queries: frozenset[str]
    env_keys: frozenset[str]


@functools.cache
def _contract() -> dict[str, Any]:
    return json.loads(CONTRACT.read_text(encoding="utf-8"))


def _writes(principal: str) -> tuple[_Write, ...]:
    return tuple(
        _Write(
            entry["site"],
            entry["operation"],
            entry["action"],
            frozenset(entry["tables"]),
            entry["standalone"],
        )
        for entry in _contract()["dynamodb_writes"][principal]
    )


def _api_writes() -> tuple[_Write, ...]:
    return _writes("api")


def _go_writes() -> tuple[_Write, ...]:
    return _writes("workers")


def _telemetry_ingest_writes() -> tuple[_Write, ...]:
    return _writes("telemetry_ingest")


def _ingress_writes() -> tuple[_Write, ...]:
    return _writes("ingress")


def _go_role(name: str) -> _GoRole:
    role = _contract()["go_roles"][name]
    return _GoRole(
        frozenset(role["operations"]), frozenset(role["queries"]), frozenset(role["env_keys"])
    )


def _aws_iot_provisioning_required() -> frozenset[Grant]:
    return frozenset(
        (action, resource, (condition[0], condition[1], tuple(condition[2])) if condition else ())
        for action, resource, condition in _contract()["aws_iot_provisioning"]
    )


def _required(writes: Iterable[_Write]) -> set[tuple[str, str]]:
    return {(write.action, table) for write in writes for table in write.tables}


def _resolved_settings(texts: Mapping[str, str], required: Iterable[Grant]) -> set[Grant]:
    queues = _setting_resources(texts)
    resolved: set[Grant] = set()
    for action, resource, condition in required:
        if resource.startswith(SETTING_RESOURCE):
            setting = resource.removeprefix(SETTING_RESOURCE)
            assert setting in queues, f"no output names the queue {setting}"
            resource = queues[setting]
        resolved.add((action, resource, condition))
    return resolved


def test_the_contract_covers_every_go_role() -> None:
    assert tuple(_contract()["go_roles"]) == GO_ROLE_NAMES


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

    assert derived
    assert derived <= indexes


@pytest.mark.parametrize(
    ("write", "expected"),
    [
        pytest.param(
            _Write(
                "packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
                "DynamoIntegrationRepository.transition_device_integration",
                "Put",
                "dynamodb:PutItem",
                frozenset({"audit"}),
                False,
            ),
            "uncovered: packages/core/src/limnopulse_core/adapters/dynamodb_integrations.py::"
            "DynamoIntegrationRepository.transition_device_integration Put"
            " -> dynamodb:PutItem on audit",
            id="audit-put",
        ),
        pytest.param(
            _Write(
                "packages/core/src/limnopulse_core/adapters/dynamodb_deployments.py::"
                "DynamoDeploymentRepository.end_deployment",
                "Delete",
                "dynamodb:DeleteItem",
                frozenset({"domain"}),
                False,
            ),
            "uncovered: packages/core/src/limnopulse_core/adapters/dynamodb_deployments.py::"
            "DynamoDeploymentRepository.end_deployment Delete -> dynamodb:DeleteItem on domain",
            id="domain-delete",
        ),
    ],
)
def test_a_derived_worker_write_without_a_grant_fails(write: _Write, expected: str) -> None:
    problems = _telemetry_ingest_problems(_tofu_texts(), (*_telemetry_ingest_writes(), write))

    assert expected in problems


@pytest.mark.parametrize(
    ("grant", "expected"),
    [
        pytest.param(
            ("sqs:GetQueueAttributes", f"{SETTING_RESOURCE}PROVISIONING_COMMANDS_QUEUE_URL", ()),
            "missing: aws_iot_provisioning: sqs:GetQueueAttributes on queue/provisioning_commands",
            id="queue-attributes",
        ),
        pytest.param(
            ("sqs:ReceiveMessage", f"{SETTING_RESOURCE}SQS_TELEMETRY_INGRESS_QUEUE_URL", ()),
            "missing: aws_iot_provisioning: sqs:ReceiveMessage on queue/telemetry_ingress",
            id="telemetry-ingress-lane",
        ),
        pytest.param(
            ("sqs:ReceiveMessage", f"{SETTING_RESOURCE}UNKNOWN_QUEUE_URL", ()),
            "no output names the queue UNKNOWN_QUEUE_URL",
            id="unknown-setting",
        ),
    ],
)
def test_a_derived_provisioning_call_without_a_grant_fails(grant: Grant, expected: str) -> None:
    try:
        problems = _aws_iot_provisioning_problems(
            _tofu_texts(), {*_aws_iot_provisioning_required(), grant}
        )
    except AssertionError as error:
        problems = [str(error)]

    assert any(expected in problem for problem in problems), problems


IAM_RUNTIME = ROOT / "infra" / "opentofu" / "iam_runtime.tf"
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


# --- telemetry_ingest: the writes the ingest worker reaches ------------------------------------

TOFU_DIR = ROOT / "infra" / "opentofu"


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


def test_ingress_policy_grants_every_write_the_ingress_reaches() -> None:
    assert _gated_user_problems(_tofu_texts(), "ingress", _ingress_writes()) == []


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


SQS_ACCESS_ACTIONS = {
    "consume": {"sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"},
    "produce": {"sqs:SendMessage"},
}
# SendEmail is authorized on the sending identity (the From mailbox, or its domain when only the
# domain is verified) and on the configuration set the send names; the condition pins the mailbox.
SES_IDENTITIES = {"ses/identity/address", "ses/identity/domain"}
SES_FROM_CONDITION = ("StringEquals", "ses:FromAddress", ("var.ses_from_address",))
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


AWS_IOT_PROVISIONING_PRINCIPAL = "aws_iot_provisioning"
IOT_RESOURCE_KINDS = {
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:thing/lp-${var.environment}-di_*"': (
        "iot/thing"
    ),
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:cert/*"': "iot/cert",
    '"arn:aws:iot:${var.aws_region}:${local.iot_account_id}:thinggroup/*"': "iot/thinggroup",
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
    required = _resolved_settings(texts, required)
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
