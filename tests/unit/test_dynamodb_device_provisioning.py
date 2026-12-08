import ast
import asyncio
import io
import re
import tokenize
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from limnopulse_core.adapters.dynamodb_integrations import (
    device_integration_to_item,
    external_identity_lookup_to_item,
)
from limnopulse_core.domain.integrations import DeviceIntegration
from limnopulse_core.repositories.device_credentials import (
    DeviceCredentialRepository,
    ReconcileCursorRepository,
)
from limnopulse_core.repositories.provider_audit import ProviderAuditReader
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandRepository
from limnopulse_core.services.device_provisioning import ProvisioningStore
from tests.support import device_provisioning_contract_kits as kits
from tests.support.device_provisioning_contract_kits import DEVICE_PROVISIONING_CONTRACT
from tests.support.device_provisioning_fakes import fake_provisioning_subject
from tests.support.ingestion_contract_kits import kit_ids
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.unit.test_dynamodb_integration_resolver import (
    AUDIT_TABLE,
    DOMAIN_TABLE,
    FaultingClient,
)

ROOT = Path(__file__).resolve().parents[2]
CORE = ROOT / "packages/core/src/limnopulse_core"
PROVISIONING_MODULES = (
    CORE / "repositories/device_credentials.py",
    CORE / "repositories/provider_audit.py",
    CORE / "repositories/provisioning_commands.py",
    CORE / "adapters/dynamodb_device_provisioning.py",
    CORE / "services/device_provisioning.py",
)
PROVIDER_TOKENS = frozenset(
    {"aws", "iot", "thing", "things", "arn", "shadow", "shadows", "greengrass", "amazon"}
)
FORBIDDEN_CORE_WORDS = ("redis", "aws_iot", "thing_name", "certificate_arn", "shadow_name")
FAULT_POINTS: dict[str, tuple[str, str | None, str | None]] = {
    "get_device_integration": ("get_item", "TENANT#", "DEVICE_INTEGRATION#"),
    "get_device_credential": ("get_item", "DEVICE_INTEGRATION#", "CREDENTIAL#"),
    "list_device_credentials": ("query", "DEVICE_INTEGRATION#", None),
    "get_provisioning_state": ("get_item", "DEVICE_INTEGRATION#", "PROVISIONING#"),
    "get_certificate_binding": ("get_item", "CERT#", None),
    "get_provisioning_command": ("get_item", "DEVICE_INTEGRATION#", "COMMAND#"),
    "list_provider_audit_events": ("query", "AUDIT#", None),
    "record_credential_intent": ("transact_write_items", None, None),
    "apply_credential_transition": ("transact_write_items", None, None),
    "commit_decommission": ("transact_write_items", None, None),
}


class DynamoProvisioningSubject:
    def __init__(
        self,
        store: Any,
        *,
        domain_table: str = DOMAIN_TABLE,
        audit_table: str = AUDIT_TABLE,
    ) -> None:
        self.store = store
        self.domain_table = domain_table
        self.audit_table = audit_table
        self.client = FaultingClient(store)
        self.repository = DynamoDeviceProvisioningRepository(
            domain_table, self.client, audit_table_name=audit_table
        )

    def put(self, item: Mapping[str, Any]) -> None:
        self.store.put_item(TableName=self.domain_table, Item=self.repository.serialize_item(item))

    def item(self, key: Mapping[str, str], *, table: str | None = None) -> dict[str, Any] | None:
        response = self.store.get_item(
            TableName=table or self.domain_table,
            Key=self.repository.serialize_item(key),
            ConsistentRead=True,
        )
        raw = response.get("Item")
        return None if raw is None else self.repository.deserialize_item(raw)

    async def seed_device_integration(self, integration: DeviceIntegration) -> None:
        self.put(device_integration_to_item(integration, self.repository.keys))
        self.put(external_identity_lookup_to_item(integration, self.repository.keys))

    def fail_next(self, operation: str, exc: BaseException) -> None:
        boto_operation, pk_prefix, sk_prefix = FAULT_POINTS[operation]
        self.client.fail_next(boto_operation, exc, pk_prefix=pk_prefix, sk_prefix=sk_prefix)


def dynamo_subject() -> DynamoProvisioningSubject:
    return DynamoProvisioningSubject(IngestionDynamoClient())


def words(path: Path) -> set[str]:
    return set(re.findall(r"[a-z0-9]+", path.read_text(encoding="utf-8").lower().replace("_", " ")))


def test_the_adapter_and_the_fake_implement_the_three_ports() -> None:
    for repository in (dynamo_subject().repository, fake_provisioning_subject().repository):
        assert isinstance(repository, DeviceCredentialRepository)
        assert isinstance(repository, ProvisioningCommandRepository)
        assert isinstance(repository, ProviderAuditReader)
        assert isinstance(repository, ProvisioningStore)
        assert isinstance(repository, ReconcileCursorRepository)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario", DEVICE_PROVISIONING_CONTRACT, ids=kit_ids(DEVICE_PROVISIONING_CONTRACT)
)
async def test_the_fake_passes_the_contract_kit(scenario: Callable[[Any], Any]) -> None:
    await scenario(fake_provisioning_subject())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario", DEVICE_PROVISIONING_CONTRACT, ids=kit_ids(DEVICE_PROVISIONING_CONTRACT)
)
async def test_the_dynamodb_adapter_passes_the_contract_kit(
    scenario: Callable[[Any], Any],
) -> None:
    subject = dynamo_subject()

    await scenario(subject)

    operations = {call.operation for call in subject.client.calls}
    assert operations <= {"get_item", "query", "transact_write_items", "update_item"}
    for call in subject.client.calls:
        assert "IndexName" not in call.request
        if call.operation in {"get_item", "query"}:
            assert call.consistent, call
    assert subject.store.scan_calls == 0


@pytest.mark.parametrize("path", PROVISIONING_MODULES, ids=lambda path: path.name)
def test_the_provisioning_modules_never_name_the_provider(path: Path) -> None:
    assert words(path) & PROVIDER_TOKENS == set()
    text = path.read_text(encoding="utf-8").lower()
    assert [word for word in FORBIDDEN_CORE_WORDS if word in text] == []


@pytest.mark.parametrize("path", PROVISIONING_MODULES, ids=lambda path: path.name)
def test_the_provisioning_modules_carry_no_comments_or_docstrings(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    comments = [
        token
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT
    ]
    assert comments == []
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            assert ast.get_docstring(node) is None, getattr(node, "name", path.name)


def _transactions(subject: DynamoProvisioningSubject) -> list[list[dict[str, Any]]]:
    return [
        call.request["TransactItems"]
        for call in subject.client.calls
        if call.operation == "transact_write_items"
    ]


def _plain(subject: DynamoProvisioningSubject, raw: Mapping[str, Any]) -> dict[str, Any]:
    return subject.repository.deserialize_item(raw)


@pytest.mark.asyncio
async def test_the_certificate_binding_is_claimed_with_attribute_not_exists() -> None:
    subject = dynamo_subject()
    target = kits.integration()
    await subject.seed_device_integration(target)
    intent = kits.enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    await kits._issue(subject, target, intent.credential, 0, number=1)

    (_, issue) = _transactions(subject)
    puts = [action["Put"] for action in issue if "Put" in action]
    binding = next(
        put for put in puts if _plain(subject, put["Item"])["PK"].startswith("CERT#mqtt_direct#")
    )
    assert binding["ConditionExpression"] == "attribute_not_exists(PK)"
    assert binding["TableName"] == DOMAIN_TABLE


@pytest.mark.asyncio
async def test_the_intent_claims_the_command_and_public_key_with_attribute_not_exists() -> None:
    subject = dynamo_subject()
    target = kits.integration()
    await subject.seed_device_integration(target)

    await subject.repository.record_credential_intent(kits.enroll_intent(target))

    ((*actions,),) = _transactions(subject)
    conditions = {
        _plain(subject, action["Put"]["Item"])["PK"].split("#")[0]
        + "/"
        + _plain(subject, action["Put"]["Item"])["SK"].split("#")[0]: action["Put"].get(
            "ConditionExpression"
        )
        for action in actions
        if "Put" in action
    }
    assert conditions == {
        "DEVICE_INTEGRATION/COMMAND": "attribute_not_exists(PK)",
        "DEVICE_INTEGRATION/CREDENTIAL": "attribute_not_exists(PK)",
        "PUBLIC_KEY/META": "attribute_not_exists(PK)",
        "RECONCILE/PENDING": None,
    }
    checks = [action["ConditionCheck"] for action in actions if "ConditionCheck" in action]
    assert len(checks) == 1
    assert _plain(subject, checks[0]["Key"]) == {
        "PK": f"TENANT#{kits.TENANT}",
        "SK": f"DEVICE_INTEGRATION#{kits.INTEGRATION}",
    }


@pytest.mark.asyncio
async def test_the_decommission_commit_marks_every_live_credential() -> None:
    subject = dynamo_subject()
    await kits.decommission_commits_the_fence(subject)
    keys = subject.repository.keys

    for number in (1, 2):
        row = subject.item(keys.device_credential(kits.INTEGRATION, kits.credential_id(number)))
        assert row is not None and row["fenced_at"] == "2026-12-08T12:00:00.000000Z"
    state = subject.item(keys.provisioning_state(kits.INTEGRATION))
    assert state is not None
    assert state["fenced_credential_ids"] == [kits.credential_id(1), kits.credential_id(2)]
    commit = _transactions(subject)[-1]
    assert len(commit) <= 100
    assert not any("Delete" in action for action in commit)
    deleted = [
        _plain(subject, action["Delete"]["Key"])
        for transaction in _transactions(subject)
        for action in transaction
        if "Delete" in action
    ]
    assert deleted and all(
        key == keys.pending_provisioning(kits.PROVIDER_KEY, kits.INTEGRATION) for key in deleted
    )


@pytest.mark.asyncio
async def test_the_decommission_commit_conflicts_when_an_intent_lands_after_its_read() -> None:
    subject = dynamo_subject()
    target = kits.integration()
    await subject.seed_device_integration(target)
    absent = await subject.repository.get_provisioning_state(kits.INTEGRATION)
    intent = kits.enroll_intent(target)
    racer = DynamoDeviceProvisioningRepository(
        DOMAIN_TABLE, subject.store, audit_table_name=AUDIT_TABLE
    )
    subject.client.before_next(
        "transact_write_items", lambda: asyncio.run(racer.record_credential_intent(intent))
    )

    with pytest.raises(kits.ProvisioningConflict) as caught:
        await subject.repository.commit_decommission(
            kits.DecommissionCommit(
                integration_change=kits.moved_integration(target, kits.DI.DECOMMISSIONED),
                state=absent,
                fenced=(),
                command=kits.command_record(kits.decommission_command()),
                event=kits.audit_event(50, kits.ProviderAuditAction.DEVICE_DECOMMISSIONED),
            )
        )

    assert caught.value.reason is kits.Reason.CREDENTIAL_STATUS
    current = await subject.repository.get_device_integration(kits.TENANT, kits.INTEGRATION)
    assert current == target
    stored = await subject.repository.get_device_credential(kits.INTEGRATION, kits.credential_id(1))
    assert stored == intent.credential
