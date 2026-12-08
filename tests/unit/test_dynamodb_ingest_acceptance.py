import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_deployments import (
    RESOLUTION_HORIZON_ATTRIBUTE,
    resolution_horizon_check_request,
)
from limnopulse_core.adapters.dynamodb_integrations import device_integration_to_item
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2KeyBuilder,
    DynamoV2RepositoryBase,
    canonical_timestamp_key,
)
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.ingestion import (
    INGRESS_COMPLETION_TTL,
    CertificateGuard,
    ComponentMark,
    ConnectorMark,
    DeviceMark,
    IngestMarks,
    IngressAcceptance,
    IngressAcceptanceResult,
    IngressCompletionOutcome,
)
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_core.repositories.device_credentials import CertificateBinding
from limnopulse_core.repositories.ingestion import IngestStateRepository
from limnopulse_workers.adapters import dynamodb_ingest_state as ingest_state_adapter
from limnopulse_workers.adapters.dynamodb_ingest_state import DynamoIngestStateRepository
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    COMPONENT,
    DEVICE,
    INGRESS,
    INTEGRATION,
    OBSERVED,
    OTHER_COMPONENT,
    RECEIVED,
    TENANT,
    device_integration,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

pytestmark = pytest.mark.asyncio

TABLE = "LimnopulseDomain"
KEYS = DynamoV2KeyBuilder()
COMPLETED = RECEIVED + timedelta(seconds=5)
FINGERPRINT = "ab" * 32
ROOT = Path(__file__).resolve().parents[2]


class Subject:
    def __init__(self) -> None:
        self.client = IngestionDynamoClient()
        self.repository = DynamoIngestStateRepository(TABLE, self.client)
        self.writes = DynamoV2RepositoryBase(TABLE, self.client)

    def put(self, item: dict[str, Any]) -> None:
        self.writes.put_item_sync(self.writes.put_request(item))

    def raw(self, key: dict[str, str]) -> dict[str, Any] | None:
        return self.client.items.get((key["PK"], key["SK"]))

    def seed_integration(self, status: DeviceIntegrationStatus) -> None:
        self.put(device_integration_to_item(device_integration(status=status), KEYS))

    def seed_binding(self, status: CredentialStatus, **overrides: Any) -> None:
        payload: dict[str, Any] = {
            "provider_key": "mqtt_direct",
            "certificate_fingerprint": FINGERPRINT,
            "tenant_id": TENANT,
            "device_integration_id": INTEGRATION,
            "credential_id": "cred_" + "5" * 32,
            "status": status,
        }
        payload.update(overrides)
        current = CertificateBinding.model_validate(payload)
        self.put(
            {
                **KEYS.certificate_binding(current.provider_key, current.certificate_fingerprint),
                "entity_type": "certificate_binding",
                "provider_key": current.provider_key,
                "certificate_fingerprint": current.certificate_fingerprint,
                "tenant_id": current.tenant_id,
                "device_integration_id": current.device_integration_id,
                "credential_id": current.credential_id,
                "status": current.status.value,
            }
        )


def full_marks(
    *,
    received_at: datetime = RECEIVED,
    observed_at: datetime = OBSERVED,
    sequence: int = 10,
) -> IngestMarks:
    return IngestMarks(
        tenant_id=TENANT,
        device_id=DEVICE,
        integration_account_id=ACCOUNT,
        component_marks=(
            ComponentMark(
                component_id=COMPONENT,
                received_at=received_at,
                ingested_at=received_at + timedelta(seconds=1),
                observed_at=observed_at,
                sequence=sequence,
            ),
        ),
        device_mark=DeviceMark(
            received_at=received_at, ingested_at=received_at + timedelta(seconds=1)
        ),
        connector_mark=ConnectorMark(received_at=received_at, accepted_at=received_at),
    )


def acceptance(
    *,
    ingress_id: str = INGRESS,
    marks: IngestMarks | None = None,
    certificate: bool = False,
    outcome: IngressCompletionOutcome = IngressCompletionOutcome.PROCESSED,
) -> IngressAcceptance:
    return IngressAcceptance(
        ingress_id=ingress_id,
        tenant_id=TENANT,
        outcome=outcome,
        completed_at=COMPLETED,
        marks=full_marks() if marks is None else marks,
        integration_guard=INTEGRATION if outcome is IngressCompletionOutcome.PROCESSED else None,
        certificate_guard=CertificateGuard(
            provider_key="mqtt_direct",
            certificate_fingerprint=FINGERPRINT,
            device_integration_id=INTEGRATION,
        )
        if certificate
        else None,
    )


@pytest.fixture
def subject() -> Subject:
    current = Subject()
    current.seed_integration(DeviceIntegrationStatus.ACTIVE)
    return current


async def test_the_adapter_implements_the_extended_port(subject: Subject) -> None:
    assert isinstance(subject.repository, IngestStateRepository)


async def test_an_acceptance_writes_the_ledger_and_every_mark_in_one_transaction(
    subject: Subject,
) -> None:
    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.ACCEPTED
    ledger = subject.raw(KEYS.ingress_completion(INGRESS))
    assert ledger is not None
    assert ledger["outcome"] == "processed"
    assert ledger["tenant_id"] == TENANT
    assert ledger["expires_at"] == int((COMPLETED + INGRESS_COMPLETION_TTL).timestamp())
    component = subject.raw(KEYS.component_ingest_state(COMPONENT))
    assert component is not None
    assert component["last_observed_at"] == canonical_timestamp_key(OBSERVED)
    assert component["last_observed_sequence"] == 10
    assert subject.raw(KEYS.device_ingest_state(DEVICE)) is not None
    connector = subject.raw(KEYS.connector_health(ACCOUNT))
    assert connector is not None
    assert connector["last_accepted_at"] == canonical_timestamp_key(RECEIVED)
    assert await subject.repository.is_ingress_completed(INGRESS)
    assert not await subject.repository.is_ingress_completed("ing_" + "9" * 32)


@pytest.mark.parametrize(
    "status",
    [
        DeviceIntegrationStatus.DECOMMISSIONED,
        DeviceIntegrationStatus.ERROR,
        DeviceIntegrationStatus.PROVISIONING,
    ],
)
async def test_an_integration_that_is_not_active_accepts_nothing(
    subject: Subject, status: DeviceIntegrationStatus
) -> None:
    subject.seed_integration(status)
    before = dict(subject.client.items)

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.INTEGRATION_NOT_ACTIVE
    assert dict(subject.client.items) == before


async def test_a_missing_integration_row_accepts_nothing() -> None:
    subject = Subject()

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.INTEGRATION_NOT_ACTIVE
    assert subject.raw(KEYS.ingress_completion(INGRESS)) is None


@pytest.mark.parametrize(
    "binding",
    [
        {"status": CredentialStatus.REVOKED},
        {"status": CredentialStatus.DISABLED},
        {"status": CredentialStatus.ISSUED},
        {"status": CredentialStatus.ENABLED, "device_integration_id": "di_" + "7" * 32},
        None,
    ],
    ids=["revoked", "disabled", "issued", "other-integration", "missing"],
)
async def test_a_certificate_that_is_not_enabled_for_the_integration_accepts_nothing(
    subject: Subject, binding: dict[str, Any] | None
) -> None:
    if binding is not None:
        subject.seed_binding(**binding)
    before = dict(subject.client.items)

    result = await subject.repository.accept_ingress(acceptance(certificate=True))

    assert result is IngressAcceptanceResult.CREDENTIAL_NOT_ENABLED
    assert dict(subject.client.items) == before


async def test_an_enabled_certificate_is_accepted(subject: Subject) -> None:
    subject.seed_binding(CredentialStatus.ENABLED)

    result = await subject.repository.accept_ingress(acceptance(certificate=True))

    assert result is IngressAcceptanceResult.ACCEPTED


async def test_a_completed_ingress_is_never_accepted_twice(subject: Subject) -> None:
    await subject.repository.accept_ingress(acceptance())
    before = dict(subject.client.items)
    later = full_marks(received_at=RECEIVED + timedelta(hours=1))

    result = await subject.repository.accept_ingress(acceptance(marks=later))

    assert result is IngressAcceptanceResult.ALREADY_COMPLETED
    assert dict(subject.client.items) == before


async def test_older_marks_never_lower_the_state(subject: Subject) -> None:
    await subject.repository.accept_ingress(acceptance())
    older = full_marks(
        received_at=RECEIVED - timedelta(hours=1),
        observed_at=OBSERVED - timedelta(hours=1),
        sequence=1,
    )

    result = await subject.repository.accept_ingress(
        acceptance(ingress_id="ing_" + "8" * 32, marks=older)
    )

    assert result is IngressAcceptanceResult.ACCEPTED
    component = subject.raw(KEYS.component_ingest_state(COMPONENT))
    assert component is not None
    assert component["last_observed_at"] == canonical_timestamp_key(OBSERVED)
    assert component["last_observed_sequence"] == 10
    assert component["last_received_at"] == canonical_timestamp_key(RECEIVED)


async def test_a_concurrent_raise_is_retried_and_keeps_the_maximum(
    subject: Subject, monkeypatch: pytest.MonkeyPatch
) -> None:
    newer = canonical_timestamp_key(RECEIVED + timedelta(minutes=1))
    key = KEYS.connector_health(ACCOUNT)
    original_get = subject.client.get_item
    raced = {"done": False}

    def racing_get_item(**kwargs: Any) -> dict[str, Any]:
        response = original_get(**kwargs)
        if not raced["done"] and kwargs["Key"]["PK"] == {"S": key["PK"]}:
            raced["done"] = True
            subject.put({**key, "tenant_id": TENANT, "last_received_at": newer})
        return response

    monkeypatch.setattr(subject.client, "get_item", racing_get_item)

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.ACCEPTED
    connector = subject.raw(key)
    assert connector is not None
    assert connector["last_received_at"] == newer
    assert connector["last_accepted_at"] == canonical_timestamp_key(RECEIVED)


def transaction_cancelled(*codes: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": code} for code in codes],
        },
        "TransactWriteItems",
    )


@pytest.mark.parametrize(
    "codes",
    [
        ("TransactionConflict", "None", "None", "None", "None"),
        ("None", "TransactionConflict", "None", "None", "None"),
        ("None", "None", "TransactionConflict", "TransactionConflict", "None"),
    ],
    ids=["ledger", "integration", "marks"],
)
async def test_a_transaction_conflict_is_retried_and_never_read_as_a_verdict(
    subject: Subject, codes: tuple[str, ...]
) -> None:
    subject.client.fail_next("transact_write_items", transaction_cancelled(*codes))

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.ACCEPTED
    assert await subject.repository.is_ingress_completed(INGRESS)


async def test_conflicts_on_every_attempt_are_contended_and_complete_nothing(
    subject: Subject, monkeypatch: pytest.MonkeyPatch
) -> None:
    pauses: list[int] = []

    async def pause(attempt: int) -> None:
        pauses.append(attempt)

    monkeypatch.setattr(ingest_state_adapter, "_contention_pause", pause)
    for _ in range(4):
        subject.client.fail_next(
            "transact_write_items",
            transaction_cancelled("TransactionConflict", "None", "None", "None", "None"),
        )

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.CONTENDED
    assert pauses == [1, 2, 3]
    assert not await subject.repository.is_ingress_completed(INGRESS)
    assert subject.raw(KEYS.component_ingest_state(COMPONENT)) is None


async def test_a_horizon_raised_concurrently_does_not_invalidate_the_marks(
    subject: Subject, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_get = subject.client.get_item
    key = KEYS.component_ingest_state(COMPONENT)
    raced = {"done": False}

    def racing_get_item(**kwargs: Any) -> dict[str, Any]:
        response = original_get(**kwargs)
        if not raced["done"] and kwargs["Key"]["PK"] == {"S": key["PK"]}:
            raced["done"] = True
            subject.client.update_item(
                TableName=TABLE,
                Key={"PK": {"S": key["PK"]}, "SK": {"S": key["SK"]}},
                UpdateExpression="SET #h = :h",
                ExpressionAttributeNames={"#h": RESOLUTION_HORIZON_ATTRIBUTE},
                ExpressionAttributeValues={":h": {"S": canonical_timestamp_key(OBSERVED)}},
            )
        return response

    monkeypatch.setattr(subject.client, "get_item", racing_get_item)
    transactions_before = len(subject.client.transactions)

    result = await subject.repository.accept_ingress(acceptance())

    assert result is IngressAcceptanceResult.ACCEPTED
    assert len(subject.client.transactions) - transactions_before == 1


async def test_a_fence_completion_needs_no_active_integration() -> None:
    subject = Subject()
    subject.seed_integration(DeviceIntegrationStatus.DECOMMISSIONED)
    fence_marks = IngestMarks(
        tenant_id=TENANT,
        device_id=None,
        integration_account_id=ACCOUNT,
        connector_mark=ConnectorMark(fenced_at=RECEIVED, fence_reason="integration_decommissioned"),
    )

    result = await subject.repository.accept_ingress(
        acceptance(marks=fence_marks, outcome=IngressCompletionOutcome.FENCED)
    )

    assert result is IngressAcceptanceResult.ACCEPTED
    ledger = subject.raw(KEYS.ingress_completion(INGRESS))
    assert ledger is not None and ledger["outcome"] == "fenced"


async def test_horizons_are_monotone_per_component(subject: Subject) -> None:
    repository = subject.repository
    later = OBSERVED + timedelta(minutes=1)

    await repository.advance_resolution_horizons(
        TENANT, DEVICE, {COMPONENT: later, OTHER_COMPONENT: OBSERVED}
    )
    await repository.advance_resolution_horizons(TENANT, DEVICE, {COMPONENT: OBSERVED})

    component = subject.raw(KEYS.component_ingest_state(COMPONENT))
    other = subject.raw(KEYS.component_ingest_state(OTHER_COMPONENT))
    assert component is not None and other is not None
    assert component[RESOLUTION_HORIZON_ATTRIBUTE] == canonical_timestamp_key(later)
    assert other[RESOLUTION_HORIZON_ATTRIBUTE] == canonical_timestamp_key(OBSERVED)
    assert component["tenant_id"] == TENANT


async def test_the_certificate_binding_is_one_consistent_get_item(subject: Subject) -> None:
    subject.seed_binding(CredentialStatus.ENABLED)
    reads_before = len(subject.client.reads)

    found = await subject.repository.get_bound_credential("mqtt_direct", FINGERPRINT)
    missing = await subject.repository.get_bound_credential("mqtt_direct", "cd" * 32)

    assert found is not None and found.status is CredentialStatus.ENABLED
    assert missing is None
    new_reads = subject.client.reads[reads_before:]
    assert [operation for operation, *_ in new_reads] == ["get_item", "get_item"]
    assert all(consistent for *_, consistent in new_reads)


async def test_every_read_is_consistent_and_no_scan_or_index_is_used(subject: Subject) -> None:
    subject.seed_binding(CredentialStatus.ENABLED)
    await subject.repository.accept_ingress(acceptance(certificate=True))
    await subject.repository.is_ingress_completed(INGRESS)

    assert subject.client.scan_calls == 0
    assert {operation for operation, *_ in subject.client.reads} == {"get_item"}
    assert all(consistent for *_, consistent in subject.client.reads)


async def test_the_horizon_check_passes_without_ingest_state_and_fails_at_the_horizon(
    subject: Subject,
) -> None:
    ended_at = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
    request = resolution_horizon_check_request(TABLE, COMPONENT, ended_at)

    subject.client.transact_write_items(TransactItems=[{"ConditionCheck": request}])
    await subject.repository.advance_resolution_horizons(TENANT, DEVICE, {COMPONENT: ended_at})

    with pytest.raises(Exception, match="TransactionCanceled|ConditionalCheckFailed"):
        subject.client.transact_write_items(TransactItems=[{"ConditionCheck": request}])
    later = resolution_horizon_check_request(TABLE, COMPONENT, ended_at + timedelta(microseconds=1))
    subject.client.transact_write_items(TransactItems=[{"ConditionCheck": later}])


async def test_the_completion_ttl_outlives_queue_and_dead_letter_retention() -> None:
    text = (ROOT / "infra" / "opentofu" / "ingestion_queues.tf").read_text(encoding="utf-8")
    retention = [int(value) for value in re.findall(r"message_retention_seconds\s*=\s*(\d+)", text)]

    assert len(retention) == 2
    assert INGRESS_COMPLETION_TTL > timedelta(seconds=sum(retention))
