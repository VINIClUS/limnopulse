from dataclasses import dataclass

import pytest

from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.plan_change_requests import PlanChange, start_sending
from limnopulse_core.repositories import billing_requests as ports
from tests.support.billing_dynamo_kits import ContendedClient
from tests.support.billing_request_dynamo_subject import DynamoBillingRequestStore
from tests.support.billing_request_fakes import InMemoryBillingRequestStore
from tests.support.billing_request_kits import (
    BILLING_REQUEST_CONTRACT,
    Scenario,
    only_one_of_two_workers_gets_the_lease,
    plan_change,
)
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient


class FakeSubject(InMemoryBillingRequestStore):
    async def audit_events(self, tenant_id: str) -> tuple[BillingAuditEvent, ...]:
        return tuple(event for event in self.decisions if event.tenant_id == tenant_id)


def _dynamo(client: object | None = None) -> DynamoBillingRequestStore:
    return DynamoBillingRequestStore(
        "LimnopulseDomain", client or IngestionDynamoClient(), audit_table_name="LimnopulseAudit"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_REQUEST_CONTRACT, ids=lambda item: item.__name__)
async def test_the_fake_follows_the_request_contract(scenario: Scenario) -> None:
    await scenario(FakeSubject())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_REQUEST_CONTRACT, ids=lambda item: item.__name__)
async def test_the_dynamodb_adapter_follows_the_request_contract(scenario: Scenario) -> None:
    await scenario(_dynamo())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", BILLING_REQUEST_CONTRACT, ids=lambda item: item.__name__)
async def test_the_request_contract_holds_when_transactions_conflict(scenario: Scenario) -> None:
    await scenario(_dynamo(ContendedClient(IngestionDynamoClient(), hold_seconds=0.002)))


@pytest.mark.parametrize(
    "port",
    [ports.PlanChangeRepository, ports.ProviderKeyAttemptRepository, ports.BillingDecisionLog],
)
@pytest.mark.parametrize("subject", [_dynamo, FakeSubject])
def test_both_stores_implement_every_port(port: type, subject: type) -> None:
    assert isinstance(subject(), port)


@dataclass
class ForgetsTheVersion(FakeSubject):
    def _require_open(self, change: PlanChange) -> None:
        return None


@pytest.mark.asyncio
async def test_the_kit_rejects_a_store_that_ignores_the_version() -> None:
    with pytest.raises(AssertionError):
        await only_one_of_two_workers_gets_the_lease(ForgetsTheVersion())


@pytest.mark.asyncio
async def test_a_stored_change_keeps_only_its_listed_fields() -> None:
    client = IngestionDynamoClient()
    change = start_sending(plan_change(), plan_change().started_at)
    store = _dynamo(client)
    await store.open_plan_change(plan_change(), replaces=None)
    await store.save_plan_change(change)
    item = await store.get_item(
        {"PK": "TENANT#tenant-1", "SK": "BILLING#PLAN_CHANGE"}, consistent=True
    )
    assert item is not None
    assert set(item) == {
        "PK",
        "SK",
        "entity_type",
        *(name for name, value in dict(change).items() if value is not None),
    }
