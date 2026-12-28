import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from limnopulse_api.core.config import Settings
from limnopulse_core.adapters.dynamodb_entitlements import DynamoEntitlementReader
from limnopulse_core.domain.billing import (
    BillingBasis,
    BillingFacts,
    EnforcementMode,
    ExternalProviderEventReceipt,
    ProviderEventStatus,
    StopKind,
)
from limnopulse_workers.billing import BillingWorkerSettings, build_worker
from limnopulse_workers.services.billing_outcomes import PassResult
from limnopulse_workers.services.suspension_gate import Admission, SuspensionGate
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_farm import DEVICES, HEADERS, PONDS, SITES, Farm, open_farm

ENFORCE, AUDIT = EnforcementMode.ENFORCE, EnforcementMode.AUDIT
RECORDS = ("BILLING", "USAGE#", "SMS_")
CLOSED = timedelta(days=31)
CUSTOMER = "cus_1"
type Rows = dict[tuple[str, str], dict[str, Any]]


def farms(
    monkeypatch: pytest.MonkeyPatch, dynamo: IngestionDynamoClient, mode: EnforcementMode
) -> Iterator[Farm]:
    yield from open_farm(monkeypatch, Settings(app_env="test", billing_enforcement=mode), dynamo)


def records(dynamo: IngestionDynamoClient) -> Rows:
    return {
        key: dict(row)
        for key, row in dynamo.items.items()
        if any(part.startswith(RECORDS) for part in key)
    }


def stop_after_the_trial(farm: Farm) -> None:
    now = datetime.now(UTC)
    link = farm.store.link_provider_customer(farm.tenant_id, "stripe", CUSTOMER, expected_version=1)
    asyncio.run(link)
    farm.save(
        facts=BillingFacts(
            basis=BillingBasis.TRIAL,
            trial_started_at=now - timedelta(days=60),
            notice_at=now - timedelta(days=40),
            stopped_at=now - CLOSED,
            stop_kind=StopKind.SUSPENDED,
        )
    )
    receipt = ExternalProviderEventReceipt(
        provider="stripe",
        event_id="evt_1",
        event_type="invoice.payment_failed",
        tenant_id=farm.tenant_id,
        provider_customer_id=CUSTOMER,
        status=ProviderEventStatus.PROCESSED,
        reconciliation_version=1,
        received_at=now - timedelta(days=60),
        expires_at=now + timedelta(days=30),
    )
    assert asyncio.run(farm.store.record_event_receipt(receipt))


def history(farm: Farm, asset_id: str) -> int:
    response = farm.http.get(
        f"/v2/tenants/{farm.tenant_id}/observations/summary",
        params={"asset_id": asset_id, "period": "24h"},
        headers=HEADERS,
    )
    return int(response.status_code)


def admission(farm: Farm, mode: EnforcementMode) -> Admission:
    now = datetime.now(UTC)
    reader = DynamoEntitlementReader(Settings(app_env="test").dynamodb_domain_table, farm.dynamo)
    return asyncio.run(
        SuspensionGate(reader, mode).admission(farm.tenant_id, received_at=now, at=now)
    )


def audited_pass(dynamo: IngestionDynamoClient) -> PassResult:
    worker = build_worker(
        BillingWorkerSettings(_env_file=None, billing_enforcement=AUDIT),
        provider=None,
        client_factory=lambda *_, **__: dynamo,
    )

    async def one_pass() -> PassResult:
        return await worker._run_pass()

    return asyncio.run(one_pass())


def test_a_return_to_audit_serves_a_stopped_tenant_and_deletes_no_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dynamo = IngestionDynamoClient()
    for farm in farms(monkeypatch, dynamo, ENFORCE):
        asset_id = farm.made(PONDS, {"name": "West"})["asset_id"]
        farm.made(DEVICES, {"name": "One"})
        stop_after_the_trial(farm)
        assert farm.call("POST", DEVICES, {"name": "Two"}).status_code == 402
        assert history(farm, asset_id) == 402
        assert admission(farm, ENFORCE) is Admission.DROP
        stopped = farm
    before = records(dynamo)
    tenant = f"TENANT#{stopped.tenant_id}"
    assert {
        (tenant, "BILLING#ACCOUNT"),
        (tenant, "BILLING#ENTITLEMENTS"),
        (tenant, "USAGE#devices"),
        ("BILLING_EVENT#stripe#evt_1", "META"),
        (f"BILLING_CUSTOMER#stripe#{CUSTOMER}", "META"),
        ("BILLING#TENANTS", tenant),
    } <= set(before)

    for reverted in farms(monkeypatch, dynamo, AUDIT):
        farm = Farm(reverted.http, dynamo, reverted.store, stopped.tenant_id, sent=100)
        assert records(dynamo).items() >= before.items()
        assert audited_pass(dynamo) is PassResult.COMPLETED
        assert records(dynamo).items() >= before.items()
        farm.made(DEVICES, {"name": "Two"})
        farm.made(SITES, {"name": "North"})
        assert history(farm, asset_id) == 200
        assert admission(farm, AUDIT) is Admission.WOULD_DROP

    after = records(dynamo)
    assert set(before) <= set(after)
    unchanged = {key for key in before if not key[1].startswith("USAGE#")}
    assert {key: after[key] for key in unchanged} == {key: before[key] for key in unchanged}
    assert after[(tenant, "USAGE#devices")]["used"] == 2
