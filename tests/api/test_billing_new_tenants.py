import asyncio
from collections.abc import Iterator

import pytest

from limnopulse_api.core.config import Settings
from limnopulse_core.domain.billing import BillingAccount, EnforcementMode
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_farm import DEVICES, HEADERS, Farm, open_farm


def farms(monkeypatch: pytest.MonkeyPatch, mode: EnforcementMode) -> Iterator[Farm]:
    yield from open_farm(
        monkeypatch,
        Settings(_env_file=None, app_env="test", billing_enforcement=mode),
        IngestionDynamoClient(),
    )


def account_of(farm: Farm) -> BillingAccount:
    account: BillingAccount | None = asyncio.run(farm.store.get_billing_account(farm.tenant_id))
    assert account is not None
    return account


@pytest.mark.parametrize(
    ("mode", "plan_version_id", "third_device"),
    [
        (EnforcementMode.ENFORCE, "trial@1", 402),
        (EnforcementMode.AUDIT, "grandfathered@1", 201),
    ],
)
def test_each_tenant_of_one_user_starts_its_own_plan_of_the_mode(
    mode: EnforcementMode,
    plan_version_id: str,
    third_device: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for first in farms(monkeypatch, mode):
        for name in ("One", "Two"):
            first.made(DEVICES, {"name": name})
        created = first.http.post("/v1/tenants", json={"name": "Second"}, headers=HEADERS)
        second = Farm(first.http, first.dynamo, first.store, created.json()["tenant_id"], sent=50)

        assert first.call("POST", DEVICES, {"name": "Three"}).status_code == third_device
        assert second.usage()["devices"] == (0, True)
        second.made(DEVICES, {"name": "One"})
        for farm in (first, second):
            account = account_of(farm)
            assert account.tenant_id == farm.tenant_id
            assert account.plan_version_id == plan_version_id
            assert (account.facts.trial_started_at is None) is (mode is EnforcementMode.AUDIT)
