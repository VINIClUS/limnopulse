from pathlib import Path

import pytest

from limnopulse_core.adapters.dynamodb_usage import UsageChange, UsageCounterActions
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder, DynamoV2RepositoryBase
from limnopulse_core.domain.v2_common import QuotaDimension
from tests.support.counted_writes import uncounted_writes
from tests.support.write_sites import ROOT, SENDERS, go_write_files, python_write_sites

API = "packages/api/src/limnopulse_api"
CORE = "packages/core/src/limnopulse_core/adapters"
WORKERS = "packages/workers/src/limnopulse_workers/adapters"
PYTHON_FOLDERS = (
    "packages/api/src",
    "packages/core/src",
    "packages/workers/src",
    "packages/stream/src",
    "scripts",
)

PRIMITIVES = {
    f"{CORE}/dynamodb_v2.py::DynamoV2RepositoryBase.{name}"
    for name in (
        "put_item",
        "put_item_sync",
        "transact_write",
        "transact_write_sync",
        "update_item",
        "update_item_sync",
    )
}
SENT_BY_THE_QUOTA_WRITER = {
    f"{CORE}/dynamodb_quota.py::CountedRepositoryBase.counted_write",
    f"{API}/adapters/alert_rules.py::DynamoAlertRuleRepository._transact.send",
    f"{API}/adapters/alert_rules.py::DynamoAlertRuleRepository.replace_rule.send",
    f"{API}/adapters/dynamodb.py::DynamoDomainRepository._commit.send",
    f"{API}/migrations/default_site_asset.py::DefaultSiteAssetMigrator._write_counted",
}
CALLS_THE_QUOTA_WRITER = {
    f"{API}/adapters/alert_rules.py::DynamoAlertRuleRepository._transact",
    f"{API}/adapters/alert_rules.py::DynamoAlertRuleRepository.replace_rule",
    f"{API}/adapters/dynamodb.py::DynamoDomainRepository._commit",
}
KEEPS_THE_COUNTED_STATE = {
    f"{API}/adapters/dynamodb.py::DynamoDomainRepository.update_device",
    f"{API}/adapters/dynamodb_sites_assets.py::DynamoSiteAssetRepository.update_site",
}
WRITES_NO_COUNTED_ROW = {
    f"{API}/adapters/alert_events.py::DynamoAlertEventRepository._transact",
    f"{API}/adapters/dynamodb.py::DynamoDomainRepository._update_item",
    f"{API}/adapters/dynamodb.py::DynamoDomainRepository.create_pond",
    f"{API}/adapters/dynamodb_default_site_asset_migration.py"
    "::DynamoDefaultSiteAssetMigrationStore.record_migration_receipt",
    f"{API}/adapters/dynamodb_sites_assets.py::DynamoSiteAssetRepository.create_asset",
    f"{API}/adapters/dynamodb_sites_assets.py::DynamoSiteAssetRepository.update_asset",
    f"{API}/adapters/leads.py::DynamoLeadRepository.create.write",
    f"{CORE}/dynamodb_billing.py::DynamoBillingRepository._commit",
    f"{CORE}/dynamodb_calibrations.py::DynamoCalibrationRepository.create_calibration",
    f"{CORE}/dynamodb_deployments.py::DynamoDeploymentRepository.end_deployment",
    f"{CORE}/dynamodb_deployments.py::DynamoDeploymentRepository.start_deployment",
    f"{CORE}/dynamodb_device_provisioning.py::DynamoDeviceProvisioningRepository._transact",
    f"{CORE}/dynamodb_device_provisioning.py"
    "::DynamoDeviceProvisioningRepository.advance_reconcile_cursor",
    f"{CORE}/dynamodb_device_provisioning.py"
    "::DynamoDeviceProvisioningRepository.settle_provisioning_command",
    f"{CORE}/dynamodb_devices_v2.py::DynamoDeviceComponentRepository.create_capability",
    f"{CORE}/dynamodb_integrations.py::DynamoIntegrationRepository.create_device_integration",
    f"{CORE}/dynamodb_integrations.py::DynamoIntegrationRepository.transition_device_integration",
    f"{CORE}/dynamodb_sms_budget.py::DynamoSmsBudgetRepository._commit",
    f"{WORKERS}/dynamodb_ingest_state.py::DynamoIngestStateRepository._advance",
    f"{WORKERS}/dynamodb_ingest_state.py::DynamoIngestStateRepository.accept_ingress",
    f"{WORKERS}/dynamodb_quarantine.py::DynamoQuarantineRepository.put_quarantine_entries",
    f"{WORKERS}/dynamodb_quarantine.py::DynamoQuarantineRepository.transition_quarantine_entry",
    "packages/workers/src/limnopulse_workers/billing_notice_outbox.py"
    "::DynamoBillingNoticeOutbox.cancel_intent",
    "packages/workers/src/limnopulse_workers/billing_notice_outbox.py"
    "::DynamoBillingNoticeOutbox.write_intent",
    "scripts/dev/seed_ingest_local.py::seed",
}
CALLS_A_SENDER = {
    f"{owner}.{name}"
    for owner, names in {
        f"{API}/adapters/alert_events.py::DynamoAlertEventRepository": (
            "acknowledge_event",
            "resolve_event",
        ),
        f"{API}/adapters/alert_rules.py::DynamoAlertRuleRepository": (
            "create_rule",
            "update_rule",
        ),
        f"{API}/adapters/dynamodb.py::DynamoDomainRepository": (
            "create_device",
            "create_tenant_with_owner",
            "update_pond",
            "update_tenant",
        ),
        f"{API}/adapters/dynamodb_sites_assets.py::DynamoSiteAssetRepository": (
            "_update_site_status",
            "create_site",
        ),
        f"{API}/adapters/dynamodb_v1_pond_device_projection.py::DynamoV1PondDeviceProjection": (
            "_transact",
            "create_device",
            "create_pond",
            "update_device",
            "update_pond",
        ),
        f"{API}/migrations/default_site_asset.py::DefaultSiteAssetMigrator": (
            "_apply_record",
            "_apply_site",
        ),
        f"{CORE}/dynamodb_billing.py::DynamoBillingRepository": (
            "create_billing_account",
            "create_enterprise_plan_version",
            "link_provider_customer",
            "record_event_receipt",
            "replace_open_checkout",
            "save_billing_account",
            "save_recount",
            "settle_event_receipt",
        ),
        f"{CORE}/dynamodb_billing_requests.py::DynamoBillingRequestRepository": (
            "advance_key_attempt",
            "open_plan_change",
            "record_billing_decision",
            "record_plan_change_answer",
            "save_plan_change",
            "settle_plan_change",
        ),
        f"{CORE}/dynamodb_device_provisioning.py::DynamoDeviceProvisioningRepository": (
            "apply_credential_transition",
            "commit_decommission",
            "record_credential_intent",
            "record_integration_details",
        ),
        f"{CORE}/dynamodb_devices_v2.py::DynamoDeviceComponentRepository": (
            "create_component",
            "create_device",
            "update_component",
            "update_device",
        ),
        f"{CORE}/dynamodb_integrations.py::DynamoIntegrationRepository": (
            "create_integration_account",
            "transition_integration_account",
        ),
        f"{CORE}/dynamodb_sms_budget.py::DynamoSmsBudgetRepository": (
            "reserve_sms_budget",
            "save_sms_ledger",
            "start_sms_call",
        ),
        f"{WORKERS}/dynamodb_ingest_state.py::DynamoIngestStateRepository": (
            "advance_resolution_horizons",
            "apply_ingest_marks",
        ),
    }.items()
    for name in names
}
SEVERAL_CALLS = {
    f"{CORE}/dynamodb_billing_requests.py::DynamoBillingRequestRepository.settle_plan_change": 2,
    f"{CORE}/dynamodb_quota.py::CountedRepositoryBase.counted_write": 2,
    f"{CORE}/dynamodb_sms_budget.py::DynamoSmsBudgetRepository.reserve_sms_budget": 2,
    f"{WORKERS}/dynamodb_ingest_state.py::DynamoIngestStateRepository.apply_ingest_marks": 9,
}
GO_WRITES = {
    "internal/alertevaluator/dynamo/backfill.go": 2,
    "internal/alertevaluator/dynamo/store.go": 2,
    "internal/notifications/relay/dynamo/delivery.go": 1,
    "internal/notifications/relay/dynamo/fanout_transaction.go": 1,
    "internal/notifications/relay/dynamo/lease.go": 1,
    "internal/notifications/relay/dynamo/reschedule.go": 1,
}
TABLE = "LimnopulseDomain"
KEYS = DynamoV2KeyBuilder()


def test_every_write_that_skips_the_quota_writer_is_known() -> None:
    known = (
        PRIMITIVES
        | SENT_BY_THE_QUOTA_WRITER
        | CALLS_THE_QUOTA_WRITER
        | KEEPS_THE_COUNTED_STATE
        | WRITES_NO_COUNTED_ROW
        | CALLS_A_SENDER
    )

    assert python_write_sites(ROOT, *PYTHON_FOLDERS) == {
        site: SEVERAL_CALLS.get(site, 1) for site in known
    }
    assert go_write_files(ROOT, "cmd", "internal") == GO_WRITES


@pytest.mark.parametrize(
    "call",
    [
        "self.client.put_item(TableName=table, Item=item)",
        "self.client.transact_write_items(TransactItems=items)",
        "await self.transact_write(items)",
        "asyncio.to_thread(self.client.delete_item, **request)",
        'getattr(self.client, "update_item")(**request)',
    ],
)
def test_a_planted_write_is_found(call: str, tmp_path: Path) -> None:
    module = tmp_path / "src" / "devices.py"
    module.parent.mkdir()
    module.write_text(f"class Devices:\n    async def create(self):\n        {call}\n")

    assert python_write_sites(tmp_path, "src") == {"src/devices.py::Devices.create": 1}


@pytest.mark.parametrize("sender", sorted(SENDERS))
def test_a_planted_caller_of_a_sender_is_found(sender: str, tmp_path: Path) -> None:
    module = tmp_path / "src" / "devices.py"
    module.parent.mkdir()
    module.write_text(f"class Devices:\n    def retire(self):\n        self.{sender}(key)\n")

    assert python_write_sites(tmp_path, "src") == {"src/devices.py::Devices.retire": 1}


@pytest.mark.parametrize(
    "second",
    [
        "self.client.delete_item(Key=key)",
        "self._commit(actions)",
        "self.quotas.commit(tenant_id, actions, send)",
    ],
)
def test_a_second_write_in_a_known_function_is_found(second: str, tmp_path: Path) -> None:
    module = tmp_path / "src" / "devices.py"
    module.parent.mkdir()
    module.write_text(
        "class Devices:\n"
        "    def rename(self):\n"
        "        self.client.update_item(Key=key)\n"
        f"        {second}\n"
    )

    assert python_write_sites(tmp_path, "src") == {"src/devices.py::Devices.rename": 2}


@pytest.mark.parametrize(
    ("body", "writes"),
    [
        ("client.PutItem(ctx, in)", 1),
        ("client.PutItem(ctx, in); client.UpdateItem(ctx, in)", 2),
        ("write := client.PutItem; write(ctx, in)", 1),
        ("var in dynamodb.PutItemInput; client.GetItem(ctx, in)", 0),
    ],
)
def test_planted_go_writes_are_counted(body: str, writes: int, tmp_path: Path) -> None:
    source = f"package x\nfunc f() {{ {body} }}\n"
    (tmp_path / "store.go").write_text(source)
    (tmp_path / "store_test.go").write_text(source)

    assert go_write_files(tmp_path, ".") == ({"store.go": writes} if writes else {})


COUNTED_KEYS = {
    QuotaDimension.SITES: KEYS.site("t", "s"),
    QuotaDimension.DEVICES: KEYS.device("t", "d"),
    QuotaDimension.COMPONENTS: KEYS.component_mirror("t", "c"),
    QuotaDimension.CONNECTOR_ACCOUNTS: KEYS.integration_account("t", "a"),
    QuotaDimension.ACTIVE_ALERT_RULES: {"PK": "TENANT#t", "SK": "ALERT_RULE#r"},
}


@pytest.mark.parametrize("dimension", COUNTED_KEYS, ids=lambda item: item.value)
def test_a_planted_write_without_its_counter_action_is_reported(dimension: QuotaDimension) -> None:
    base = DynamoV2RepositoryBase(TABLE, None)
    key = COUNTED_KEYS[dimension]

    def update(attribute: str) -> dict[str, object]:
        return {
            "Update": base.update_request(
                key,
                update_expression="SET #a = :a",
                condition="attribute_exists(PK)",
                names={"#a": attribute},
                values={":a": "x"},
            )
        }

    writes = [
        {"Put": base.put_new_request({**key, "status": "active"})},
        {"Delete": {"TableName": TABLE, "Key": base.serialize_item(key)}},
        update("status"),
        update("enabled"),
    ]
    usage = UsageCounterActions(TABLE)
    counter = usage.change("t", [UsageChange(dimension, 1)])
    other = next(item for item in COUNTED_KEYS if item is not dimension)

    assert all(len(uncounted_writes([write])) == 1 for write in writes)
    assert all(uncounted_writes([write, *counter]) == [] for write in writes)
    assert all(
        uncounted_writes([write, *usage.change("t", [UsageChange(other, 1)])]) for write in writes
    )
    assert uncounted_writes([update("name")]) == []
