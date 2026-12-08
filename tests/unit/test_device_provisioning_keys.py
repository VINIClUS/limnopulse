import json
from datetime import UTC, datetime, timedelta

import pytest

from limnopulse_core.adapters.dynamodb_integrations import (
    device_integration_from_item,
    device_integration_to_item,
)
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2KeyBuilder
from limnopulse_core.domain.v2_common import new_idempotency_receipt
from tests.support.ingestion_contract_kits import (
    DEVICE,
    INTEGRATION,
    PROVIDER_DETAILS,
    TENANT,
    device,
    device_integration,
    integration_account,
)
from tests.unit.test_dynamodb_integration_resolver import fake_subject

FINGERPRINT = "f" * 64
SPKI = "e" * 64
CREDENTIAL = "cred_" + "1" * 32
COMMAND = "cmd_" + "c" * 32
EVENT = "audit_" + "a" * 32
OCCURRED = datetime(2026, 12, 8, 12, 30, 5, 42, tzinfo=UTC)


def test_provider_credential_key_shapes() -> None:
    keys = DynamoV2KeyBuilder()

    assert keys.device_integration_partition(INTEGRATION) == f"DEVICE_INTEGRATION#{INTEGRATION}"
    assert keys.device_credential(INTEGRATION, CREDENTIAL) == {
        "PK": f"DEVICE_INTEGRATION#{INTEGRATION}",
        "SK": f"CREDENTIAL#{CREDENTIAL}",
    }
    assert keys.certificate_binding("mqtt_direct", FINGERPRINT) == {
        "PK": f"CERT#mqtt_direct#{FINGERPRINT}",
        "SK": "META",
    }
    assert keys.provisioning_command(INTEGRATION, COMMAND) == {
        "PK": f"DEVICE_INTEGRATION#{INTEGRATION}",
        "SK": f"COMMAND#{COMMAND}",
    }
    assert keys.provisioning_state(INTEGRATION) == {
        "PK": f"DEVICE_INTEGRATION#{INTEGRATION}",
        "SK": "PROVISIONING#STATE",
    }
    assert keys.public_key_claim(SPKI) == {"PK": f"PUBLIC_KEY#{SPKI}", "SK": "META"}
    assert keys.provider_audit_partition(INTEGRATION) == f"AUDIT#DEVICE_INTEGRATION#{INTEGRATION}"
    assert keys.provider_audit_event(INTEGRATION, OCCURRED, EVENT) == {
        "PK": f"AUDIT#DEVICE_INTEGRATION#{INTEGRATION}",
        "SK": f"2026-12-08T12:30:05.000042Z#{EVENT}",
    }
    assert keys.reconcile_cursor("mqtt_direct") == {"PK": "RECONCILE#mqtt_direct", "SK": "CURSOR"}
    assert keys.reconcile_partition("mqtt_direct") == "RECONCILE#mqtt_direct"
    assert keys.pending_provisioning("mqtt_direct", INTEGRATION) == {
        "PK": "RECONCILE#mqtt_direct",
        "SK": f"PENDING#{INTEGRATION}",
    }
    assert keys.PENDING_PROVISIONING_PREFIX == "PENDING#"
    assert not "CURSOR".startswith(keys.PENDING_PROVISIONING_PREFIX)


def test_device_integration_partition_prefixes_do_not_overlap() -> None:
    keys = DynamoV2KeyBuilder()
    sort_keys = {
        keys.DEVICE_CREDENTIAL_PREFIX: keys.device_credential(INTEGRATION, CREDENTIAL)["SK"],
        keys.PROVISIONING_COMMAND_PREFIX: keys.provisioning_command(INTEGRATION, COMMAND)["SK"],
    }
    state = keys.provisioning_state(INTEGRATION)["SK"]

    for prefix, sort_key in sort_keys.items():
        assert [candidate for candidate in sort_keys if sort_key.startswith(candidate)] == [prefix]
        assert not state.startswith(prefix)
    assert keys.DEVICE_CREDENTIAL_PREFIX == "CREDENTIAL#"
    assert keys.PROVISIONING_COMMAND_PREFIX == "COMMAND#"


def test_provider_partitions_never_collide_with_existing_partitions() -> None:
    keys = DynamoV2KeyBuilder()
    existing = {
        keys.tenant_partition(TENANT).split("#")[0],
        keys.device_lookup(DEVICE)["PK"].split("#")[0],
        keys.external_identity("mqtt_direct", FINGERPRINT)["PK"].split("#")[0],
        keys.ingest_credential("ic_1")["PK"].split("#")[0],
        keys.ingress_receipt("ia_1", FINGERPRINT)["PK"].split("#")[0],
        keys.quarantine_partition(TENANT).split("#")[0],
        keys.component("cmp_1")["PK"].split("#")[0],
        keys.connector_health("ia_1")["PK"].split("#")[0],
    }
    provider = {
        keys.device_integration_partition(INTEGRATION).split("#")[0],
        keys.certificate_binding("mqtt_direct", FINGERPRINT)["PK"].split("#")[0],
        keys.public_key_claim(SPKI)["PK"].split("#")[0],
        keys.provider_audit_partition(INTEGRATION).split("#")[0],
        keys.reconcile_cursor("mqtt_direct")["PK"].split("#")[0],
    }

    assert provider == {"DEVICE_INTEGRATION", "CERT", "PUBLIC_KEY", "AUDIT", "RECONCILE"}
    assert provider.isdisjoint(existing)


def test_audit_sort_keys_are_chronological() -> None:
    keys = DynamoV2KeyBuilder()
    earlier = keys.provider_audit_event(INTEGRATION, OCCURRED, "audit_" + "f" * 32)["SK"]
    later = keys.provider_audit_event(
        INTEGRATION, OCCURRED + timedelta(microseconds=1), "audit_" + "0" * 32
    )["SK"]

    assert earlier < later


@pytest.mark.parametrize("bad", ["", "a#b"])
def test_provider_key_parts_reject_separators(bad: str) -> None:
    keys = DynamoV2KeyBuilder()

    with pytest.raises(ValueError):
        keys.device_credential(bad, CREDENTIAL)
    with pytest.raises(ValueError):
        keys.certificate_binding("mqtt_direct", bad)
    with pytest.raises(ValueError):
        keys.public_key_claim(bad)


def test_device_integration_items_carry_provider_details_only_when_present() -> None:
    keys = DynamoV2KeyBuilder()
    plain = device_integration_to_item(device_integration(), keys)
    detailed = device_integration_to_item(
        device_integration(provider_details=PROVIDER_DETAILS), keys
    )

    assert "provider_details" not in plain
    assert detailed["provider_details"] == PROVIDER_DETAILS
    assert type(detailed["provider_details"]) is dict
    assert device_integration_from_item(detailed) == device_integration(
        provider_details=PROVIDER_DETAILS
    )
    assert dict(device_integration_from_item(plain).provider_details) == {}


@pytest.mark.asyncio
async def test_created_device_integrations_persist_provider_details() -> None:
    subject = fake_subject()
    await subject.seed_account(integration_account())
    await subject.seed_device(device())
    created = device_integration(provider_details=PROVIDER_DETAILS)
    receipt = new_idempotency_receipt(
        tenant_id=TENANT,
        scope="device-integration-create",
        key_hash="a" * 64,
        request_hash="b" * 64,
        response_snapshot_json=json.dumps({"device_integration_id": INTEGRATION}),
        created_at=created.created_at,
    )

    await subject.integrations.create_device_integration(created, receipt)

    (listed,) = await subject.integrations.list_device_integrations(TENANT, DEVICE)
    assert listed == created
    stored = subject.item(subject.integrations.keys.device_integration(TENANT, INTEGRATION))
    assert stored is not None and stored["provider_details"] == PROVIDER_DETAILS
