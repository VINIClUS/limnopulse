"""P3-00 key schema: builders, `_part` guards, listing-prefix collisions, the account-scoped
identity hash, item codecs and the canonical timestamp vector."""

import math
import string
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from boto3.dynamodb.types import TypeSerializer
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoV2KeyBuilder,
    canonical_timestamp_key,
    component_ingest_state_from_item,
    component_ingest_state_to_item,
    connector_health_from_item,
    connector_health_to_item,
    device_ingest_state_from_item,
    device_ingest_state_to_item,
    external_identity_hash,
    quarantine_entry_from_item,
    quarantine_entry_to_item,
)
from limnopulse_core.domain.ingestion import (
    ComponentIngestState,
    ConnectorHealth,
    DeviceIngestState,
    IngressFence,
    IngressFenceReason,
    build_quarantine_entries,
)
from limnopulse_core.domain.telemetry_v2 import QuarantinedObservation, QuarantineReason
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    COMPONENT,
    DEVICE,
    OBSERVED,
    RECEIVED,
    TENANT,
    envelope,
)

KEYS = DynamoV2KeyBuilder()
QTN = "qtn_" + "e" * 32
EXISTING_LISTING_PREFIXES = (
    "SITE#",
    "ASSET#",
    "DEVICE#",
    "COMPONENT#",
    "CAPABILITY#",
    "INTEGRATION_ACCOUNT#",
    "DEVICE_INTEGRATION#",
    "DEPLOYMENT#",
    "POND#",
    "IDEMPOTENCY#",
)


def test_key_builders_produce_the_exact_keys() -> None:
    assert KEYS.quarantine_partition(TENANT) == f"QUARANTINE#{TENANT}"
    assert KEYS.quarantine_entry(TENANT, RECEIVED, QTN) == {
        "PK": f"QUARANTINE#{TENANT}",
        "SK": f"2026-10-30T12:00:00.000000Z#{QTN}",
    }
    assert KEYS.component_ingest_state(COMPONENT) == {
        "PK": f"COMPONENT#{COMPONENT}",
        "SK": "INGEST_STATE#CURRENT",
    }
    assert KEYS.device_ingest_state(DEVICE) == {
        "PK": f"DEVICE#{DEVICE}",
        "SK": "INGEST_STATE#CURRENT",
    }
    assert KEYS.connector_health(ACCOUNT) == {
        "PK": f"INTEGRATION_ACCOUNT#{ACCOUNT}",
        "SK": "CONNECTOR_HEALTH#CURRENT",
    }


def test_quarantine_sort_key_is_the_entry_key() -> None:
    (entry, _summary) = build_quarantine_entries(
        envelope(),
        fence=IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True),
        now=RECEIVED,
    )

    assert KEYS.quarantine_entry(TENANT, entry.received_at, entry.quarantine_id)["SK"] == (
        entry.entry_key
    )


BUILDERS: list[tuple[str, Callable[[str], Any]]] = [
    ("quarantine-partition", lambda bad: KEYS.quarantine_partition(bad)),
    ("quarantine-tenant", lambda bad: KEYS.quarantine_entry(bad, RECEIVED, QTN)),
    ("quarantine-id", lambda bad: KEYS.quarantine_entry(TENANT, RECEIVED, bad)),
    ("component-state", lambda bad: KEYS.component_ingest_state(bad)),
    ("device-state", lambda bad: KEYS.device_ingest_state(bad)),
    ("connector-health", lambda bad: KEYS.connector_health(bad)),
]


@pytest.mark.parametrize("bad", ["", "a#b", None], ids=["empty", "hash", "none"])
@pytest.mark.parametrize(("name", "build"), BUILDERS, ids=[item[0] for item in BUILDERS])
def test_key_parts_are_guarded(name: str, build: Callable[[Any], Any], bad: Any) -> None:
    with pytest.raises(ValueError):
        build(bad)


def test_quarantine_entry_key_needs_an_aware_timestamp() -> None:
    with pytest.raises(ValueError):
        KEYS.quarantine_entry(TENANT, datetime(2026, 10, 30, 12), QTN)


def test_new_component_and_device_rows_stay_out_of_existing_ranges() -> None:
    lower, upper = KEYS.deployment_history_bounds()
    for key in (KEYS.component_ingest_state(COMPONENT), KEYS.device_ingest_state(DEVICE)):
        assert not lower <= key["SK"] <= upper
        assert not key["SK"].startswith(("CAPABILITY#", "DEPLOYMENT#", "META"))
        assert not key["SK"].startswith(EXISTING_LISTING_PREFIXES)
    assert KEYS.component_ingest_state(COMPONENT)["PK"] == KEYS.component(COMPONENT)["PK"]
    assert KEYS.device_ingest_state(DEVICE)["PK"] == KEYS.device_lookup(DEVICE)["PK"]
    assert KEYS.connector_health(ACCOUNT)["SK"] != "HEALTH#CURRENT"
    assert KEYS.component_ingest_state(COMPONENT)["SK"] != "HEALTH#CURRENT"


def test_new_partitions_do_not_collide_with_existing_partitions() -> None:
    existing = {
        KEYS.tenant_partition(TENANT),
        KEYS.external_identity("mqtt_direct", "a" * 64)["PK"],
        KEYS.component(COMPONENT)["PK"],
        KEYS.device_lookup(DEVICE)["PK"],
    }
    new = {
        KEYS.quarantine_partition(TENANT),
        KEYS.connector_health(ACCOUNT)["PK"],
    }
    assert not existing & new
    assert KEYS.connector_health(ACCOUNT)["PK"] != KEYS.integration_account(TENANT, ACCOUNT)["PK"]


# External identity hash ---------------------------------------------------------------------


def test_external_identity_hash_vector() -> None:
    expected = external_identity_hash("mqtt_direct", "lp-cloud-thing")

    assert expected == external_identity_hash("mqtt_direct", "lp-cloud-thing")
    assert expected != external_identity_hash("mqtt_direct", "lp-cloud-other")
    assert expected != external_identity_hash("vendor_cloud", "lp-cloud-thing")
    assert len(expected) == 64


@given(
    identity=st.text(
        alphabet=string.ascii_lowercase + string.digits + "-", min_size=1, max_size=40
    ),
    other=st.text(alphabet=string.ascii_lowercase + string.digits + "-", min_size=1, max_size=40),
)
def test_external_identity_hash_is_deterministic_and_injective_per_provider(
    identity: str, other: str
) -> None:
    first = external_identity_hash("mqtt_direct", identity)

    assert first == external_identity_hash("mqtt_direct", identity)
    assert (first == external_identity_hash("mqtt_direct", other)) == (identity == other)


# Canonical timestamps ------------------------------------------------------------------------


def test_canonical_timestamp_vector_and_why_isoformat_is_forbidden() -> None:
    whole = datetime(2026, 10, 30, 12, 0, tzinfo=UTC)
    later = whole + timedelta(microseconds=1)

    assert canonical_timestamp_key(whole) == "2026-10-30T12:00:00.000000Z"
    assert canonical_timestamp_key(later) == "2026-10-30T12:00:00.000001Z"
    assert canonical_timestamp_key(whole) == whole.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    assert canonical_timestamp_key(whole) < canonical_timestamp_key(later)
    iso_whole = whole.isoformat().replace("+00:00", "Z")
    iso_later = later.isoformat().replace("+00:00", "Z")
    assert iso_whole == "2026-10-30T12:00:00Z"
    assert iso_whole > iso_later  # wrong order: "Z" sorts after "."


# Item codecs ---------------------------------------------------------------------------------


def _assert_dynamo_safe(item: Mapping[str, Any]) -> None:
    serializer = TypeSerializer()
    for value in item.values():
        serializer.serialize(value)  # rejects float and datetime


def test_quarantine_entry_item_round_trip() -> None:
    fenced = build_quarantine_entries(
        envelope(connector_version="gw/1", replay=True, replay_of="ing_" + "5" * 32),
        fence=IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True),
        now=RECEIVED + timedelta(microseconds=1),
    )
    quarantined = QuarantinedObservation(
        reason=QuarantineReason.METRIC_UNKNOWN,
        tenant_id=TENANT,
        device_id=DEVICE,
        component_id=COMPONENT,
        metric_key="nope",
        observed_at=OBSERVED,
        received_at=RECEIVED,
        source_event_id=None,
        detail="unknown metric",
        source_excerpt_json='{"metric_key":"nope"}',
        truncated=False,
    )
    from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome

    observation_rows = build_quarantine_entries(
        envelope(received_at=RECEIVED + timedelta(microseconds=3)),
        outcome=PipelineOutcome(written=None, quarantined=(quarantined,), counts={}),  # type: ignore[arg-type]
        now=RECEIVED + timedelta(microseconds=1),
    )

    for entry in (*fenced, *observation_rows):
        item = quarantine_entry_to_item(entry)
        _assert_dynamo_safe(item)
        assert {key: item[key] for key in ("PK", "SK", "entity_type")} == {
            "PK": f"QUARANTINE#{TENANT}",
            "SK": entry.entry_key,
            "entity_type": "telemetry_quarantine",
        }
        assert item["expires_at"] == math.ceil(entry.expires_at.timestamp())
        assert item["received_at"] == canonical_timestamp_key(entry.received_at)
        assert quarantine_entry_from_item(item) == entry


def test_ingest_state_items_round_trip_and_tolerate_missing_marks() -> None:
    full = ComponentIngestState(
        tenant_id=TENANT,
        component_id=COMPONENT,
        device_id=DEVICE,
        last_received_at=RECEIVED,
        last_ingested_at=RECEIVED + timedelta(seconds=1),
        last_observed_at=OBSERVED,
        last_observed_sequence=2**63 - 1,
    )
    device_state = DeviceIngestState(
        tenant_id=TENANT, device_id=DEVICE, last_received_at=RECEIVED, last_ingested_at=None
    )
    health = ConnectorHealth(
        tenant_id=TENANT,
        integration_account_id=ACCOUNT,
        last_received_at=RECEIVED,
        last_accepted_at=None,
        last_quarantined_at=RECEIVED,
        last_quarantine_reason="metric_unknown",
        last_fenced_at=None,
        last_fence_reason=None,
    )
    cases: list[tuple[Any, Callable[[Any], dict], Callable[[Mapping[str, Any]], Any], dict]] = [
        (
            full,
            component_ingest_state_to_item,
            component_ingest_state_from_item,
            {**KEYS.component_ingest_state(COMPONENT), "entity_type": "component_ingest_state"},
        ),
        (
            device_state,
            device_ingest_state_to_item,
            device_ingest_state_from_item,
            {**KEYS.device_ingest_state(DEVICE), "entity_type": "device_ingest_state"},
        ),
        (
            health,
            connector_health_to_item,
            connector_health_from_item,
            {**KEYS.connector_health(ACCOUNT), "entity_type": "connector_health"},
        ),
    ]

    for value, to_item, from_item, identity in cases:
        item = to_item(value)
        _assert_dynamo_safe(item)
        assert {key: item[key] for key in identity} == identity
        assert all(stored is not None for stored in item.values()), item
        assert from_item(item) == value

    assert component_ingest_state_to_item(full)["last_received_at"] == (
        "2026-10-30T12:00:00.000000Z"
    )
    minimal = {
        **KEYS.component_ingest_state(COMPONENT),
        "entity_type": "component_ingest_state",
        "tenant_id": TENANT,
        "component_id": COMPONENT,
        "device_id": DEVICE,
    }
    assert component_ingest_state_from_item(minimal) == ComponentIngestState(
        tenant_id=TENANT,
        component_id=COMPONENT,
        device_id=DEVICE,
        last_received_at=None,
        last_ingested_at=None,
        last_observed_at=None,
        last_observed_sequence=None,
    )


def test_quarantine_is_the_new_ttl_row() -> None:
    entry = build_quarantine_entries(
        envelope(),
        fence=IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True),
        now=RECEIVED,
    )[0]

    assert "expires_at" in quarantine_entry_to_item(entry)
    state = ComponentIngestState(
        tenant_id=TENANT,
        component_id=COMPONENT,
        device_id=DEVICE,
        last_received_at=RECEIVED,
        last_ingested_at=RECEIVED,
        last_observed_at=None,
        last_observed_sequence=None,
    )
    assert "expires_at" not in component_ingest_state_to_item(state)
    assert "expires_at" not in device_ingest_state_to_item(
        DeviceIngestState(
            tenant_id=TENANT, device_id=DEVICE, last_received_at=RECEIVED, last_ingested_at=None
        )
    )
    assert "expires_at" not in connector_health_to_item(
        ConnectorHealth(
            tenant_id=TENANT,
            integration_account_id=ACCOUNT,
            last_received_at=RECEIVED,
            last_accepted_at=None,
            last_quarantined_at=None,
            last_quarantine_reason=None,
            last_fenced_at=None,
            last_fence_reason=None,
        )
    )
