"""P3-00 frozen contracts: constants, identifiers, models, the envelope, quarantine rows, audit
items, the condition -> enum table and the failure table."""

import dataclasses
import hashlib
import json
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import pytest
from pydantic import BaseModel, ValidationError

from limnopulse_api.api.v2.schemas import integrations as integration_schemas
from limnopulse_core.adapters.dynamodb_v2 import canonical_timestamp_key
from limnopulse_core.core.errors import (
    IngressMessageTooLarge,
    IngressQueueError,
    LimnopulseError,
)
from limnopulse_core.domain import ingestion, v2_common
from limnopulse_core.domain.devices_v2 import DeviceStatus
from limnopulse_core.domain.ids import (
    new_ingress_id,
    quarantine_entry_id,
    replay_ingress_id,
)
from limnopulse_core.domain.ingestion import (
    INGEST_METRICS,
    INGRESS_FAILURE_TABLE,
    TRANSPORT_PROVIDER_KEYS,
    ComponentIngestState,
    ComponentMark,
    ConnectorHealth,
    ConnectorMark,
    DeviceIngestState,
    DeviceMark,
    IngestMarks,
    IngestSourceObservation,
    IngressAdmissionDenied,
    IngressDefer,
    IngressDeferReason,
    IngressDenial,
    IngressEnvelope,
    IngressFailureCategory,
    IngressFence,
    IngressFenceReason,
    IngressMessageAction,
    IngressMessageOutcome,
    IngressQueueMessage,
    ProviderObservationBatch,
    QuarantineEntry,
    QuarantineEntryKind,
    QuarantineEntryStatus,
    QuarantinePage,
    SequenceEvent,
    TrustedIngress,
    bounded_excerpt,
    bucket_refill_per_second,
    build_quarantine_entries,
    build_trusted_context,
    classify_fence,
    ingest_audit_item,
    ingress_backoff_seconds,
    require_metric_labels,
    resolve_component_selectors,
)
from limnopulse_core.domain.integrations import (
    DeviceIntegrationStatus,
    IntegrationAccountStatus,
)
from limnopulse_core.domain.telemetry_v2 import (
    MAX_OBSERVATIONS_PER_BATCH,
    NormalizationVersions,
    QualityFlag,
    QuarantinedObservation,
    QuarantineReason,
    SourceObservation,
    SourceType,
    TrustedSourceContext,
)
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome, TelemetryPipeline
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    AUDIT,
    COMPONENT,
    DEFAULT_COMPONENT,
    DEVICE,
    IDENTITY_HASH,
    INGRESS,
    INTEGRATION,
    OBSERVED,
    OTHER_ACCOUNT,
    OTHER_COMPONENT,
    OTHER_DEVICE,
    OTHER_INTEGRATION,
    OTHER_TENANT,
    PROVIDER,
    RECEIVED,
    TENANT,
    canonical_observation,
    device,
    device_integration,
    envelope,
    envelope_of_message_bytes,
    ingress_message_bytes,
    integration_account,
    multibyte_envelope,
    source_observation,
)

EMOJI = "\U0001f600"


def _fields(model: type) -> set[str]:
    if dataclasses.is_dataclass(model):
        return {item.name for item in dataclasses.fields(model)}
    return {info.alias or name for name, info in model.model_fields.items()}


# Constants and identifiers -------------------------------------------------------------------


def test_every_constant_has_its_exact_value() -> None:
    assert ingestion.INGRESS_ENVELOPE_SCHEMA == "telemetry-ingress@1"
    assert dict(TRANSPORT_PROVIDER_KEYS) == {SourceType.MQTT: frozenset({"mqtt_direct"})}
    assert isinstance(TRANSPORT_PROVIDER_KEYS[SourceType.MQTT], frozenset)
    assert ingestion.MAX_INGEST_BODY_BYTES == 163_840
    assert ingestion.MAX_INGEST_OBSERVATIONS == 1_000 == MAX_OBSERVATIONS_PER_BATCH
    assert ingestion.MAX_INGEST_DISTINCT_COMPONENTS == 32
    assert ingestion.MAX_INGRESS_MESSAGE_BYTES == 262_144
    assert ingestion.INGRESS_SCHEMA_ATTRIBUTE_BYTES == 31
    assert ingestion.INGRESS_SCHEMA_ATTRIBUTE_BYTES == len("schema") + len("String") + len(
        "telemetry-ingress@1"
    )
    assert ingestion.MAX_ENVELOPE_EXCERPT_BYTES == 2_048
    assert ingestion.QUARANTINE_TTL == timedelta(days=14)
    assert ingestion.CONNECTOR_VERSION_PATTERN == r"^[\x21-\x7e]{1,64}$"
    assert ingestion.PERMANENT_VISIBILITY_SECONDS == 60
    assert ingestion.MAX_VISIBILITY_SECONDS == 43_200


def test_ingress_ids_use_their_prefix_and_are_random() -> None:
    ingresses = {new_ingress_id() for _ in range(32)}

    assert len(ingresses) == 32
    assert all(re.fullmatch(r"ing_[0-9a-f]{32}", item) for item in ingresses)


def test_quarantine_entry_id_is_deterministic() -> None:
    excerpt = '{"a":1}'
    expected = "qtn_a4d19b4d5542541689fd06db00b81bfc"
    discriminator = (
        f"limnopulse:quarantine:{INGRESS}:0:{hashlib.sha256(excerpt.encode()).hexdigest()}"
    )

    assert quarantine_entry_id(INGRESS, 0, excerpt) == expected
    assert expected == "qtn_" + uuid5(NAMESPACE_URL, discriminator).hex
    first, second = (quarantine_entry_id(INGRESS, 0, excerpt) for _ in range(2))
    assert first == second
    assert quarantine_entry_id(INGRESS, 1, excerpt) != expected
    assert quarantine_entry_id(INGRESS, -1, excerpt) != expected
    assert quarantine_entry_id(INGRESS, 0, '{"a":2}') != expected
    assert quarantine_entry_id("ing_" + "5" * 32, 0, excerpt) != expected


def test_replay_ingress_id_is_deterministic_over_the_sorted_group_keys() -> None:
    expected = "ing_6561872adeea5908a1df5fb6b651456e"

    assert replay_ingress_id(["a#1", "b#2"]) == expected
    assert replay_ingress_id(["b#2", "a#1"]) == expected
    assert replay_ingress_id(("a#1",)) != expected
    assert expected == "ing_" + uuid5(NAMESPACE_URL, "limnopulse:replay:a#1,b#2").hex


def test_queue_errors_are_application_errors() -> None:
    retryable = IngressQueueError("send failed", retryable=True)
    permanent = IngressQueueError("bad queue", retryable=False)
    too_large = IngressMessageTooLarge("envelope too large")

    assert isinstance(retryable, LimnopulseError) and retryable.retryable is True
    assert permanent.retryable is False
    assert isinstance(too_large, LimnopulseError)
    with pytest.raises(TypeError):
        IngressQueueError("positional retryable", True)  # type: ignore[misc]


# Enums and model shapes ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("enum", "values"),
    [
        (
            IngressFenceReason,
            {
                "identity_unresolved",
                "integration_mismatch",
                "integration_decommissioned",
                "account_revoked",
                "device_decommissioned",
                "payload_invalid",
                "payload_ownership_field",
            },
        ),
        (
            IngressDeferReason,
            {
                "integration_not_active",
                "account_not_active",
                "device_not_active",
                "credential_pending",
                "rate_limited",
            },
        ),
        (
            IngressAdmissionDenied,
            {
                "identity_unresolved",
                "integration_mismatch",
                "integration_inactive",
                "account_inactive",
                "device_inactive",
                "component_required",
                "component_invalid",
                "credential_inactive",
                "credential_mismatch",
            },
        ),
        (QuarantineEntryKind, {"observation", "fenced_observation", "fenced_message"}),
        (QuarantineEntryStatus, {"open", "replayed", "dismissed"}),
        (SequenceEvent, {"first", "contiguous", "gap", "regression", "duplicate", "late"}),
        (
            IngressFailureCategory,
            {
                "envelope_invalid",
                "fenced",
                "fenced_unverified",
                "deferred",
                "unexpected",
                "store_unavailable",
                "write_retryable",
                "write_permanent",
                "contract_violation",
                "processed",
                "rejected",
                "duplicate",
            },
        ),
        (IngressMessageAction, {"delete", "permanent", "backoff"}),
        (IngressMessageOutcome, {"processed", "fenced", "retry", "permanent", "dropped"}),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
def test_enum_value_sets_are_frozen(enum: type[StrEnum], values: set[str]) -> None:
    assert issubclass(enum, StrEnum)
    assert {item.value for item in enum} == values


VERSIONED = {"created_at", "updated_at", "version", "schema_version"}
MODEL_FIELDS: dict[type, set[str]] = {
    IngestSourceObservation: {
        "component_id",
        "metric_key",
        "value",
        "source_unit",
        "observed_at",
        "sequence",
        "source_event_id",
        "source_metadata",
    },
    ProviderObservationBatch: {"observations"},
    IngressEnvelope: {
        "schema",
        "ingress_id",
        "replay_of",
        "tenant_id",
        "integration_account_id",
        "provider_key",
        "external_identity_hash",
        "device_integration_id",
        "device_id",
        "source_type",
        "connector_version",
        "received_at",
        "replay",
        "mapping_versions",
        "observations",
    },
    QuarantineEntry: VERSIONED
    | {
        "tenant_id",
        "quarantine_id",
        "kind",
        "reason",
        "ingress_id",
        "replay_of",
        "integration_account_id",
        "provider_key",
        "external_identity_hash",
        "source_type",
        "connector_version",
        "device_integration_id",
        "device_id",
        "received_at",
        "mapping_versions",
        "observation",
        "source_observation_json",
        "envelope_excerpt_json",
        "truncated",
        "replayable",
        "status",
        "replayed_ingress_id",
        "expires_at",
    },
    QuarantinePage: {"entries", "next_after_sk"},
    IngestMarks: {
        "tenant_id",
        "device_id",
        "integration_account_id",
        "component_marks",
        "device_mark",
        "connector_mark",
    },
    ComponentMark: {"component_id", "received_at", "ingested_at", "observed_at", "sequence"},
    DeviceMark: {"received_at", "ingested_at"},
    ConnectorMark: {
        "received_at",
        "accepted_at",
        "quarantined_at",
        "quarantine_reason",
        "fenced_at",
        "fence_reason",
    },
    ComponentIngestState: {
        "tenant_id",
        "component_id",
        "device_id",
        "last_received_at",
        "last_ingested_at",
        "last_observed_at",
        "last_observed_sequence",
    },
    DeviceIngestState: {"tenant_id", "device_id", "last_received_at", "last_ingested_at"},
    ConnectorHealth: {
        "tenant_id",
        "integration_account_id",
        "last_received_at",
        "last_accepted_at",
        "last_quarantined_at",
        "last_quarantine_reason",
        "last_fenced_at",
        "last_fence_reason",
    },
    IngressFence: {"reason", "account_verified"},
    IngressDefer: {"reason"},
    IngressDenial: {"reason"},
    TrustedIngress: {"context", "observations"},
    IngressQueueMessage: {"message_id", "receipt_handle", "body", "receive_count", "sent_at"},
}


@pytest.mark.parametrize("model", list(MODEL_FIELDS), ids=lambda model: model.__name__)
def test_model_field_sets_are_frozen(model: type) -> None:
    assert _fields(model) == MODEL_FIELDS[model]


@pytest.mark.parametrize(
    "model",
    [model for model in MODEL_FIELDS if issubclass(model, BaseModel)],
    ids=lambda model: model.__name__,
)
def test_models_forbid_extra_fields(model: type[BaseModel]) -> None:
    assert model.model_config.get("extra") == "forbid"


@pytest.mark.parametrize(
    "model",
    [
        model
        for model in MODEL_FIELDS
        if model not in {IngestSourceObservation, ProviderObservationBatch}
    ],
    ids=lambda model: model.__name__,
)
def test_contract_values_are_frozen(model: type) -> None:
    if dataclasses.is_dataclass(model):
        assert model.__dataclass_params__.frozen  # type: ignore[attr-defined]
    else:
        assert model.model_config.get("frozen") is True


# Provider batch schema -----------------------------------------------------------------------


def _observation(**overrides: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "metric_key": "temperature",
        "value": 27.5,
        "source_unit": "C",
        "observed_at": "2026-10-30T11:59:00Z",
    }
    item.update(overrides)
    return item


def _batch(observations: list[dict[str, Any]], **overrides: Any) -> dict[str, Any]:
    return {"observations": observations, **overrides}


@pytest.mark.parametrize("count", [1, MAX_OBSERVATIONS_PER_BATCH])
def test_batch_accepts_one_to_one_thousand_observations(count: int) -> None:
    batch = ProviderObservationBatch.model_validate(_batch([_observation()] * count))

    assert len(batch.observations) == count
    assert batch.observations[0].component_id is None


@pytest.mark.parametrize("count", [0, MAX_OBSERVATIONS_PER_BATCH + 1])
def test_batch_rejects_empty_and_oversized_batches(count: int) -> None:
    with pytest.raises(ValidationError):
        ProviderObservationBatch.model_validate(_batch([_observation()] * count))


@pytest.mark.parametrize(
    "field", ["tenant_id", "site_id", "asset_id", "deployment_id", "pond_id", "device_id"]
)
def test_payload_ownership_fields_are_rejected_at_both_levels(field: str) -> None:
    with pytest.raises(ValidationError):
        ProviderObservationBatch.model_validate(_batch([_observation()], **{field: "x"}))
    with pytest.raises(ValidationError):
        ProviderObservationBatch.model_validate(_batch([_observation(**{field: "x"})]))


def _components(count: int) -> list[str]:
    return [f"cmp_{index:032x}" for index in range(count)]


def test_batch_accepts_thirty_two_distinct_components() -> None:
    observations = [_observation(component_id=item) for item in _components(32)]
    observations += [_observation(), _observation(component_id=_components(1)[0])]

    batch = ProviderObservationBatch.model_validate(_batch(observations))

    assert len({item.component_id for item in batch.observations} - {None}) == 32
    assert ingestion.MAX_INGEST_DISTINCT_COMPONENTS == 32


def test_batch_rejects_more_than_thirty_two_distinct_components() -> None:
    observations = [_observation(component_id=item) for item in _components(33)]
    body = json.dumps(_batch(observations))

    with pytest.raises(ValidationError) as exc_info:
        ProviderObservationBatch.model_validate_json(body)

    (error,) = exc_info.value.errors()
    assert error["type"] == "value_error"
    assert "at most 32 distinct component_id values" in error["msg"]


def test_external_identity_constants_moved_to_the_domain_layer() -> None:
    assert v2_common.EXTERNAL_IDENTITY_MAX_LENGTH == 512
    assert v2_common.EXTERNAL_IDENTITY_PATTERN == (
        r"^[^\s\x00-\x1f\x7f](?:[^\x00-\x1f\x7f]*[^\s\x00-\x1f\x7f])?$"
    )
    assert integration_schemas.EXTERNAL_IDENTITY_PATTERN is v2_common.EXTERNAL_IDENTITY_PATTERN
    assert (
        integration_schemas.EXTERNAL_IDENTITY_MAX_LENGTH == v2_common.EXTERNAL_IDENTITY_MAX_LENGTH
    )
    source = Path(v2_common.__file__).read_text(encoding="utf-8") + Path(
        ingestion.__file__
    ).read_text(encoding="utf-8")
    assert "limnopulse_api" not in source
    assert "limnopulse_core.adapters" not in source


@pytest.mark.parametrize(
    "overrides",
    [
        {"component_id": "cmp_" + "A" * 32},
        {"metric_key": ""},
        {"metric_key": "m" * 65},
        {"value": True},
        {"value": "1.0"},
        {"source_unit": "u" * 17},
        {"source_unit": "\x07"},
        {"observed_at": 1_700_000_000},
        {"observed_at": "2026-10-30T11:59:00"},
        {"observed_at": "2262-01-01T00:00:00Z"},
        {"observed_at": "2026-10-30T11:59:00.0000001Z"},
        {"sequence": -1},
        {"sequence": 2**63},
        {"source_event_id": ""},
        {"source_event_id": "e" * 129},
        {"source_metadata": {"serial": "1"}},
        {"source_metadata": {"firmware_version": "v" * 65}},
    ],
    ids=lambda overrides: next(iter(overrides)) + "-" + str(next(iter(overrides.values())))[:12],
)
def test_ingest_observations_reuse_the_source_observation_validators(
    overrides: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        ProviderObservationBatch.model_validate(_batch([_observation(**overrides)]))
    with pytest.raises(ValidationError):
        SourceObservation.model_validate(
            {**_observation(**overrides), "component_id": COMPONENT, **overrides}
        )


def test_ingest_observation_keeps_every_optional_field() -> None:
    raw = _observation(
        component_id=COMPONENT,
        sequence=7,
        source_event_id="evt-1",
        source_metadata={"firmware_version": "1.2.3"},
    )

    observation = ProviderObservationBatch.model_validate(_batch([raw])).observations[0]

    assert observation.component_id == COMPONENT
    assert observation.sequence == 7
    assert observation.source_event_id == "evt-1"
    assert dict(observation.source_metadata) == {"firmware_version": "1.2.3"}
    assert observation.observed_at == OBSERVED


# Envelope ------------------------------------------------------------------------------------


def test_envelope_serialization_is_compact_and_omits_defaults() -> None:
    message = envelope()

    text = message.to_json()
    payload = json.loads(text)

    assert text == json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    assert payload == {
        "schema": "telemetry-ingress@1",
        "ingress_id": INGRESS,
        "tenant_id": TENANT,
        "integration_account_id": ACCOUNT,
        "provider_key": PROVIDER,
        "external_identity_hash": IDENTITY_HASH,
        "device_integration_id": INTEGRATION,
        "device_id": DEVICE,
        "source_type": "mqtt",
        "received_at": "2026-10-30T12:00:00.000000Z",
        "mapping_versions": {
            "catalog_version": "metric-catalog@1",
            "unit_mapping_version": "unit-mapping@1",
            "quality_policy_version": "quality-policy@1",
        },
        "observations": [
            source_observation().model_dump(mode="json", exclude_none=True, exclude_defaults=True)
        ],
    }
    assert payload["observations"][0]["component_id"] == COMPONENT
    assert "source_metadata" not in payload["observations"][0]


def test_envelope_always_writes_the_three_mapping_versions_literally() -> None:
    text = envelope().to_json()

    for literal in (
        '"catalog_version":"metric-catalog@1"',
        '"unit_mapping_version":"unit-mapping@1"',
        '"quality_policy_version":"quality-policy@1"',
    ):
        assert literal in text


@pytest.mark.parametrize("version", ["!", "~" * 64, "gw/1.0+build.7"])
def test_envelope_accepts_printable_ascii_connector_versions(version: str) -> None:
    assert envelope(connector_version=version).connector_version == version


def test_envelope_round_trip_is_lossless_with_every_optional_field() -> None:
    message = envelope(
        replay_of="ing_" + "5" * 32,
        replay=True,
        connector_version="gw/1.0+build.7",
        received_at=datetime(2026, 10, 30, 12, 0, 0, 123456, tzinfo=UTC),
        mapping_versions=NormalizationVersions(catalog_version="metric-catalog@0"),
        observations=[
            source_observation(
                sequence=3,
                source_event_id="evt-1",
                source_metadata={"firmware_version": "fw " + EMOJI},
            ),
            source_observation(component_id=OTHER_COMPONENT, value=4),
        ],
    )

    text = message.to_json()
    parsed = IngressEnvelope.model_validate_json(text)

    assert parsed == message
    assert parsed.to_json() == text
    payload = json.loads(text)
    assert payload["replay"] is True
    assert payload["replay_of"] == "ing_" + "5" * 32
    assert payload["connector_version"] == "gw/1.0+build.7"
    assert payload["received_at"] == "2026-10-30T12:00:00.123456Z"
    assert payload["mapping_versions"]["unit_mapping_version"] == "unit-mapping@1"
    assert payload["observations"][1]["value"] == 4
    assert EMOJI in text


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema": "telemetry-ingress@2"},
        {"schema": None},
        {"ingress_id": "ing_" + "A" * 32},
        {"replay_of": "rpl_" + "5" * 32},
        {"external_identity_hash": "E" * 64},
        {"device_integration_id": "di-plain"},
        {"connector_version": "has space"},
        {"connector_version": ""},
        {"connector_version": "v\x7f"},
        {"connector_version": "v\u00e9"},
        {"connector_version": "v" * 65},
        {"observations": []},
        {"unexpected": 1},
    ],
    ids=lambda overrides: next(iter(overrides)),
)
def test_envelope_rejects_unknown_schema_and_bad_fields(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        envelope(**overrides)


def test_envelope_requires_its_schema_and_mapping_versions_on_the_wire() -> None:
    payload = json.loads(envelope().to_json())
    for field in ("schema", "mapping_versions"):
        broken = {key: value for key, value in payload.items() if key != field}
        with pytest.raises(ValidationError):
            IngressEnvelope.model_validate_json(json.dumps(broken))


def test_envelope_received_at_is_canonical_utc() -> None:
    offset = datetime.fromisoformat("2026-10-30T09:00:00-03:00")

    payload = json.loads(envelope(received_at=offset).to_json())

    assert payload["received_at"] == "2026-10-30T12:00:00.000000Z"
    assert envelope(received_at=offset).received_at == RECEIVED


def _largest_body(make: Callable[[int, int], str], count: int, max_pad: int) -> bytes:
    prefix = '{"observations":['

    def body(pad: int) -> bytes:
        observations = ",".join(make(index, pad) for index in range(count))
        return (prefix + observations + "]}").encode("utf-8")

    pad = 1
    assert len(body(pad)) <= ingestion.MAX_INGEST_BODY_BYTES
    while pad < max_pad and len(body(pad + 1)) <= ingestion.MAX_INGEST_BODY_BYTES:
        pad += 1
    return body(pad)


def _many_small(index: int, pad: int) -> str:
    # `1E15` and `.1Z` re-serialize longer; component_id is filled in by admission.
    return (
        '{"metric_key":"t","value":1E15,"source_unit":"C",'
        f'"observed_at":"2026-10-30T11:59:00.1Z","sequence":{index},'
        f'"source_event_id":"{"e" * pad}"}}'
    )


def _many_emoji(index: int, pad: int) -> str:
    return (
        '{"metric_key":"t","value":1E15,"source_unit":"C",'
        '"observed_at":"2026-10-30T11:59:00.1Z",'
        f'"source_metadata":{{"firmware_version":"{EMOJI * pad}"}}}}'
    )


def _every_field_at_max(index: int, pad: int) -> str:
    return (
        f'{{"metric_key":"{"m" * 64}","value":1E15,"source_unit":"{"u" * 16}",'
        '"observed_at":"2026-10-30T11:59:00.1Z","sequence":9223372036854775807,'
        f'"source_event_id":"{"e" * 128}",'
        f'"source_metadata":{{"firmware_version":"{EMOJI * pad}"}}}}'
    )


@pytest.mark.parametrize(
    ("make", "count", "max_pad"),
    [
        (_many_small, 1_000, 128),
        (_many_emoji, 1_000, 64),
        (_every_field_at_max, 300, 64),
    ],
    ids=["1000-small", "1000-emoji", "every-field-at-max"],
)
def test_largest_valid_body_never_exceeds_the_message_guard(
    make: Callable[[int, int], str], count: int, max_pad: int
) -> None:
    body = _largest_body(make, count, max_pad)
    batch = ProviderObservationBatch.model_validate_json(body)
    message = envelope(
        tenant_id="t" * 128,
        device_id="d" * 128,
        replay=True,
        replay_of="ing_" + "5" * 32,
        connector_version="v" * 64,
        observations=[
            SourceObservation.model_validate(
                {**item.model_dump(mode="json"), "component_id": COMPONENT}
            )
            for item in batch.observations
        ],
    )

    size = ingress_message_bytes(message)

    assert len(body) > ingestion.MAX_INGEST_BODY_BYTES - 4_096
    assert size == len(message.to_json().encode("utf-8")) + ingestion.INGRESS_SCHEMA_ATTRIBUTE_BYTES
    assert size <= ingestion.MAX_INGRESS_MESSAGE_BYTES


def test_kit_size_helpers_build_exact_envelopes() -> None:
    limit = ingestion.MAX_INGRESS_MESSAGE_BYTES

    for target in (limit, limit + 1):
        message = envelope_of_message_bytes(target)
        assert len(message.to_json().encode("utf-8")) + 31 == target
        assert len(message.observations) <= ingestion.MAX_INGEST_OBSERVATIONS
    multibyte = multibyte_envelope().to_json()
    assert len(multibyte) + 31 <= limit < len(multibyte.encode("utf-8")) + 31


def test_unicode_expansion_vector_stays_within_the_bound() -> None:
    body = _largest_body(_many_emoji, 1_000, 64)
    batch = ProviderObservationBatch.model_validate_json(body)
    message = envelope(
        observations=[
            SourceObservation.model_validate(
                {**item.model_dump(mode="json"), "component_id": COMPONENT}
            )
            for item in batch.observations
        ]
    )

    text = message.to_json()

    assert EMOJI in text and "\\ud83d" not in text
    assert ingress_message_bytes(message) <= ingestion.MAX_INGRESS_MESSAGE_BYTES


# Quarantine rows -----------------------------------------------------------------------------


def _quarantined(
    reason: QuarantineReason, source: dict[str, Any] | str, **overrides: Any
) -> QuarantinedObservation:
    if isinstance(source, str):
        excerpt, truncated = source, False
    else:
        excerpt, truncated = bounded_excerpt(source)
    payload: dict[str, Any] = {
        "reason": reason,
        "tenant_id": TENANT,
        "device_id": DEVICE,
        "component_id": COMPONENT,
        "metric_key": "temperature",
        "observed_at": OBSERVED,
        "received_at": RECEIVED,
        "source_event_id": None,
        "detail": "rejected",
        "source_excerpt_json": excerpt,
        "truncated": truncated,
    }
    payload.update(overrides)
    return QuarantinedObservation.model_validate(payload)


def _outcome(*quarantined: QuarantinedObservation) -> PipelineOutcome:
    return PipelineOutcome(
        written=None, quarantined=tuple(quarantined), counts=MappingProxyType({})
    )  # type: ignore[arg-type]


def test_quarantine_rows_for_normalizer_outcomes() -> None:
    source = source_observation().model_dump(mode="json")
    same = _quarantined(QuarantineReason.METRIC_UNKNOWN, source)
    again = _quarantined(QuarantineReason.UNIT_UNSUPPORTED, source)
    broken = _quarantined(QuarantineReason.VALUE_INVALID, '{"value":"NaN"}')
    cut = _quarantined(QuarantineReason.VALUE_INVALID, '"' + "x" * 100 + '"', truncated=True)
    message = envelope(replay_of="ing_" + "5" * 32, replay=True, connector_version="gw/1")
    now = RECEIVED + timedelta(minutes=1)

    rows = build_quarantine_entries(message, outcome=_outcome(same, again, broken, cut), now=now)

    assert [row.kind for row in rows] == [QuarantineEntryKind.OBSERVATION] * 4
    assert [row.reason for row in rows] == [
        "metric_unknown",
        "unit_unsupported",
        "value_invalid",
        "value_invalid",
    ]
    assert [row.quarantine_id for row in rows] == [
        quarantine_entry_id(INGRESS, 0, same.source_excerpt_json),
        quarantine_entry_id(INGRESS, 1, same.source_excerpt_json),
        quarantine_entry_id(INGRESS, 0, broken.source_excerpt_json),
        quarantine_entry_id(INGRESS, 0, cut.source_excerpt_json),
    ]
    assert [row.observation for row in rows] == [same, again, broken, cut]
    assert [row.source_observation_json for row in rows] == [
        item.source_excerpt_json for item in (same, again, broken, cut)
    ]
    assert [row.replayable for row in rows] == [True, True, False, False]
    assert [row.truncated for row in rows] == [False, False, False, True]
    for row in rows:
        assert row.tenant_id == TENANT
        assert row.ingress_id == INGRESS
        assert row.replay_of == "ing_" + "5" * 32
        assert row.integration_account_id == ACCOUNT
        assert row.provider_key == PROVIDER
        assert row.external_identity_hash == IDENTITY_HASH
        assert row.source_type == SourceType.MQTT
        assert row.connector_version == "gw/1"
        assert (row.device_integration_id, row.device_id) == (INTEGRATION, DEVICE)
        assert row.received_at == RECEIVED
        assert row.mapping_versions == message.mapping_versions
        assert row.envelope_excerpt_json is None
        assert row.status == QuarantineEntryStatus.OPEN
        assert row.replayed_ingress_id is None
        assert (row.created_at, row.updated_at, row.version) == (now, now, 1)
        assert row.expires_at == now + timedelta(days=14)
        assert row.entry_key == f"{canonical_timestamp_key(RECEIVED)}#{row.quarantine_id}"


def test_quarantine_rows_for_a_terminal_fence() -> None:
    first = source_observation()
    other = source_observation(component_id=OTHER_COMPONENT, sequence=4)
    message = envelope(observations=[first, first, other])
    fence = IngressFence(reason=IngressFenceReason.DEVICE_DECOMMISSIONED, account_verified=True)

    rows = build_quarantine_entries(message, fence=fence, now=RECEIVED)

    fenced = [row for row in rows if row.kind == QuarantineEntryKind.FENCED_OBSERVATION]
    (summary,) = [row for row in rows if row.kind == QuarantineEntryKind.FENCED_MESSAGE]
    assert len(rows) == 4
    assert {row.reason for row in rows} == {"fenced_device_decommissioned"}
    assert [
        SourceObservation.model_validate_json(row.source_observation_json) for row in fenced
    ] == [
        first,
        first,
        other,
    ]
    assert fenced[0].source_observation_json == fenced[1].source_observation_json
    assert [row.quarantine_id for row in fenced] == [
        quarantine_entry_id(INGRESS, 0, fenced[0].source_observation_json),
        quarantine_entry_id(INGRESS, 1, fenced[1].source_observation_json),
        quarantine_entry_id(INGRESS, 0, fenced[2].source_observation_json),
    ]
    assert all(row.replayable and not row.truncated and row.observation is None for row in fenced)
    assert all(row.envelope_excerpt_json is None for row in fenced)
    assert summary.envelope_excerpt_json == message.to_json()
    assert summary.quarantine_id == quarantine_entry_id(INGRESS, -1, message.to_json())
    assert summary.source_observation_json is None and summary.observation is None
    assert (summary.replayable, summary.truncated) == (False, False)
    assert len({row.quarantine_id for row in rows}) == 4


def _envelope_cut_inside_an_emoji() -> IngressEnvelope:
    observations = [
        source_observation(sequence=index, source_metadata={"firmware_version": EMOJI * 64})
        for index in range(12)
    ]
    for shift in range(256):
        message = envelope(
            tenant_id="t" * (1 + min(shift, 127)),
            device_id="d" * (1 + max(0, shift - 127)),
            observations=observations,
        )
        try:
            message.to_json().encode("utf-8")[:2_048].decode("utf-8")
        except UnicodeDecodeError:
            return message
    raise AssertionError("no layout puts byte 2048 inside a multi-byte character")


def test_fenced_message_excerpt_is_cut_on_a_utf8_boundary() -> None:
    message = _envelope_cut_inside_an_emoji()
    full = message.to_json().encode("utf-8")
    fence = IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)

    rows = build_quarantine_entries(message, fence=fence, now=RECEIVED)

    (summary,) = [row for row in rows if row.kind == QuarantineEntryKind.FENCED_MESSAGE]
    excerpt = summary.envelope_excerpt_json.encode("utf-8")
    assert len(full) > 2_048
    assert 2_048 - 4 < len(excerpt) < 2_048  # byte 2048 splits an emoji, so the cut backs off
    assert excerpt.decode("utf-8") == summary.envelope_excerpt_json
    assert full.startswith(excerpt)
    assert summary.truncated is True and summary.replayable is False


def test_unverified_fences_write_no_rows() -> None:
    fence = IngressFence(reason=IngressFenceReason.IDENTITY_UNRESOLVED, account_verified=False)

    assert build_quarantine_entries(envelope(), fence=fence, now=RECEIVED) == ()


def test_quarantine_builder_needs_exactly_one_input() -> None:
    fence = IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)
    with pytest.raises(ValueError):
        build_quarantine_entries(envelope(), now=RECEIVED)
    with pytest.raises(ValueError):
        build_quarantine_entries(envelope(), outcome=_outcome(), fence=fence, now=RECEIVED)


def test_quarantine_entry_enforces_the_replayable_rule_and_bounds() -> None:
    fence = IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)
    observation_row, summary = build_quarantine_entries(envelope(), fence=fence, now=RECEIVED)
    cut = build_quarantine_entries(
        envelope(),
        outcome=_outcome(
            _quarantined(QuarantineReason.VALUE_INVALID, '"' + "x" * 10 + '"', truncated=True)
        ),
        now=RECEIVED,
    )[0]

    def rebuild(row: QuarantineEntry, **changes: Any) -> None:
        QuarantineEntry.model_validate({**row.model_dump(), **changes})

    rebuild(observation_row)
    with pytest.raises(ValidationError):
        rebuild(summary, replayable=True)
    with pytest.raises(ValidationError):
        rebuild(observation_row, replayable=False)
    with pytest.raises(ValidationError):
        rebuild(observation_row, source_observation_json='{"value":1}')
    with pytest.raises(ValidationError):
        rebuild(cut, replayable=True)
    # Truncated but still parseable as a SourceObservation: the truncation alone forbids replay.
    parseable = observation_row.source_observation_json
    with pytest.raises(ValidationError):
        rebuild(observation_row, truncated=True)
    rebuild(observation_row, truncated=True, replayable=False, source_observation_json=parseable)
    with pytest.raises(ValidationError):
        rebuild(summary, envelope_excerpt_json='"' + "x" * 2_047 + '"')
    with pytest.raises(ValidationError):
        rebuild(observation_row, expires_at=RECEIVED + timedelta(days=15))
    with pytest.raises(ValidationError):
        rebuild(observation_row, quarantine_id="qtn_" + "Z" * 32)


# Audit items ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("action", "resource_type", "before", "after"),
    [
        ("integration_account.status_changed", "integration_account", "pending", "active"),
        ("device_integration.status_changed", "device_integration", "active", "error"),
    ],
)
def test_ingest_audit_item_layout(
    action: str, resource_type: str, before: str | None, after: str
) -> None:
    now = datetime(2026, 10, 30, 12, 0, 0, 5, tzinfo=UTC)

    item = ingest_audit_item(
        action=action,
        tenant_id=TENANT,
        resource_id=INTEGRATION,
        before_status=before,
        after_status=after,
        context=AUDIT,
        now=now,
    )

    event_id = item["event_id"]
    assert re.fullmatch(r"audit_[0-9a-f]{32}", event_id)
    assert item == {
        "PK": f"TENANT#{TENANT}#MONTH#2026-10",
        "SK": f"{now.isoformat()}#{event_id}",
        "entity_type": "audit_event",
        "event_id": event_id,
        "tenant_id": TENANT,
        "actor_type": "user",
        "actor_id": "user-1",
        "action": action,
        "resource_type": resource_type,
        "resource_id": INTEGRATION,
        "before_status": before,
        "after_status": after,
        "ip": "203.0.113.7",
        "user_agent": "kit",
        "created_at": now.isoformat(),
        "expires_at": int((now + timedelta(days=90)).timestamp()),
    }


def test_ingest_audit_item_refuses_unknown_actions() -> None:
    common: dict[str, Any] = {
        "tenant_id": TENANT,
        "resource_id": INTEGRATION,
        "before_status": None,
        "after_status": "active",
        "context": AUDIT,
        "now": RECEIVED,
    }
    for action in ("alert_rule.created", "ingest_credential.issued", "ingest_credential.revoked"):
        with pytest.raises(ValueError):
            ingest_audit_item(action=action, **common)
    first = ingest_audit_item(action="integration_account.status_changed", **common)
    second = ingest_audit_item(action="integration_account.status_changed", **common)
    assert first["event_id"] != second["event_id"]


# Condition -> enum table -----------------------------------------------------------------------


def _rows(case: dict[str, Any]) -> tuple[Any, Any, Any]:
    def build(name: str, factory: Callable[..., Any]) -> Any:
        if name not in case:
            return factory()
        return None if case[name] is None else factory(**case[name])

    return (
        build("integration", device_integration),
        build("account", integration_account),
        build("device", device),
    )


def _fence(reason: IngressFenceReason, verified: bool = True) -> IngressFence:
    return IngressFence(reason=reason, account_verified=verified)


FENCE_ROWS: list[tuple[str, dict[str, Any], dict[str, Any], object]] = [
    ("trusted", {}, {}, None),
    (
        "identity unresolved",
        {"integration": None},
        {},
        _fence(IngressFenceReason.IDENTITY_UNRESOLVED),
    ),
    (
        "identity unresolved, no account",
        {"integration": None, "account": None},
        {},
        _fence(IngressFenceReason.IDENTITY_UNRESOLVED, False),
    ),
    (
        "tenant mismatch",
        {},
        {"tenant_id": OTHER_TENANT},
        _fence(IngressFenceReason.INTEGRATION_MISMATCH, False),
    ),
    (
        "account mismatch",
        {},
        {"integration_account_id": OTHER_ACCOUNT},
        _fence(IngressFenceReason.INTEGRATION_MISMATCH, False),
    ),
    (
        "provider mismatch",
        {"integration": {"provider_key": "mqtt_other"}},
        {},
        _fence(IngressFenceReason.INTEGRATION_MISMATCH),
    ),
    (
        "integration id mismatch",
        {},
        {"device_integration_id": OTHER_INTEGRATION},
        _fence(IngressFenceReason.INTEGRATION_MISMATCH),
    ),
    (
        "device id mismatch",
        {},
        {"device_id": OTHER_DEVICE},
        _fence(IngressFenceReason.INTEGRATION_MISMATCH),
    ),
    (
        "integration decommissioned",
        {"integration": {"status": DeviceIntegrationStatus.DECOMMISSIONED}},
        {},
        _fence(IngressFenceReason.INTEGRATION_DECOMMISSIONED),
    ),
    (
        "integration provisioning",
        {"integration": {"status": DeviceIntegrationStatus.PROVISIONING}},
        {},
        IngressDefer(reason=IngressDeferReason.INTEGRATION_NOT_ACTIVE),
    ),
    (
        "integration error",
        {"integration": {"status": DeviceIntegrationStatus.ERROR}},
        {},
        IngressDefer(reason=IngressDeferReason.INTEGRATION_NOT_ACTIVE),
    ),
    (
        "account missing",
        {"account": None},
        {},
        _fence(IngressFenceReason.IDENTITY_UNRESOLVED, False),
    ),
    (
        "integration decommissioned, no account",
        {"integration": {"status": DeviceIntegrationStatus.DECOMMISSIONED}, "account": None},
        {},
        _fence(IngressFenceReason.INTEGRATION_DECOMMISSIONED, False),
    ),
    (
        "integration error, no account",
        {"integration": {"status": DeviceIntegrationStatus.ERROR}, "account": None},
        {},
        IngressDefer(reason=IngressDeferReason.INTEGRATION_NOT_ACTIVE),
    ),
    (
        "account of another tenant",
        {"account": {"tenant_id": OTHER_TENANT}},
        {},
        _fence(IngressFenceReason.IDENTITY_UNRESOLVED, False),
    ),
    (
        "account revoked",
        {"account": {"status": IntegrationAccountStatus.REVOKED}},
        {},
        _fence(IngressFenceReason.ACCOUNT_REVOKED),
    ),
    (
        "account not mqtt",
        {"account": {"provider_key": "vendor_cloud"}},
        {},
        _fence(IngressFenceReason.ACCOUNT_REVOKED),
    ),
    (
        "account pending",
        {"account": {"status": IntegrationAccountStatus.PENDING}},
        {},
        IngressDefer(reason=IngressDeferReason.ACCOUNT_NOT_ACTIVE),
    ),
    (
        "account error",
        {"account": {"status": IntegrationAccountStatus.ERROR}},
        {},
        IngressDefer(reason=IngressDeferReason.ACCOUNT_NOT_ACTIVE),
    ),
    ("device missing", {"device": None}, {}, _fence(IngressFenceReason.DEVICE_DECOMMISSIONED)),
    (
        "device decommissioned",
        {"device": {"status": DeviceStatus.DECOMMISSIONED}},
        {},
        _fence(IngressFenceReason.DEVICE_DECOMMISSIONED),
    ),
    (
        "device provisioning",
        {"device": {"status": DeviceStatus.PROVISIONING}},
        {},
        IngressDefer(reason=IngressDeferReason.DEVICE_NOT_ACTIVE),
    ),
    (
        "device suspended",
        {"device": {"status": DeviceStatus.SUSPENDED}},
        {},
        IngressDefer(reason=IngressDeferReason.DEVICE_NOT_ACTIVE),
    ),
    (
        "device of another tenant",
        {"device": {"tenant_id": OTHER_TENANT}},
        {},
        _fence(IngressFenceReason.DEVICE_DECOMMISSIONED),
    ),
    (
        "integration row inconsistent with the identity",
        {"integration": {"external_identity_hash": "e" * 64}},
        {},
        _fence(IngressFenceReason.IDENTITY_UNRESOLVED),
    ),
    (
        "integration before account",
        {
            "integration": {"status": DeviceIntegrationStatus.ERROR},
            "account": {"status": IntegrationAccountStatus.REVOKED},
        },
        {},
        IngressDefer(reason=IngressDeferReason.INTEGRATION_NOT_ACTIVE),
    ),
    (
        "account before device",
        {"account": {"status": IntegrationAccountStatus.PENDING}, "device": None},
        {},
        IngressDefer(reason=IngressDeferReason.ACCOUNT_NOT_ACTIVE),
    ),
]


@pytest.mark.parametrize(
    ("name", "case", "forged", "expected"), FENCE_ROWS, ids=[row[0] for row in FENCE_ROWS]
)
def test_fence_condition_table(
    name: str, case: dict[str, Any], forged: dict[str, Any], expected: object
) -> None:
    integration, account, found_device = _rows(case)

    assert classify_fence(envelope(**forged), integration, account, found_device) == expected


def _ingest_observations(*component_ids: str | None) -> list[IngestSourceObservation]:
    return [
        IngestSourceObservation.model_validate(
            _observation() if item is None else _observation(component_id=item)
        )
        for item in component_ids
    ]


def test_component_selectors_fill_the_default() -> None:
    resolved = resolve_component_selectors(
        _ingest_observations(COMPONENT, None, COMPONENT),
        default_component_id=DEFAULT_COMPONENT,
        active_component_ids={COMPONENT, DEFAULT_COMPONENT},
    )

    assert resolved == (COMPONENT, DEFAULT_COMPONENT, COMPONENT)


@pytest.mark.parametrize(
    ("component_ids", "active", "expected"),
    [
        (
            (COMPONENT, OTHER_COMPONENT),
            {COMPONENT, DEFAULT_COMPONENT},
            IngressDenial(reason=IngressAdmissionDenied.COMPONENT_INVALID),
        ),
        (
            (COMPONENT, None),
            {COMPONENT},
            IngressDenial(reason=IngressAdmissionDenied.COMPONENT_REQUIRED),
        ),
        (
            (COMPONENT, OTHER_COMPONENT, None),
            {COMPONENT},
            IngressDenial(reason=IngressAdmissionDenied.COMPONENT_INVALID),
        ),
        (
            (None, OTHER_COMPONENT),
            {COMPONENT},
            IngressDenial(reason=IngressAdmissionDenied.COMPONENT_REQUIRED),
        ),
    ],
    ids=["invalid", "required", "first-invalid-wins", "first-required-wins"],
)
def test_component_selector_denials(
    component_ids: tuple[str | None, ...], active: set[str], expected: IngressDenial
) -> None:
    resolved = resolve_component_selectors(
        _ingest_observations(*component_ids),
        default_component_id=DEFAULT_COMPONENT,
        active_component_ids=active,
    )

    assert resolved == expected


def test_trusted_context_comes_from_the_resolved_integration_and_the_envelope() -> None:
    message = envelope(
        replay=True,
        replay_of="ing_" + "5" * 32,
        connector_version="gw/2",
        mapping_versions=NormalizationVersions(quality_policy_version="quality-policy@0"),
    )

    resolved = device_integration(
        tenant_id=OTHER_TENANT,
        device_id=OTHER_DEVICE,
        device_integration_id=OTHER_INTEGRATION,
        provider_key="mqtt_other",
    )

    context = build_trusted_context(message, resolved)

    assert context == TrustedSourceContext(
        tenant_id=OTHER_TENANT,
        device_id=OTHER_DEVICE,
        integration_id=OTHER_INTEGRATION,
        integration_type="mqtt_other",
        source_type=SourceType.MQTT,
        connector_version="gw/2",
        received_at=RECEIVED,
        replay=True,
        mapping_versions=NormalizationVersions(quality_policy_version="quality-policy@0"),
    )


# Limiter shape, failure table and metrics -----------------------------------------------------


def test_bucket_refill_is_per_minute_over_sixty() -> None:
    assert bucket_refill_per_second(120) == 2.0
    assert bucket_refill_per_second(60) == 1.0
    assert bucket_refill_per_second(1) == pytest.approx(1 / 60)


def test_failure_table_is_frozen() -> None:
    category = IngressFailureCategory
    outcome = IngressMessageOutcome
    action = IngressMessageAction

    assert dict(INGRESS_FAILURE_TABLE) == {
        category.ENVELOPE_INVALID: (outcome.PERMANENT, action.PERMANENT),
        category.FENCED: (outcome.FENCED, action.DELETE),
        category.FENCED_UNVERIFIED: (outcome.PERMANENT, action.PERMANENT),
        category.DEFERRED: (outcome.RETRY, action.BACKOFF),
        category.UNEXPECTED: (outcome.RETRY, action.BACKOFF),
        category.STORE_UNAVAILABLE: (outcome.RETRY, action.BACKOFF),
        category.WRITE_RETRYABLE: (outcome.RETRY, action.BACKOFF),
        category.WRITE_PERMANENT: (outcome.PERMANENT, action.PERMANENT),
        category.CONTRACT_VIOLATION: (outcome.PERMANENT, action.PERMANENT),
        category.PROCESSED: (outcome.PROCESSED, action.DELETE),
        category.REJECTED: (outcome.DROPPED, action.DELETE),
        category.DUPLICATE: (outcome.PROCESSED, action.DELETE),
    }


@pytest.mark.parametrize(
    ("receive_count", "draw", "base", "cap", "expected"),
    [
        (1, 1.0, 30, 900, 30),
        (2, 1.0, 30, 900, 60),
        (5, 1.0, 30, 900, 480),
        (6, 1.0, 30, 900, 900),
        (500, 1.0, 30, 900, 900),
        (1, 0.5, 30, 900, 15),
        (1, 0.01, 30, 900, 1),
        (3, 0.0, 30, 900, 1),
        (2, 0.333, 30, 900, 20),
        (10, 1.0, 900, 43_200, 43_200),
        (10, 1.0, 900, 50_000, 43_200),
    ],
)
def test_backoff_is_full_jitter_and_clamped(
    receive_count: int, draw: float, base: int, cap: int, expected: int
) -> None:
    assert (
        ingress_backoff_seconds(receive_count, base=base, cap=cap, random=lambda: draw) == expected
    )


def test_backoff_defaults_are_thirty_and_nine_hundred() -> None:
    assert ingress_backoff_seconds(1, random=lambda: 1.0) == 30
    assert ingress_backoff_seconds(9, random=lambda: 1.0) == 900


EXPECTED_METRICS = {
    "ingest_admission_denied_total": {"reason": {item.value for item in IngressAdmissionDenied}},
    "ingress_messages_total": {
        "outcome": {"processed", "fenced", "retry", "permanent", "dropped"},
        "category": {item.value for item in IngressFailureCategory},
    },
    "ingress_observations_total": {"result": {"accepted", "quarantined"}},
    "ingress_quarantined_total": {"reason": {item.value for item in QuarantineReason}},
    "ingress_fenced_total": {"reason": {item.value for item in IngressFenceReason}},
    "ingress_deferred_total": {"reason": {item.value for item in IngressDeferReason}},
    "ingress_quality_flags_total": {"flag": {item.value for item in QualityFlag}},
    "ingress_sequence_events_total": {"event": {item.value for item in SequenceEvent}},
    "ingress_write_failures_total": {"retryable": {"true", "false"}},
    "ingress_normalization_duration_seconds": {},
    "ingress_queue_age_seconds": {},
    "ingress_dlq_redriven_total": {"result": {"redriven", "failed"}},
    "ingress_quarantine_replayed_total": {"result": {"replayed", "skipped", "failed"}},
}


def test_metric_names_and_label_values_are_closed() -> None:
    assert {
        name: {label: set(values) for label, values in labels.items()}
        for name, labels in INGEST_METRICS.items()
    } == EXPECTED_METRICS


def test_require_metric_labels_accepts_only_closed_values() -> None:
    require_metric_labels("ingress_fenced_total", {"reason": "account_revoked"})
    require_metric_labels("ingress_queue_age_seconds", {})
    require_metric_labels(
        "ingress_messages_total", {"outcome": "retry", "category": "store_unavailable"}
    )

    for name, labels in [
        ("ingest_unknown_total", {}),
        ("ingress_fenced_total", {}),
        ("ingress_fenced_total", {"reason": "tenant-a"}),
        ("ingress_fenced_total", {"reason": "account_revoked", "tenant_id": TENANT}),
        ("ingress_queue_age_seconds", {"device_id": DEVICE}),
        ("ingress_messages_total", {"outcome": "retry"}),
    ]:
        with pytest.raises(ValueError):
            require_metric_labels(name, labels)


# PipelineOutcome.accepted ----------------------------------------------------------------------


def test_pipeline_outcome_accepted_is_additive_and_last() -> None:
    fields = dataclasses.fields(PipelineOutcome)

    assert [item.name for item in fields] == ["written", "quarantined", "counts", "accepted"]
    legacy = PipelineOutcome(written=None, quarantined=(), counts=MappingProxyType({}))  # type: ignore[arg-type]
    assert legacy.accepted == ()


@pytest.mark.asyncio
async def test_pipeline_reports_the_accepted_observations() -> None:
    accepted = (canonical_observation(sequence=1), canonical_observation(metric_key="ph"))

    class _Normalizer:
        async def normalize(self, context: TrustedSourceContext, observations: Any) -> Any:
            from limnopulse_core.domain.telemetry_v2 import NormalizationResult

            return NormalizationResult(accepted=accepted, quarantined=())

    class _Writer:
        def __init__(self) -> None:
            self.written: tuple[Any, ...] = ()

        async def write(self, observations: Any) -> str:
            self.written = tuple(observations)
            return "written"

    writer = _Writer()
    pipeline = TelemetryPipeline(normalizer=_Normalizer(), write_service=writer)  # type: ignore[arg-type]

    outcome = await pipeline.ingest(
        build_trusted_context(envelope(), device_integration()), [source_observation()]
    )

    assert outcome.accepted == accepted == writer.written
    assert outcome.written == "written"
    assert outcome.counts["accepted"] == 2
