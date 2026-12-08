import json
import math
import re
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime, timedelta

from limnopulse_core.domain.ids import (
    require_canonical_id,
    require_device_id,
    require_safe_id,
)
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import (
    ABSENT_SEQUENCE,
    ABSENT_STRING,
    MAX_QUALITY_JSON_FIELD_BYTES,
    TELEMETRY_SCHEMA_VERSION,
    CanonicalObservation,
    require_telemetry_time,
)

OBSERVATION_MEASUREMENT = "observation_numeric"
OBSERVATION_TAG_KEYS = frozenset(
    {
        "asset_id",
        "component_id",
        "deployment_id",
        "device_id",
        "metric_key",
        "probe_id",
        "schema_version",
        "site_id",
        "tenant_id",
    }
)
OBSERVATION_REQUIRED_TAG_KEYS = OBSERVATION_TAG_KEYS - {"probe_id"}
OBSERVATION_FIELD_KEYS = frozenset(
    {
        "catalog_version",
        "delay_ms",
        "event_id",
        "ingested_at_ns",
        "integration_id",
        "quality_flags_json",
        "quality_policy_version",
        "quality_provenance_json",
        "quality_state",
        "received_at_ns",
        "sequence",
        "source_event_id",
        "source_type",
        "source_unit",
        "unit_mapping_version",
        "value",
    }
)
OBSERVATION_SCHEMA_VERSION = str(TELEMETRY_SCHEMA_VERSION)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _canonical_validator(prefix: str) -> Callable[[str], str]:
    return lambda value: require_canonical_id(value, prefix)


_TAG_ID_VALIDATORS: Mapping[str, Callable[[str], str]] = {
    "asset_id": _canonical_validator("ast"),
    "component_id": _canonical_validator("cmp"),
    "deployment_id": _canonical_validator("dep"),
    "device_id": require_device_id,
    "probe_id": _canonical_validator("prb"),
    "site_id": _canonical_validator("site"),
    "tenant_id": require_safe_id,
}


def observation_tags(o: CanonicalObservation) -> dict[str, str]:
    resolved = o.resolved
    tags = {
        "asset_id": resolved.asset_id,
        "component_id": resolved.component_id,
        "deployment_id": resolved.deployment_id,
        "device_id": resolved.device_id,
        "metric_key": o.observation.metric_key,
        "schema_version": OBSERVATION_SCHEMA_VERSION,
        "site_id": resolved.site_id,
        "tenant_id": resolved.tenant_id,
    }
    if resolved.probe_id is not None:
        tags["probe_id"] = resolved.probe_id
    return dict(sorted(tags.items()))


def validate_observation_tags(tags: Mapping[str, str]) -> None:
    """Cardinality guard: a closed allowlist of validated identity and ownership tags."""
    unknown = set(tags) - OBSERVATION_TAG_KEYS
    if unknown:
        raise ValueError(f"tags not allowed on {OBSERVATION_MEASUREMENT}: {sorted(unknown)}")
    missing = OBSERVATION_REQUIRED_TAG_KEYS - set(tags)
    if missing:
        raise ValueError(f"required tags missing: {sorted(missing)}")
    for key, value in tags.items():
        if not isinstance(value, str):
            raise ValueError(f"tag {key} must be a string")
        if key == "schema_version":
            if value != OBSERVATION_SCHEMA_VERSION:
                raise ValueError(f"schema_version tag must be {OBSERVATION_SCHEMA_VERSION!r}")
        elif key == "metric_key":
            if metric_definition(value) is None:
                raise ValueError(f"metric_key {value!r} is not in the metric catalog")
        else:
            _TAG_ID_VALIDATORS[key](value)


def _epoch_microseconds(value: datetime) -> int:
    return (require_telemetry_time(value) - _EPOCH) // _MICROSECOND


def _escape_key(value: str) -> str:
    return value.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def _format_string(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _format_float(value: float | int) -> str:
    if isinstance(value, bool):
        raise ValueError("boolean is not a numeric field value")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("float field values must be finite")
    return repr(number)


def _format_integer(value: int) -> str:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("integer field values must be int")
    if not _INT64_MIN <= value <= _INT64_MAX:
        raise ValueError("integer field value outside the signed 64-bit range")
    return f"{value}i"


def _quality_json(items: Iterable[str]) -> str:
    encoded = json.dumps([str(item) for item in items], separators=(",", ":"))
    if len(encoded.encode("utf-8")) > MAX_QUALITY_JSON_FIELD_BYTES:
        raise ValueError(f"quality JSON field exceeds {MAX_QUALITY_JSON_FIELD_BYTES} bytes")
    return encoded


def _line(measurement: str, tags: Mapping[str, str], fields: Mapping[str, str], ns: int) -> str:
    tag_set = ",".join(f"{_escape_key(k)}={_escape_key(v)}" for k, v in sorted(tags.items()))
    field_set = ",".join(f"{_escape_key(k)}={v}" for k, v in sorted(fields.items()))
    return f"{_escape_key(measurement)},{tag_set} {field_set} {ns}"


def encode_observation_line(o: CanonicalObservation) -> str:
    tags = observation_tags(o)
    validate_observation_tags(tags)
    measurement = o.observation
    observed_us = _epoch_microseconds(measurement.observed_at)
    received_us = _epoch_microseconds(o.source.received_at)
    ingested_us = _epoch_microseconds(o.delivery.ingested_at)
    integration_id = o.source.integration_id
    sequence = measurement.sequence
    fields = {
        "catalog_version": _format_string(o.mapping.catalog_version),
        "delay_ms": _format_integer((received_us - observed_us) // 1000),
        "event_id": _format_string(o.event_id),
        "ingested_at_ns": _format_integer(ingested_us * 1000),
        "integration_id": _format_string(
            ABSENT_STRING if integration_id is None else integration_id
        ),
        "quality_flags_json": _format_string(_quality_json(o.quality.flags)),
        "quality_policy_version": _format_string(o.mapping.quality_policy_version),
        "quality_provenance_json": _format_string(_quality_json(o.quality.provenance)),
        "quality_state": _format_string(str(o.quality.state)),
        "received_at_ns": _format_integer(received_us * 1000),
        "sequence": _format_integer(ABSENT_SEQUENCE if sequence is None else sequence),
        "source_event_id": _format_string(
            ABSENT_STRING if o.source_event_id is None else o.source_event_id
        ),
        "source_type": _format_string(str(o.source.source_type)),
        "source_unit": _format_string(measurement.source_unit),
        "unit_mapping_version": _format_string(o.mapping.unit_mapping_version),
        "value": _format_float(measurement.value),
    }
    return _line(OBSERVATION_MEASUREMENT, tags, fields, observed_us * 1000)


# C0 controls other than \n, \r and \t: JSON writes them as `\b`, `\f` or `\u00XX`, and
# Flux has none of those escapes.
_FLUX_REJECTED_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def flux_string_literal(value: str) -> str:
    """Build a lossless Flux string literal (P2 plan D19): unescaped JSON, every `$` as `\\x24`.

    The literal decodes to exactly `value` and never interpolates. A C0 control other than
    `\\n`, `\\r` and `\\t`, or a lone surrogate, cannot round-trip and raises `ValueError`.
    """
    control = _FLUX_REJECTED_CONTROL.search(value)
    if control is not None:
        raise ValueError(f"Flux string literal holds control character U+{ord(control[0]):04X}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError("Flux string literal is not valid Unicode text") from error
    return json.dumps(value, ensure_ascii=False).replace("$", "\\x24")
