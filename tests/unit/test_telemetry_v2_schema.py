import json
import math
import random
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from limnopulse_core.domain.ids import (
    asset_id_for_legacy_pond,
    default_component_id_for_legacy_device,
    default_probe_profile_id_for_legacy_device,
    default_site_id,
    deployment_id_for_legacy_device,
)
from limnopulse_core.domain.telemetry_v2 import (
    MAX_TELEMETRY_TIME,
    MIN_TELEMETRY_TIME,
    CanonicalObservation,
    MetricValueType,
    NormalizationVersions,
    ObservationDelivery,
    ObservationMeasurement,
    ObservationQuality,
    ObservationResolution,
    ObservationSource,
    QualityFlag,
    QualityProvenance,
    QualityState,
    SourceType,
    observation_event_id,
)
from limnopulse_core.domain.telemetry_v2_schema import (
    OBSERVATION_FIELD_KEYS,
    OBSERVATION_MEASUREMENT,
    OBSERVATION_REQUIRED_TAG_KEYS,
    OBSERVATION_TAG_KEYS,
    encode_observation_line,
    flux_string_literal,
    observation_tags,
    validate_observation_tags,
)

TENANT = "tnt_local_001"
DEVICE = "local-device-001"
POND = "pond_local_001"
SITE = default_site_id(TENANT)
ASSET = asset_id_for_legacy_pond(TENANT, POND)
COMPONENT = default_component_id_for_legacy_device(TENANT, DEVICE)
DEPLOYMENT = deployment_id_for_legacy_device(TENANT, DEVICE)
PROBE = default_probe_profile_id_for_legacy_device(TENANT, DEVICE)
NATIVE_COMPONENT = "cmp_" + "c" * 32
INTEGRATION = "di_" + "a" * 32
OBSERVED = datetime(2026, 7, 9, 12, 0, tzinfo=UTC)
OBSERVED_NS = 1_783_598_400_000_000_000
BASE_PROVENANCE = (QualityProvenance.SCHEMA_VALIDATION, QualityProvenance.UNIT_MAPPING)

UNITS = {
    "water.temperature": ("degC", MetricValueType.FLOAT),
    "water.ph": ("pH", MetricValueType.FLOAT),
    "water.dissolved_oxygen": ("mg/L", MetricValueType.FLOAT),
    "water.turbidity": ("NTU", MetricValueType.FLOAT),
    "water.salinity": ("ppt", MetricValueType.FLOAT),
    "device.battery_voltage": ("V", MetricValueType.FLOAT),
    "device.rssi": ("dBm", MetricValueType.INTEGER),
}


def observation(
    metric_key: str = "water.temperature",
    value: float = 25.1,
    *,
    tenant_id: str = TENANT,
    device_id: str = DEVICE,
    component_id: str | None = None,
    asset_id: str = ASSET,
    probe_id: str | None = PROBE,
    observed_at: datetime = OBSERVED,
    received_at: datetime | None = None,
    ingested_at: datetime | None = None,
    sequence: int | None = 1,
    source_unit: str | None = None,
    source_type: SourceType = SourceType.MQTT,
    integration_id: str | None = None,
    source_event_id: str | None = None,
    state: QualityState = QualityState.VALID,
    flags: tuple[QualityFlag, ...] = (),
    provenance: tuple[QualityProvenance, ...] = BASE_PROVENANCE,
) -> CanonicalObservation:
    component_id = component_id or default_component_id_for_legacy_device(tenant_id, device_id)
    canonical_unit, value_type = UNITS[metric_key]
    received_at = received_at or observed_at + timedelta(seconds=2, milliseconds=500)
    ingested_at = ingested_at or observed_at + timedelta(seconds=3)
    return CanonicalObservation(
        schema_version=2,
        event_id=observation_event_id(tenant_id, component_id, metric_key, observed_at),
        source_event_id=source_event_id,
        source=ObservationSource(
            integration_id=integration_id,
            integration_type="local.mqtt",
            source_type=source_type,
            connector_version=None,
            received_at=received_at,
        ),
        resolved=ObservationResolution(
            tenant_id=tenant_id,
            site_id=default_site_id(tenant_id),
            asset_id=asset_id,
            deployment_id=deployment_id_for_legacy_device(tenant_id, device_id),
            device_id=device_id,
            component_id=component_id,
            probe_id=probe_id,
        ),
        observation=ObservationMeasurement(
            metric_key=metric_key,
            value=value,
            value_type=value_type,
            source_unit=source_unit or canonical_unit,
            canonical_unit=canonical_unit,
            observed_at=observed_at,
            sequence=sequence,
        ),
        delivery=ObservationDelivery(
            ingested_at=ingested_at,
            delayed=QualityFlag.DELAYED in flags,
            replay=QualityFlag.REPLAY in flags,
        ),
        quality=ObservationQuality(
            state=state, flags=flags, confidence=None, provenance=provenance
        ),
        mapping=NormalizationVersions(),
        source_metadata={},
    )


def replace_measurement(item: CanonicalObservation, **update: object) -> CanonicalObservation:
    return item.model_copy(update={"observation": item.observation.model_copy(update=update)})


def tags_of(line: str) -> dict[str, str]:
    series = line.split(" ", 1)[0]
    return dict(pair.split("=", 1) for pair in series.split(",")[1:])


# --- names ----------------------------------------------------------------------------------


def test_schema_names_are_frozen() -> None:
    assert OBSERVATION_MEASUREMENT == "observation_numeric"
    assert set(OBSERVATION_TAG_KEYS) == {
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
    assert set(OBSERVATION_REQUIRED_TAG_KEYS) == set(OBSERVATION_TAG_KEYS) - {"probe_id"}
    assert set(OBSERVATION_FIELD_KEYS) == {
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


def test_identity_free_fields_are_never_tags() -> None:
    never_tags = {
        "event_id",
        "source_event_id",
        "integration_id",
        "firmware_version",
        "quality_state",
        "quality_flags_json",
        "quality_provenance_json",
        "source_type",
        "connector_version",
    }
    assert not never_tags & set(OBSERVATION_TAG_KEYS)


# --- observation_numeric line protocol ------------------------------------------------------


def test_encode_observation_line_matches_hand_written_golden() -> None:
    event_id = observation_event_id(TENANT, COMPONENT, "water.temperature", OBSERVED)
    expected = (
        "observation_numeric,"
        f"asset_id={ASSET},component_id={COMPONENT},deployment_id={DEPLOYMENT},"
        f"device_id={DEVICE},metric_key=water.temperature,probe_id={PROBE},"
        f"schema_version=2,site_id={SITE},tenant_id={TENANT} "
        'catalog_version="metric-catalog@1",delay_ms=2500i,'
        f'event_id="{event_id}",ingested_at_ns=1783598403000000000i,integration_id="",'
        'quality_flags_json="[]",quality_policy_version="quality-policy@1",'
        'quality_provenance_json="[\\"schema_validation\\",\\"unit_mapping\\"]",'
        'quality_state="valid",received_at_ns=1783598402500000000i,sequence=1i,'
        'source_event_id="",source_type="mqtt",source_unit="degC",'
        'unit_mapping_version="unit-mapping@1",value=25.1 '
        f"{OBSERVED_NS}"
    )

    line = encode_observation_line(observation())

    assert line == expected
    assert not line.endswith("\n")
    assert "\n" not in line


def test_encode_observation_line_writes_present_optionals() -> None:
    line = encode_observation_line(
        observation(
            sequence=0,
            integration_id=INTEGRATION,
            source_event_id="evt-7",
            source_type=SourceType.HTTPS,
        )
    )
    assert ",sequence=0i," in line
    assert f',integration_id="{INTEGRATION}",' in line
    assert ',source_event_id="evt-7",' in line
    assert ',source_type="https",' in line


def test_encode_observation_line_writes_sentinels_for_absent_optionals() -> None:
    line = encode_observation_line(
        observation(probe_id=None, sequence=None, integration_id=None, source_event_id=None)
    )
    series, fields, timestamp = line.split(" ")

    assert "probe_id" not in series
    assert set(tags_of(line)) == set(OBSERVATION_REQUIRED_TAG_KEYS)
    assert ",sequence=-1i," in f",{fields},"
    assert ',integration_id="",' in f",{fields},"
    assert ',source_event_id="",' in f",{fields},"
    unquoted = re.sub(r'"(?:[^"\\]|\\.)*"', '""', fields)
    assert [pair.split("=", 1)[0] for pair in unquoted.split(",")] == sorted(OBSERVATION_FIELD_KEYS)
    assert timestamp == str(OBSERVED_NS)


@pytest.mark.parametrize(
    ("metric_key", "value", "encoded"),
    [
        ("device.rssi", -67.0, "value=-67.0"),
        ("water.temperature", 25.0, "value=25.0"),
        ("device.battery_voltage", 4.82, "value=4.82"),
        ("water.dissolved_oxygen", 1e-05, "value=1e-05"),
        ("water.turbidity", 0.0, "value=0.0"),
    ],
)
def test_value_is_always_a_repr_float(metric_key, value, encoded) -> None:
    line = encode_observation_line(observation(metric_key, value))
    assert line.split(" ")[1].endswith(f",{encoded}")


def test_time_is_integer_microseconds_times_one_thousand() -> None:
    last = MAX_TELEMETRY_TIME - timedelta(microseconds=1)
    item = observation(
        observed_at=last,
        received_at=last,
        ingested_at=last,
    )
    expected_ns = ((last - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)) * 1000

    line = encode_observation_line(item)

    assert expected_ns == 9_214_646_399_999_999_000
    assert line.endswith(f" {expected_ns}")
    assert f",received_at_ns={expected_ns}i," in line
    assert f",ingested_at_ns={expected_ns}i," in line
    assert ",delay_ms=0i," in line


def test_sub_second_time_is_exact() -> None:
    observed = OBSERVED + timedelta(microseconds=123_456)
    line = encode_observation_line(observation(observed_at=observed))
    assert line.endswith(" 1783598400123456000")


def test_minimum_time_encodes_as_zero() -> None:
    line = encode_observation_line(
        observation(
            observed_at=MIN_TELEMETRY_TIME,
            received_at=MIN_TELEMETRY_TIME,
            ingested_at=MIN_TELEMETRY_TIME,
        )
    )
    assert line.endswith(" 0")
    assert ",received_at_ns=0i," in line


def test_delay_ms_uses_floor_division_of_microseconds() -> None:
    late = observation(received_at=OBSERVED + timedelta(microseconds=2_999))
    early = observation(received_at=OBSERVED - timedelta(microseconds=1_500))
    assert ",delay_ms=2i," in encode_observation_line(late)
    assert ",delay_ms=-2i," in encode_observation_line(early)


def test_quality_json_fields_are_compact_arrays() -> None:
    line = encode_observation_line(
        observation(
            state=QualityState.OUT_OF_RANGE,
            flags=(QualityFlag.CLOCK_SKEW_FUTURE, QualityFlag.DELAYED, QualityFlag.REPLAY),
            provenance=(
                QualityProvenance.SCHEMA_VALIDATION,
                QualityProvenance.UNIT_MAPPING,
                QualityProvenance.PLAUSIBLE_RANGE,
                QualityProvenance.CLOCK_SKEW,
                QualityProvenance.TIMELINESS,
                QualityProvenance.REPLAY,
            ),
        )
    )
    assert (',quality_flags_json="[\\"clock_skew_future\\",\\"delayed\\",\\"replay\\"]",') in line
    assert (
        ',quality_provenance_json="[\\"schema_validation\\",\\"unit_mapping\\",'
        '\\"plausible_range\\",\\"clock_skew\\",\\"timeliness\\",\\"replay\\"]",'
    ) in line
    assert ',quality_state="out_of_range",' in line


def test_string_fields_escape_backslash_and_quote() -> None:
    item = observation(source_event_id='ev"t\\1')
    item = replace_measurement(item, source_unit='a"b\\c')

    line = encode_observation_line(item)

    assert ',source_event_id="ev\\"t\\\\1",' in line
    assert ',source_unit="a\\"b\\\\c",' in line


def test_integers_outside_signed_64_bit_range_are_rejected() -> None:
    maximum = replace_measurement(observation(), sequence=2**63 - 1)
    assert ",sequence=9223372036854775807i," in encode_observation_line(maximum)

    for sequence in (2**63, -(2**63) - 1):
        with pytest.raises(ValueError):
            encode_observation_line(replace_measurement(observation(), sequence=sequence))


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_non_finite_values_are_rejected(value) -> None:
    with pytest.raises(ValueError):
        encode_observation_line(replace_measurement(observation(), value=value))


def _with_quality(item: CanonicalObservation, **update: object) -> CanonicalObservation:
    return item.model_copy(update={"quality": item.quality.model_copy(update=update)})


def test_quality_json_over_512_bytes_is_rejected() -> None:
    oversized_flags = tuple(sorted(QualityFlag)) * 8
    oversized_provenance = tuple(QualityProvenance) * 8
    assert len(json.dumps([flag.value for flag in oversized_flags], separators=(",", ":"))) > 512
    assert (
        len(json.dumps([item.value for item in oversized_provenance], separators=(",", ":"))) > 512
    )

    # The encoder serializes the tuples exactly as given (defense in depth); the byte bound is the
    # rejection reason, not ordering or uniqueness.
    with pytest.raises(ValueError, match="512"):
        encode_observation_line(_with_quality(observation(), flags=oversized_flags))
    with pytest.raises(ValueError, match="512"):
        encode_observation_line(_with_quality(observation(), provenance=oversized_provenance))


@pytest.mark.parametrize(
    "moment",
    [MIN_TELEMETRY_TIME - timedelta(microseconds=1), MAX_TELEMETRY_TIME],
)
@pytest.mark.parametrize("target", ["observed_at", "received_at", "ingested_at"])
def test_datetimes_outside_telemetry_range_are_rejected(target, moment) -> None:
    item = observation()
    if target == "observed_at":
        item = replace_measurement(item, observed_at=moment)
    elif target == "received_at":
        item = item.model_copy(
            update={"source": item.source.model_copy(update={"received_at": moment})}
        )
    else:
        item = item.model_copy(
            update={"delivery": item.delivery.model_copy(update={"ingested_at": moment})}
        )

    with pytest.raises(ValueError):
        encode_observation_line(item)


# --- cardinality guard ----------------------------------------------------------------------


def test_observation_tags_are_identity_and_ownership_only() -> None:
    assert observation_tags(observation()) == {
        "asset_id": ASSET,
        "component_id": COMPONENT,
        "deployment_id": DEPLOYMENT,
        "device_id": DEVICE,
        "metric_key": "water.temperature",
        "probe_id": PROBE,
        "schema_version": "2",
        "site_id": SITE,
        "tenant_id": TENANT,
    }
    assert "probe_id" not in observation_tags(observation(probe_id=None))


@pytest.mark.parametrize(
    "resolved_update",
    [
        {"component_id": "prb_" + "1" * 32},
        {"tenant_id": "bad tenant"},
        {"asset_id": "site_" + "1" * 32},
    ],
)
def test_encoder_applies_the_cardinality_guard(resolved_update) -> None:
    item = observation()
    item = item.model_copy(update={"resolved": item.resolved.model_copy(update=resolved_update)})
    with pytest.raises(ValueError):
        encode_observation_line(item)


def test_encoder_rejects_non_catalog_metric() -> None:
    with pytest.raises(ValueError):
        encode_observation_line(replace_measurement(observation(), metric_key="water.chlorophyll"))


def test_native_probe_tags_pass_the_guard() -> None:
    tags = observation_tags(observation(component_id=NATIVE_COMPONENT, probe_id="prb_" + "f" * 32))
    validate_observation_tags(tags)
    assert tags["component_id"] == NATIVE_COMPONENT


def test_valid_tags_pass_the_guard() -> None:
    validate_observation_tags(observation_tags(observation()))
    validate_observation_tags(observation_tags(observation(probe_id=None)))
    validate_observation_tags({**observation_tags(observation()), "device_id": "dev_" + "d" * 32})


@pytest.mark.parametrize(
    "extra",
    [
        "quality_state",
        "source_type",
        "event_id",
        "source_event_id",
        "integration_id",
        "firmware_version",
        "connector_version",
        "pond_id",
        "unknown",
    ],
)
def test_guard_rejects_unknown_tags(extra) -> None:
    with pytest.raises(ValueError):
        validate_observation_tags({**observation_tags(observation()), extra: "x"})


@pytest.mark.parametrize(
    "missing",
    [
        "asset_id",
        "component_id",
        "deployment_id",
        "device_id",
        "metric_key",
        "schema_version",
        "site_id",
        "tenant_id",
    ],
)
def test_guard_rejects_missing_required_tags(missing) -> None:
    tags = observation_tags(observation())
    del tags[missing]
    with pytest.raises(ValueError):
        validate_observation_tags(tags)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("tenant_id", "bad tenant"),
        ("tenant_id", "tnt#1"),
        ("site_id", "ast_" + "1" * 32),
        ("asset_id", "site_" + "1" * 32),
        ("asset_id", "ast_" + "1" * 31),
        ("deployment_id", "dep_" + "G" * 32),
        ("device_id", "dev_short"),
        ("device_id", "bad device"),
        ("component_id", "prb_" + "1" * 32),
        ("probe_id", "cmp_" + "1" * 32),
        ("metric_key", "water.chlorophyll"),
        ("metric_key", "temp_c"),
        ("schema_version", "1"),
        ("schema_version", "02"),
        ("schema_version", ""),
    ],
)
def test_guard_rejects_invalid_tag_values(key, value) -> None:
    with pytest.raises(ValueError):
        validate_observation_tags({**observation_tags(observation()), key: value})


# --- flux literal (P2 plan D19, #84) --------------------------------------------------------

# A literal decodes to exactly its input, or the input is rejected. Python and Go read the same
# cases, so both languages emit identical literals.
D19_CASES = json.loads(
    (Path(__file__).resolve().parents[2] / "testdata/flux_literals/d19_cases.json").read_text(
        encoding="utf-8"
    )
)
FLUX_LITERAL_CASES = [(case["value"], case["literal"]) for case in D19_CASES["literals"]]
FLUX_ROUND_TRIP_VALUES = D19_CASES["round_trip"]
assert len(FLUX_LITERAL_CASES) >= 20, "D19 literal cases are incomplete"
assert len(FLUX_ROUND_TRIP_VALUES) >= 20, "D19 round-trip values are incomplete"

# C0 controls JSON can only write as `\b`, `\f` or `\u00XX`, none of which Flux accepts.
REJECTED_C0 = [chr(code) for code in range(0x20) if chr(code) not in "\n\r\t"]

_FLUX_SIMPLE_ESCAPES = {"n": "\n", "r": "\r", "t": "\t", '"': '"', "\\": "\\"}


def decode_flux_string_literal(literal: str) -> str:
    """Decode a literal with the Flux string escapes the D19 rule emits, and nothing else.

    Stricter than Flux: an unescaped `$`, a raw C0 control or any `\\x` escape other than
    `\\x24` is an error here.
    """
    assert len(literal) >= 2 and literal[0] == literal[-1] == '"', literal
    body, out, index = literal[1:-1], [], 0
    while index < len(body):
        char = body[index]
        if char == "\\":
            escape = body[index + 1 : index + 2]
            if escape == "x":
                assert body[index : index + 4] == "\\x24", f"\\x other than \\x24 in {literal!r}"
                out.append("$")
                index += 4
                continue
            assert escape in _FLUX_SIMPLE_ESCAPES, f"invalid Flux escape \\{escape} in {literal!r}"
            out.append(_FLUX_SIMPLE_ESCAPES[escape])
            index += 2
            continue
        assert char != '"', f"unescaped quote ends {literal!r} early"
        assert char != "$", f"unescaped $ in {literal!r}"
        assert not ("\x00" <= char < " "), f"raw control character in {literal!r}"
        out.append(char)
        index += 1
    return "".join(out)


@pytest.mark.parametrize(
    "literal",
    [
        "plain",
        '"',
        '"$"',
        '"\\/"',
        '"\\b"',
        '"\\u2028"',
        '"a"b"',
        '"\n"',
        '"\\"',
        '"\\xZZ"',
        '"\\x2"',
        '"\\x7b"',
        '"\\xc3\\xa9"',
    ],
    ids=ascii,
)
def test_flux_literal_decoder_rejects_what_d19_never_emits(literal) -> None:
    with pytest.raises(AssertionError):
        decode_flux_string_literal(literal)


@pytest.mark.parametrize(("value", "expected"), FLUX_LITERAL_CASES, ids=ascii)
def test_flux_string_literal_follows_the_lossless_rule(value, expected) -> None:
    assert flux_string_literal(value) == expected


@pytest.mark.parametrize("value", ["tnt_local_001", 'q"\\\n\t\r', "x${y}$z", "é<&>", "\u2028"])
def test_flux_string_literal_is_unescaped_json_with_every_dollar_as_hex(value) -> None:
    assert flux_string_literal(value) == json.dumps(value, ensure_ascii=False).replace("$", "\\x24")


@pytest.mark.parametrize("value", FLUX_ROUND_TRIP_VALUES, ids=ascii)
def test_flux_string_literal_decodes_to_its_input(value) -> None:
    literal = flux_string_literal(value)
    assert "\\u" not in literal.replace("\\\\", "")
    assert "$" not in literal
    assert decode_flux_string_literal(literal) == value


def test_flux_string_literal_round_trips_random_text() -> None:
    # Multi-character tokens make the escape neighbours (`\` before U+2028, `\u2028` text,
    # `$` before `{`) frequent.
    tokens = ["$", "{", "}", "${", "\\", "\\\\", '"', "\n", "\r", "\t", " ", "x", "\\u2028"]
    tokens += ["\\x24", "\\b", "\u2028", "\u2029", "é", "<&>", "😀", "\x7f", "\x85", "\ufffd"]
    rng = random.Random(84)
    for _ in range(2000):
        value = "".join(rng.choice(tokens) for _ in range(rng.randrange(9)))
        assert decode_flux_string_literal(flux_string_literal(value)) == value, ascii(value)


@pytest.mark.parametrize("control", REJECTED_C0, ids=lambda control: f"U+{ord(control):04X}")
def test_flux_string_literal_rejects_c0_controls(control) -> None:
    for value in (control, f"a{control}b", f"$${{{control}}}"):
        with pytest.raises(ValueError, match="control"):
            flux_string_literal(value)


@pytest.mark.parametrize(
    "value",
    ["\n", "\r", "\t", " ", "\x7f", "\x85", "\x9f", "\ufffd", "\\u0001", "\\b", "\\f"],
    ids=ascii,
)
def test_flux_string_literal_accepts_the_allowed_controls_and_the_c0_boundary(value) -> None:
    assert decode_flux_string_literal(flux_string_literal(value)) == value


@pytest.mark.parametrize("value", ["\ud800", "a\udfffb", "\udbff$"], ids=ascii)
def test_flux_string_literal_rejects_text_that_is_not_valid_unicode(value) -> None:
    with pytest.raises(ValueError):
        flux_string_literal(value)
