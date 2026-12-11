from datetime import UTC, datetime

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import CanonicalObservation, observation_event_id
from limnopulse_core.domain.telemetry_v2_schema import (
    OBSERVATION_FIELD_KEYS,
    OBSERVATION_MEASUREMENT,
    OBSERVATION_REQUIRED_TAG_KEYS,
    OBSERVATION_TAG_KEYS,
    flux_string_literal,
    observation_tags,
    validate_observation_tags,
)
from limnopulse_workers.domain.telemetry_quality import delay_ms
from tests.support.property_strategies import printable_text, utc_instants
from tests.support.telemetry_v2_vectors import load_vectors, scenario

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
FLUX_REJECTED = "".join(chr(code) for code in [*range(0x00, 0x09), 0x0B, 0x0C, *range(0x0E, 0x20)])
FLUX_ESCAPES = {"\\": "\\", '"': '"', "n": "\n", "r": "\r", "t": "\t"}
SCENARIO_NAMES = sorted(load_vectors()["scenarios"])
OBSERVATIONS = [item for name in SCENARIO_NAMES for item in scenario(name).observations]
ID_TAGS = sorted(OBSERVATION_TAG_KEYS - {"metric_key", "schema_version"})

flux_text = st.text(
    alphabet=st.characters(exclude_characters=FLUX_REJECTED, exclude_categories=("Cs",))
    | st.sampled_from(["$", "\\", '"', "\n", "\r", "\t", "x", "2", "4"])
)
never_an_id = st.tuples(printable_text(0, 10), st.sampled_from("# /\n"), printable_text(0, 10)).map(
    "".join
)


def epoch_microseconds(value: datetime) -> int:
    delta = value - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def decode_flux_literal(literal: str) -> str:
    assert literal.startswith('"') and literal.endswith('"') and len(literal) >= 2
    body, decoded, index = literal[1:-1], [], 0
    while index < len(body):
        char = body[index]
        assert char != '"', "an unescaped quote ends the literal early"
        if char != "\\":
            decoded.append(char)
            index += 1
        elif body.startswith("x24", index + 1):
            decoded.append("$")
            index += 4
        else:
            decoded.append(FLUX_ESCAPES[body[index + 1]])
            index += 2
    return "".join(decoded)


def split_unquoted(text: str, separator: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    quoted = escaped = False
    for char in text:
        if escaped:
            current.append(char)
            escaped = False
        elif char == "\\":
            current.append(char)
            escaped = True
        elif char == separator and not quoted:
            parts.append("".join(current))
            current = []
        else:
            quoted = quoted != (char == '"')
            current.append(char)
    parts.append("".join(current))
    return parts


def unescape_key(text: str) -> str:
    return text.replace("\\ ", " ").replace("\\=", "=").replace("\\,", ",")


@given(flux_text)
def test_flux_literals_decode_to_exactly_the_input(value: str) -> None:
    literal = flux_string_literal(value)

    assert decode_flux_literal(literal) == value
    assert "$" not in literal


@given(flux_text, st.sampled_from(FLUX_REJECTED), flux_text)
def test_flux_literals_refuse_control_characters(prefix: str, control: str, suffix: str) -> None:
    with pytest.raises(ValueError, match="control character"):
        flux_string_literal(prefix + control + suffix)


@given(flux_text, st.characters(categories=("Cs",)))
def test_flux_literals_refuse_lone_surrogates(prefix: str, surrogate: str) -> None:
    with pytest.raises(ValueError, match="Unicode"):
        flux_string_literal(prefix + surrogate)


@given(st.sampled_from(OBSERVATIONS))
def test_every_observation_has_valid_tags(observation: CanonicalObservation) -> None:
    tags = observation_tags(observation)

    validate_observation_tags(tags)
    assert OBSERVATION_REQUIRED_TAG_KEYS <= set(tags) <= OBSERVATION_TAG_KEYS
    assert list(tags) == sorted(tags)


@given(
    st.sampled_from(OBSERVATIONS),
    printable_text(1, 20).filter(lambda key: key not in OBSERVATION_TAG_KEYS),
)
def test_a_tag_outside_the_allowlist_is_refused(
    observation: CanonicalObservation, extra: str
) -> None:
    with pytest.raises(ValueError, match="not allowed"):
        validate_observation_tags({**observation_tags(observation), extra: "x"})


@given(st.sampled_from(OBSERVATIONS), st.sampled_from(sorted(OBSERVATION_REQUIRED_TAG_KEYS)))
def test_a_missing_required_tag_is_refused(observation: CanonicalObservation, key: str) -> None:
    tags = observation_tags(observation)
    del tags[key]

    with pytest.raises(ValueError, match="required"):
        validate_observation_tags(tags)


@given(
    st.sampled_from(OBSERVATIONS),
    st.sampled_from(ID_TAGS),
    never_an_id,
    printable_text(1, 30).filter(lambda key: metric_definition(key) is None),
)
def test_tag_values_are_validated(
    observation: CanonicalObservation, key: str, bad_id: str, bad_metric: str
) -> None:
    tags = observation_tags(observation)

    with pytest.raises(ValueError):
        validate_observation_tags({**tags, key: bad_id})
    with pytest.raises(ValueError, match="metric catalog"):
        validate_observation_tags({**tags, "metric_key": bad_metric})
    with pytest.raises(ValueError, match="schema_version"):
        validate_observation_tags({**tags, "schema_version": "1"})


@settings(max_examples=25)
@given(st.sampled_from(SCENARIO_NAMES), utc_instants(datetime(2000, 1, 1), datetime(2200, 1, 1)))
def test_line_protocol_keeps_event_receive_and_ingest_time_apart(name: str, now: datetime) -> None:
    rebased = scenario(name).rebased(now)

    for observation, line in zip(rebased.observations, rebased.v2_lines, strict=True):
        head, field_text, timestamp = split_unquoted(line, " ")
        measurement, *tag_items = split_unquoted(head, ",")
        tags = dict(unescape_key(item).split("=", 1) for item in tag_items)
        fields = dict(item.split("=", 1) for item in split_unquoted(field_text, ","))
        measured = observation.observation
        observed_us = epoch_microseconds(measured.observed_at)
        received = observation.source.received_at

        assert measurement == OBSERVATION_MEASUREMENT
        assert tags == observation_tags(observation)
        assert set(fields) == OBSERVATION_FIELD_KEYS
        assert int(timestamp) == observed_us * 1000
        assert fields["received_at_ns"] == f"{epoch_microseconds(received) * 1000}i"
        assert fields["ingested_at_ns"] == (
            f"{epoch_microseconds(observation.delivery.ingested_at) * 1000}i"
        )
        assert fields["delay_ms"] == f"{delay_ms(measured.observed_at, received)}i"
        event_id = observation_event_id(
            observation.resolved.tenant_id,
            observation.resolved.component_id,
            measured.metric_key,
            measured.observed_at,
        )
        assert fields["event_id"] == f'"{event_id}"'
