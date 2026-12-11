import math
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st
from pydantic import TypeAdapter, ValidationError

from limnopulse_core.domain.ingestion import IngressEnvelope
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.telemetry_v2 import (
    MAX_SEQUENCE,
    MAX_TELEMETRY_TIME,
    MIN_TELEMETRY_TIME,
    MetricDefinition,
    QualityFlag,
    QualityProvenance,
    SourceObservation,
    SourceType,
    TelemetryDatetime,
    require_telemetry_time,
)
from limnopulse_core.domain.v2_common import PROVIDER_KEY_PATTERN, format_utc_timestamp
from limnopulse_workers.domain.telemetry_quality import QUALITY_POLICIES, classify_quality, delay_ms
from scripts.dev.sensor_sim import deliveries
from tests.support.property_strategies import (
    HEX_DIGITS,
    WINDOW_FIRST,
    WINDOW_LAST,
    canonical_ids,
    fixed_offsets,
    offset_instants,
    printable_text,
    safe_ids,
    utc_instants,
)
from tests.support.sensor_sim_strategies import device_identities, simulation_configs

TELEMETRY_TIME: TypeAdapter[datetime] = TypeAdapter(TelemetryDatetime)
POLICY = QUALITY_POLICIES["quality-policy@1"]
CATALOG = metric_catalog()
FORMATTED = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")
MICROSECOND = timedelta(microseconds=1)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SKEW_FLAGS = {QualityFlag.CLOCK_SKEW_FUTURE, QualityFlag.CLOCK_SKEW_PAST_EXTREME}
NON_PRINTABLE = ["\n", "\x00", "\u2028", "\x7f"]


def epoch_microseconds(value: datetime) -> int:
    return (value - EPOCH) // MICROSECOND


source_values = st.integers(-(2**53) + 1, 2**53 - 1) | st.floats(
    allow_nan=False, allow_infinity=False
)
metadata = st.just({}) | st.builds(lambda value: {"firmware_version": value}, printable_text(0, 64))


@st.composite
def observation_payloads(draw: st.DrawFn) -> dict[str, Any]:
    config = draw(simulation_configs())
    identity = replace(draw(device_identities()), component_id=draw(canonical_ids("cmp")))
    items = deliveries(config, identity)
    assume(items)
    simulated = draw(
        st.sampled_from(
            [item for delivery in items for item in delivery["device_payload"]["observations"]]
        )
    )
    observed_at = datetime.fromisoformat(simulated["observed_at"]).astimezone(draw(fixed_offsets()))
    boundary = draw(
        st.fixed_dictionaries(
            {},
            optional={
                "metric_key": printable_text(1, 64),
                "value": source_values,
                "source_unit": printable_text(1, 16),
                "observed_at": offset_instants(),
                "sequence": st.none() | st.integers(0, MAX_SEQUENCE),
                "source_event_id": st.none() | printable_text(1, 128),
                "source_metadata": metadata,
            },
        )
    )
    return {**simulated, "observed_at": observed_at, **boundary}


def device_ids() -> st.SearchStrategy[str]:
    return canonical_ids("dev") | safe_ids().filter(lambda value: not value.startswith("dev_"))


@st.composite
def envelope_payloads(draw: st.DrawFn) -> dict[str, Any]:
    replay = draw(st.booleans())
    payload: dict[str, Any] = {
        "schema": "telemetry-ingress@1",
        "ingress_id": draw(canonical_ids("ing")),
        "tenant_id": draw(safe_ids()),
        "integration_account_id": draw(safe_ids()),
        "provider_key": draw(st.from_regex(PROVIDER_KEY_PATTERN, fullmatch=True)),
        "external_identity_hash": draw(st.text(alphabet=HEX_DIGITS, min_size=64, max_size=64)),
        "device_integration_id": draw(canonical_ids("di")),
        "device_id": draw(device_ids()),
        "source_type": draw(st.sampled_from(SourceType)).value,
        "received_at": draw(offset_instants()),
        "replay": replay,
        "mapping_versions": {
            "catalog_version": draw(printable_text(1, 24)),
            "unit_mapping_version": draw(printable_text(1, 24)),
            "quality_policy_version": draw(printable_text(1, 24)),
        },
        "observations": draw(st.lists(observation_payloads(), min_size=1, max_size=4)),
    }
    if replay and draw(st.booleans()):
        payload["replay_of"] = draw(canonical_ids("ing"))
    if draw(st.booleans()):
        payload["connector_version"] = draw(st.from_regex(r"[\x21-\x7e]{1,64}", fullmatch=True))
    return payload


@st.composite
def instant_pairs(
    draw: st.DrawFn, span: timedelta = timedelta(days=60)
) -> tuple[datetime, datetime]:
    observed = draw(utc_instants(WINDOW_FIRST + 2 * span, WINDOW_LAST - 2 * span))
    micros = span // MICROSECOND
    delay = draw(
        st.integers(-micros, micros)
        | st.sampled_from(
            [
                POLICY.delay_threshold,
                -POLICY.future_skew_threshold,
                POLICY.past_extreme_skew_threshold,
            ]
        ).flatmap(lambda edge: st.integers(-1, 1).map(lambda nudge: edge // MICROSECOND + nudge))
    )
    return observed, observed + delay * MICROSECOND


@given(offset_instants())
def test_telemetry_time_normalizes_to_the_same_utc_instant(value: datetime) -> None:
    utc = require_telemetry_time(value)

    assert utc.utcoffset() == timedelta(0)
    assert utc == value
    assert require_telemetry_time(utc).isoformat() == utc.isoformat()
    assert MIN_TELEMETRY_TIME <= utc < MAX_TELEMETRY_TIME


@given(
    st.datetimes(min_value=datetime(2, 1, 1), max_value=datetime(1969, 12, 31, 23, 59, 59, 999_999))
    | st.datetimes(min_value=datetime(2262, 1, 1), max_value=datetime(9998, 12, 31)),
    fixed_offsets(),
)
def test_telemetry_time_rejects_instants_outside_the_window(naive: datetime, offset: Any) -> None:
    with pytest.raises(ValueError, match="outside"):
        require_telemetry_time(naive.replace(tzinfo=UTC).astimezone(offset))
    with pytest.raises(ValueError, match="timezone-aware"):
        require_telemetry_time(naive)


@given(utc_instants(), fixed_offsets())
def test_iso_text_round_trips_through_the_timestamp_type(value: datetime, offset: Any) -> None:
    text = format_utc_timestamp(value)

    assert FORMATTED.fullmatch(text)
    assert TELEMETRY_TIME.validate_python(text) == value
    assert TELEMETRY_TIME.validate_python(value.astimezone(offset).isoformat()) == value
    assert format_utc_timestamp(value.astimezone(offset)) == text


@given(utc_instants(), utc_instants())
def test_formatted_timestamps_sort_like_their_instants(first: datetime, second: datetime) -> None:
    left, right = format_utc_timestamp(first), format_utc_timestamp(second)

    assert (left < right) == (first < second)
    assert (left == right) == (first == second)


@given(utc_instants(), st.text(alphabet="0123456789", min_size=1, max_size=3))
def test_sub_microsecond_text_is_rejected_unless_the_extra_digits_are_zero(
    value: datetime, extra: str
) -> None:
    text = format_utc_timestamp(value)[:-1] + extra + "Z"

    if extra.strip("0"):
        with pytest.raises(ValidationError, match="sub-microsecond"):
            TELEMETRY_TIME.validate_python(text)
    else:
        assert TELEMETRY_TIME.validate_python(text) == value


@given(observation_payloads())
def test_source_observation_round_trips_through_json_and_python(payload: dict[str, Any]) -> None:
    observation = SourceObservation.model_validate(payload)

    from_json = SourceObservation.model_validate_json(observation.model_dump_json())
    from_python = SourceObservation.model_validate(observation.model_dump(mode="json"))

    assert from_json == observation
    assert from_python == observation
    assert from_json.model_dump_json() == observation.model_dump_json()
    assert observation.observed_at.utcoffset() == timedelta(0)
    assert observation.observed_at == payload["observed_at"]


invalid_fields = st.one_of(
    st.tuples(st.just("value"), st.booleans() | st.sampled_from([math.nan, math.inf, -math.inf])),
    st.tuples(st.just("value"), st.text(max_size=8)),
    st.tuples(
        st.just("observed_at"),
        st.datetimes(min_value=datetime(1970, 1, 2), max_value=datetime(2261, 12, 30)),
    ),
    st.tuples(st.just("observed_at"), st.integers(0, 2**40)),
    st.tuples(
        st.just("observed_at"),
        st.datetimes(min_value=datetime(2262, 1, 2), timezones=st.just(UTC)),
    ),
    st.tuples(
        st.just("component_id"),
        st.text(max_size=40).filter(lambda value: re.fullmatch(r"cmp_[0-9a-f]{32}", value) is None),
    ),
    st.tuples(
        st.just("sequence"),
        st.integers(max_value=-1) | st.integers(min_value=MAX_SEQUENCE + 1) | st.booleans(),
    ),
    st.tuples(
        st.just("source_metadata"),
        st.dictionaries(
            printable_text(1, 16).filter(lambda key: key != "firmware_version"),
            printable_text(0, 8),
            min_size=1,
            max_size=2,
        ),
    ),
    st.tuples(
        st.just("source_metadata"),
        printable_text(65, 80).map(lambda value: {"firmware_version": value}),
    ),
    st.tuples(st.just("source_unit"), st.just("") | printable_text(17, 24)),
    st.tuples(
        st.just("source_unit"),
        st.tuples(printable_text(0, 7), st.sampled_from(NON_PRINTABLE)).map("".join),
    ),
)


@given(observation_payloads(), invalid_fields)
def test_source_observation_rejects_invalid_fields(
    payload: dict[str, Any], invalid: tuple[str, Any]
) -> None:
    field, value = invalid

    with pytest.raises(ValidationError):
        SourceObservation.model_validate({**payload, field: value})


@given(envelope_payloads())
def test_ingress_envelope_wire_form_is_a_fixed_point(payload: dict[str, Any]) -> None:
    envelope = IngressEnvelope.model_validate(payload)

    wire = envelope.to_json()
    parsed = IngressEnvelope.model_validate_json(wire)

    assert parsed == envelope
    assert parsed.to_json() == wire
    assert IngressEnvelope.model_validate_json(envelope.model_dump_json()) == envelope


metrics = st.sampled_from(CATALOG)


def in_range_value(metric: MetricDefinition) -> st.SearchStrategy[float]:
    return st.floats(metric.plausible_min, metric.plausible_max)


@given(
    metrics.flatmap(lambda metric: st.tuples(st.just(metric), in_range_value(metric))),
    instant_pairs(),
    st.booleans(),
)
def test_quality_flags_follow_the_three_timestamp_rules(
    reading: tuple[MetricDefinition, float],
    instants: tuple[datetime, datetime],
    replay: bool,
) -> None:
    metric, value = reading
    observed, received = instants
    delay = received - observed

    quality = classify_quality(
        metric, value, observed_at=observed, received_at=received, replay=replay
    )
    flags = set(quality.flags)

    assert (QualityFlag.DELAYED in flags) == (delay > POLICY.delay_threshold)
    assert (QualityFlag.CLOCK_SKEW_FUTURE in flags) == (-delay > POLICY.future_skew_threshold)
    assert (QualityFlag.CLOCK_SKEW_PAST_EXTREME in flags) == (
        delay > POLICY.past_extreme_skew_threshold
    )
    assert (QualityFlag.REPLAY in flags) == replay
    assert not {QualityFlag.DELAYED, QualityFlag.CLOCK_SKEW_FUTURE} <= flags
    assert (QualityProvenance.CLOCK_SKEW in quality.provenance) == bool(flags & SKEW_FLAGS)
    assert (QualityProvenance.TIMELINESS in quality.provenance) == (QualityFlag.DELAYED in flags)
    assert (QualityProvenance.REPLAY in quality.provenance) == replay


@given(metrics, instant_pairs(), fixed_offsets(), fixed_offsets(), st.booleans())
def test_quality_ignores_how_the_timestamps_are_zoned(
    metric: MetricDefinition,
    instants: tuple[datetime, datetime],
    observed_zone: Any,
    received_zone: Any,
    replay: bool,
) -> None:
    observed, received = instants
    centre = (metric.plausible_min + metric.plausible_max) / 2

    in_utc = classify_quality(
        metric, centre, observed_at=observed, received_at=received, replay=replay
    )
    zoned = classify_quality(
        metric,
        centre,
        observed_at=observed.astimezone(observed_zone),
        received_at=received.astimezone(received_zone),
        replay=replay,
    )

    assert zoned == in_utc
    assert delay_ms(observed.astimezone(observed_zone), received.astimezone(received_zone)) == (
        delay_ms(observed, received)
    )


@given(metrics, instant_pairs(), st.integers(-(10**15), 10**15))
def test_quality_is_unchanged_when_both_timestamps_shift_together(
    metric: MetricDefinition, instants: tuple[datetime, datetime], shift_us: int
) -> None:
    observed, received = instants
    shift = shift_us * MICROSECOND
    window = (MIN_TELEMETRY_TIME, MAX_TELEMETRY_TIME)
    assume(all(window[0] <= item + shift < window[1] for item in instants))

    before = classify_quality(
        metric, metric.plausible_min, observed_at=observed, received_at=received, replay=False
    )
    after = classify_quality(
        metric,
        metric.plausible_min,
        observed_at=observed + shift,
        received_at=received + shift,
        replay=False,
    )

    assert after == before


@given(instant_pairs(span=timedelta(days=3650)))
def test_delay_ms_is_the_floor_of_the_exact_microsecond_delay(
    instants: tuple[datetime, datetime],
) -> None:
    observed, received = instants

    exact = epoch_microseconds(received) - epoch_microseconds(observed)

    assert delay_ms(observed, received) == exact // 1000
    assert delay_ms(observed, received) * 1000 <= exact < (delay_ms(observed, received) + 1) * 1000
