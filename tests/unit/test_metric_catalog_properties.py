import json
import math
from datetime import UTC, datetime
from pathlib import Path

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from limnopulse_core.domain.metric_catalog import (
    METRIC_CATALOGS,
    metric_catalog,
    metric_definition,
    metric_presentation_pt_br,
)
from limnopulse_core.domain.telemetry_v2 import (
    METRIC_CATALOG_VERSION,
    MetricDefinition,
    MetricValueType,
    QualityProvenance,
    QualityState,
    QuarantineReason,
)
from limnopulse_workers.domain.telemetry_quality import classify_quality
from limnopulse_workers.domain.telemetry_units import (
    UNIT_MAPPINGS,
    UnitConversionError,
    convert_to_canonical,
)

GENERATED = json.loads(
    (Path(__file__).resolve().parents[2] / "testdata" / "metric_catalog.json").read_text(
        encoding="utf-8"
    )
)
CATALOG = metric_catalog()
KEYS = [definition.metric_key for definition in CATALOG]
UNITS = UNIT_MAPPINGS["unit-mapping@1"]
NOW = datetime(2026, 6, 1, tzinfo=UTC)
ALTERNATE_UNITS = {
    ("water.temperature", "degF"): lambda value: value * 9 / 5 + 32,
    ("water.temperature", "K"): lambda value: value + 273.15,
    ("water.dissolved_oxygen", "ug/L"): lambda value: value * 1000,
    ("water.dissolved_oxygen", "ppm"): lambda value: value,
    ("water.salinity", "g/kg"): lambda value: value,
    ("device.battery_voltage", "mV"): lambda value: value * 1000,
}

metrics = st.sampled_from(CATALOG)
not_a_key = st.text(max_size=40).filter(lambda key: key not in KEYS)


def plausible_values(metric: MetricDefinition) -> st.SearchStrategy[float | int]:
    if metric.value_type is MetricValueType.INTEGER:
        return st.integers(int(metric.plausible_min), int(metric.plausible_max))
    return st.floats(metric.plausible_min, metric.plausible_max)


def implausible_values(metric: MetricDefinition) -> st.SearchStrategy[float]:
    below = st.floats(max_value=metric.plausible_min, exclude_max=True, allow_nan=False)
    above = st.floats(min_value=metric.plausible_max, exclude_min=True, allow_nan=False)
    return (below | above).filter(math.isfinite)


def quality_state(metric: MetricDefinition, value: float) -> tuple[QualityState, bool]:
    quality = classify_quality(metric, value, observed_at=NOW, received_at=NOW, replay=False)
    return quality.state, QualityProvenance.PLAUSIBLE_RANGE in quality.provenance


def test_the_generated_catalog_lists_exactly_the_domain_keys_in_order() -> None:
    assert GENERATED["catalog_version"] == METRIC_CATALOG_VERSION
    assert [item["metric_key"] for item in GENERATED["metrics"]] == KEYS


@given(st.sampled_from(KEYS))
def test_lookups_are_total_over_the_catalog(key: str) -> None:
    definition = metric_definition(key)
    presentation = metric_presentation_pt_br(key)
    (generated,) = [item for item in GENERATED["metrics"] if item["metric_key"] == key]

    assert definition is not None and definition.metric_key == key
    assert definition.plausible_min < definition.plausible_max
    assert presentation is not None
    assert (presentation.label_pt_br, presentation.display_unit) == (
        generated["label_pt_br"],
        generated["display_unit"],
    )
    assert definition.canonical_unit in UNITS[key]


@given(not_a_key)
def test_lookups_answer_none_outside_the_catalog(key: str) -> None:
    assert metric_definition(key) is None
    assert metric_presentation_pt_br(key) is None


@given(st.text(max_size=20).filter(lambda version: version not in METRIC_CATALOGS))
def test_unknown_catalog_versions_are_refused(version: str) -> None:
    with pytest.raises(ValueError, match="unknown metric catalog version"):
        metric_definition(KEYS[0], version=version)


@given(metrics.flatmap(lambda metric: st.tuples(st.just(metric), plausible_values(metric))))
def test_values_inside_the_plausible_range_are_valid(
    reading: tuple[MetricDefinition, float | int],
) -> None:
    metric, value = reading

    canonical = convert_to_canonical(metric, value, metric.canonical_unit)

    assert canonical == float(value)
    assert math.copysign(1, canonical) == math.copysign(1, float(value))
    assert quality_state(metric, canonical) == (QualityState.VALID, False)


@given(metrics.flatmap(lambda metric: st.tuples(st.just(metric), implausible_values(metric))))
def test_values_outside_the_plausible_range_are_out_of_range_but_kept(
    reading: tuple[MetricDefinition, float],
) -> None:
    metric, value = reading

    assert quality_state(metric, value) == (QualityState.OUT_OF_RANGE, True)


@pytest.mark.parametrize(("metric_key", "unit"), sorted(ALTERNATE_UNITS))
@given(st.data())
def test_alternate_units_convert_back_into_the_plausible_range(
    metric_key: str, unit: str, data: st.DataObject
) -> None:
    metric = metric_definition(metric_key)
    assert metric is not None
    value = data.draw(plausible_values(metric))

    canonical = convert_to_canonical(metric, ALTERNATE_UNITS[(metric_key, unit)](value), unit)

    assert canonical == pytest.approx(value, rel=1e-9, abs=1e-9)
    assert metric.plausible_min - 1e-9 <= canonical <= metric.plausible_max + 1e-9


@given(metrics, st.text(max_size=16))
def test_unlisted_units_are_unsupported(metric: MetricDefinition, unit: str) -> None:
    assume(unit not in UNITS[metric.metric_key])

    with pytest.raises(UnitConversionError) as raised:
        convert_to_canonical(metric, 1.0, unit)
    assert raised.value.reason == QuarantineReason.UNIT_UNSUPPORTED


@given(st.floats(-150, 0).filter(lambda value: not value.is_integer()))
def test_integer_metrics_refuse_fractional_values(value: float) -> None:
    rssi = metric_definition("device.rssi")
    assert rssi is not None

    with pytest.raises(UnitConversionError) as raised:
        convert_to_canonical(rssi, value, "dBm")
    assert raised.value.reason == QuarantineReason.VALUE_INVALID
