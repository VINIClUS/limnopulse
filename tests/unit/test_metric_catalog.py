import json
import re
import shutil
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from limnopulse_api.domain.metric_catalog import (
    METRIC_CATALOGS,
    METRIC_PRESENTATIONS_PT_BR,
    MetricPresentation,
    metric_catalog,
    metric_definition,
    metric_for_legacy_field,
    metric_presentation_pt_br,
)
from limnopulse_api.domain.telemetry_v2 import (
    METRIC_CATALOG_VERSION,
    MetricDefinition,
    MetricValueType,
)
from limnopulse_api.domain.v2_common import CAPABILITY_KEY_PATTERN
from scripts.dev import export_metric_catalog as exporter

ROOT = Path(__file__).resolve().parents[2]
COMMITTED_JSON = ROOT / "testdata/metric_catalog.json"

EXPECTED_PRESENTATIONS = [
    ("water.temperature", "Temperatura da água", "°C"),
    ("water.ph", "pH", "pH"),
    ("water.dissolved_oxygen", "Oxigênio dissolvido", "mg/L"),
    ("water.turbidity", "Turbidez", "NTU"),
    ("water.salinity", "Salinidade", "ppt"),
    ("device.battery_voltage", "Tensão da bateria", "V"),
    ("device.rssi", "Intensidade do sinal (RSSI)", "dBm"),
]

EXPECTED_ROWS = [
    ("water.temperature", "Water temperature", "degC", "float", -5, 60, "temp_c"),
    ("water.ph", "pH", "pH", "float", 0, 14, "ph"),
    ("water.dissolved_oxygen", "Dissolved oxygen", "mg/L", "float", 0, 50, "do_mg_l"),
    ("water.turbidity", "Turbidity", "NTU", "float", 0, 4000, "turbidity_ntu"),
    ("water.salinity", "Salinity", "ppt", "float", 0, 70, "salinity_ppt"),
    ("device.battery_voltage", "Battery voltage", "V", "float", 0, 60, "battery_v"),
    ("device.rssi", "Signal strength (RSSI)", "dBm", "integer", -150, 0, "rssi"),
]


def _row(definition: MetricDefinition) -> tuple[object, ...]:
    return (
        definition.metric_key,
        definition.display_name,
        definition.canonical_unit,
        definition.value_type.value,
        definition.plausible_min,
        definition.plausible_max,
        definition.legacy_field,
    )


def _test_catalog_v2() -> tuple[MetricDefinition, ...]:
    return (
        MetricDefinition(
            metric_key="water.chlorophyll",
            display_name="Chlorophyll",
            canonical_unit="ug/L",
            value_type=MetricValueType.FLOAT,
            plausible_min=0,
            plausible_max=500,
            legacy_field=None,
        ),
    )


def test_registry_contains_only_catalog_v1() -> None:
    assert set(METRIC_CATALOGS) == {"metric-catalog@1"}
    assert METRIC_CATALOGS[METRIC_CATALOG_VERSION] == metric_catalog()


def test_catalog_v1_equals_locked_table_in_order() -> None:
    catalog = metric_catalog()
    assert isinstance(catalog, tuple)
    assert [_row(definition) for definition in catalog] == EXPECTED_ROWS
    assert metric_catalog(METRIC_CATALOG_VERSION) == catalog
    assert metric_catalog("metric-catalog@1") == catalog


def test_catalog_types_are_exact() -> None:
    for definition in metric_catalog():
        assert isinstance(definition, MetricDefinition)
        assert isinstance(definition.value_type, MetricValueType)
        assert isinstance(definition.plausible_min, float)
        assert isinstance(definition.plausible_max, float)
        assert definition.plausible_min < definition.plausible_max


def test_catalog_keys_match_capability_key_pattern_and_are_unique() -> None:
    keys = [definition.metric_key for definition in metric_catalog()]
    assert len(keys) == len(set(keys)) == 7
    for key in keys:
        assert re.fullmatch(CAPABILITY_KEY_PATTERN, key), key


def test_pt_br_presentations_cover_the_catalog_in_order() -> None:
    assert [
        (key, presentation.label_pt_br, presentation.display_unit)
        for key, presentation in METRIC_PRESENTATIONS_PT_BR.items()
    ] == EXPECTED_PRESENTATIONS
    assert list(METRIC_PRESENTATIONS_PT_BR) == [
        definition.metric_key for definition in metric_catalog()
    ]


@pytest.mark.parametrize(
    "row", EXPECTED_PRESENTATIONS, ids=[row[0] for row in EXPECTED_PRESENTATIONS]
)
def test_pt_br_presentation_lookup(row: tuple[str, str, str]) -> None:
    assert metric_presentation_pt_br(row[0]) == MetricPresentation(
        label_pt_br=row[1], display_unit=row[2]
    )


@pytest.mark.parametrize("key", ["water.chlorophyll", "temp_c", ""])
def test_pt_br_presentation_of_unknown_key_is_none(key: str) -> None:
    assert metric_presentation_pt_br(key) is None


def test_pt_br_presentation_is_frozen() -> None:
    presentation = METRIC_PRESENTATIONS_PT_BR["water.ph"]
    with pytest.raises(ValidationError):
        presentation.label_pt_br = "Changed"  # type: ignore[misc]


def _run_exporter(monkeypatch: pytest.MonkeyPatch, *args: str) -> int:
    monkeypatch.setattr(sys, "argv", ["export_metric_catalog.py", *args])
    return exporter.main()


def test_committed_json_equals_the_python_catalog() -> None:
    document = json.loads(COMMITTED_JSON.read_text(encoding="utf-8"))
    assert document == {
        "catalog_version": METRIC_CATALOG_VERSION,
        "metrics": [
            {"metric_key": key, "label_pt_br": label, "display_unit": unit}
            for key, label, unit in EXPECTED_PRESENTATIONS
        ],
    }
    assert exporter.OUTPUT_PATH == COMMITTED_JSON
    assert COMMITTED_JSON.read_text(encoding="utf-8") == exporter.render()


def test_exporter_check_passes_on_committed_json(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _run_exporter(monkeypatch, "--check") == 0


def test_exporter_check_fails_on_drift(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    copy = tmp_path / "metric_catalog.json"
    shutil.copyfile(COMMITTED_JSON, copy)
    monkeypatch.setattr(exporter, "OUTPUT_PATH", copy)
    assert _run_exporter(monkeypatch, "--check") == 0
    text = copy.read_text(encoding="utf-8")
    copy.write_text(text.replace("Turbidez", "Turbidity", 1), encoding="utf-8")
    assert _run_exporter(monkeypatch, "--check") == 1
    copy.unlink()
    assert _run_exporter(monkeypatch, "--check") == 1


def test_exporter_writes_the_rendered_catalog(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = tmp_path / "out" / "metric_catalog.json"
    monkeypatch.setattr(exporter, "OUTPUT_PATH", target)
    assert _run_exporter(monkeypatch) == 0
    assert target.read_text(encoding="utf-8") == exporter.render()
    assert exporter.render().endswith("}\n")
    assert "Oxigênio" in exporter.render()


@pytest.mark.parametrize("row", EXPECTED_ROWS, ids=[row[0] for row in EXPECTED_ROWS])
def test_metric_lookup_by_key_and_legacy_field(row) -> None:
    key, legacy_field = row[0], row[6]
    definition = metric_definition(key)
    assert definition is not None
    assert _row(definition) == row
    assert metric_for_legacy_field(legacy_field) == definition
    assert metric_definition(key, version=METRIC_CATALOG_VERSION) == definition
    assert metric_for_legacy_field(legacy_field, version=METRIC_CATALOG_VERSION) == definition


@pytest.mark.parametrize("key", ["water.chlorophyll", "temp_c", "Water.Temperature", ""])
def test_unknown_metric_key_returns_none(key) -> None:
    assert metric_definition(key) is None


@pytest.mark.parametrize("field", ["seq", "water.temperature", "TEMP_C", ""])
def test_unknown_legacy_field_returns_none(field) -> None:
    assert metric_for_legacy_field(field) is None


def test_unknown_catalog_version_raises() -> None:
    with pytest.raises(ValueError):
        metric_catalog("metric-catalog@2")
    with pytest.raises(ValueError):
        metric_definition("water.temperature", version="metric-catalog@2")
    with pytest.raises(ValueError):
        metric_for_legacy_field("temp_c", version="metric-catalog@2")


def test_injected_catalog_registry_is_honored() -> None:
    catalogs = {**METRIC_CATALOGS, "metric-catalog@2": _test_catalog_v2()}

    assert metric_catalog("metric-catalog@2", catalogs=catalogs) == _test_catalog_v2()
    chlorophyll = metric_definition(
        "water.chlorophyll", version="metric-catalog@2", catalogs=catalogs
    )
    assert chlorophyll is not None
    assert chlorophyll.display_name == "Chlorophyll"
    assert (
        metric_definition("water.temperature", version="metric-catalog@2", catalogs=catalogs)
        is None
    )
    assert metric_for_legacy_field("temp_c", version="metric-catalog@2", catalogs=catalogs) is None
    assert metric_definition("water.chlorophyll") is None
    with pytest.raises(ValueError):
        metric_catalog(catalogs={"metric-catalog@2": _test_catalog_v2()})


def test_catalog_api_is_keyword_only_for_registry_parameters() -> None:
    with pytest.raises(TypeError):
        metric_definition("water.temperature", METRIC_CATALOG_VERSION)  # type: ignore[misc]
    with pytest.raises(TypeError):
        metric_for_legacy_field("temp_c", METRIC_CATALOG_VERSION)  # type: ignore[misc]
    with pytest.raises(TypeError):
        metric_catalog(METRIC_CATALOG_VERSION, METRIC_CATALOGS)  # type: ignore[misc]


@pytest.mark.parametrize("value_type", ["decimal", "", None])
def test_metric_definition_rejects_unknown_value_type(value_type) -> None:
    with pytest.raises(ValidationError):
        MetricDefinition(
            metric_key="water.chlorophyll",
            display_name="Chlorophyll",
            canonical_unit="ug/L",
            value_type=value_type,
            plausible_min=0,
            plausible_max=500,
            legacy_field=None,
        )


def test_metric_definition_is_frozen() -> None:
    definition = metric_catalog()[0]
    with pytest.raises(ValidationError):
        definition.display_name = "Changed"  # type: ignore[misc]
