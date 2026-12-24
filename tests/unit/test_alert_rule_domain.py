import re
from datetime import UTC, datetime

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from limnopulse_api.domain import alert_events as alert_events_module
from limnopulse_api.domain import alerts as alerts_module
from limnopulse_api.domain.alert_events import AlertEvent, AlertEventStatus
from limnopulse_api.domain.alerts import (
    AlertAggregation,
    AlertOperator,
    AlertRule,
    AlertSeverity,
    window_is_long_enough,
)
from limnopulse_core.domain.ids import new_alert_rule_id
from limnopulse_core.domain.metric_catalog import metric_catalog

NOW = datetime(2026, 7, 15, tzinfo=UTC)


def make_rule(**updates: object) -> AlertRule:
    values: dict[str, object] = {
        "tenant_id": "tnt_1",
        "rule_id": "rule_1",
        "asset_id": "ast_1",
        "component_id": "cmp_1",
        "metric_key": "water.dissolved_oxygen",
        "name": "Low oxygen",
        "operator": AlertOperator.LESS_THAN,
        "threshold": 5.0,
        "aggregation": AlertAggregation.MIN,
        "window": "5m",
        "duration": "3m",
        "severity": AlertSeverity.CRITICAL,
        "cooldown_seconds": 1_800,
        "enabled": True,
        "created_at": NOW,
        "updated_at": NOW,
        "version": 1,
    }
    values.update(updates)
    return AlertRule.model_validate(values)


def make_event(**updates: object) -> AlertEvent:
    values: dict[str, object] = {
        "tenant_id": "tnt_1",
        "event_id": "alert_1",
        "rule_id": "rule_1",
        "rule_version": 1,
        "evaluation_revision": 1,
        "rule_name": "Low oxygen",
        "asset_id": "ast_1",
        "component_id": None,
        "metric_key": "water.dissolved_oxygen",
        "operator": "<",
        "threshold": 5.0,
        "aggregation": "min",
        "severity": "critical",
        "status": AlertEventStatus.OPEN,
        "opened_at": NOW,
        "confirmed_open_window_end": NOW,
        "window_start": NOW,
        "window_end": NOW,
        "last_evaluated_at": NOW,
        "last_evaluation_quality": "sufficient",
        "created_at": NOW,
        "updated_at": NOW,
        "version": 1,
    }
    values.update(updates)
    return AlertEvent.model_validate(values)


@pytest.mark.parametrize("duration", ["59s", "25h", "0m", "1d", "five-minutes"])
def test_alert_rule_rejects_duration_outside_bounds_or_format(duration: str) -> None:
    with pytest.raises(ValidationError):
        make_rule(window=duration)


@pytest.mark.parametrize("duration", ["60s", "1m", "5m", "1h", "24h"])
def test_alert_rule_accepts_canonical_duration_within_bounds(duration: str) -> None:
    assert make_rule(duration=duration).duration == duration


@given(
    amount=st.integers(min_value=1, max_value=100_000),
    unit=st.sampled_from([("s", 1), ("m", 60), ("h", 3_600)]),
)
def test_window_is_long_enough_from_fifteen_minutes_in_any_unit(
    amount: int, unit: tuple[str, int]
) -> None:
    suffix, seconds = unit

    assert window_is_long_enough(f"{amount}{suffix}") is (amount * seconds >= 900)


@given(st.text())
def test_window_is_long_enough_never_raises(value: str) -> None:
    assert window_is_long_enough(value) in {True, False}


def test_stored_rule_with_a_short_window_stays_readable() -> None:
    assert make_rule(window="5m").window == "5m"


def test_alert_rule_rejects_non_finite_threshold_and_invalid_cooldown() -> None:
    with pytest.raises(ValidationError):
        make_rule(threshold=float("inf"))
    with pytest.raises(ValidationError):
        make_rule(cooldown_seconds=59)
    with pytest.raises(ValidationError):
        make_rule(cooldown_seconds=86_401)


def test_alert_rule_is_immutable() -> None:
    rule = make_rule()

    with pytest.raises(ValidationError):
        rule.threshold = 4.5


def test_alert_rule_defaults_to_first_evaluation_revision() -> None:
    assert make_rule().evaluation_revision == 1


def test_alert_rule_addresses_asset_component_and_metric_key() -> None:
    rule = make_rule()

    assert (rule.asset_id, rule.component_id, rule.metric_key) == (
        "ast_1",
        "cmp_1",
        "water.dissolved_oxygen",
    )
    dumped = rule.model_dump(mode="json")
    assert {"pond_id", "device_id", "metric"}.isdisjoint(dumped)


@pytest.mark.parametrize(
    "metric_key",
    [definition.metric_key for definition in metric_catalog()],
)
def test_alert_rule_accepts_every_catalog_metric_key(metric_key: str) -> None:
    assert make_rule(metric_key=metric_key).metric_key == metric_key


@pytest.mark.parametrize(
    "metric_key",
    ["do_mg_l", "temp_c", "water.chlorophyll", "Water.PH", "", "device."],
)
def test_alert_rule_rejects_metric_keys_outside_the_catalog(metric_key: str) -> None:
    with pytest.raises(ValidationError, match="metric_key"):
        make_rule(metric_key=metric_key)


@pytest.mark.parametrize("metric_key", ["device.battery_voltage", "device.rssi"])
def test_device_metric_keys_require_component_id(metric_key: str) -> None:
    with pytest.raises(ValidationError, match="component_id is required"):
        make_rule(metric_key=metric_key, component_id=None)


def test_water_metric_without_component_covers_the_whole_asset() -> None:
    rule = make_rule(metric_key="water.temperature", component_id=None)

    assert rule.component_id is None


@pytest.mark.parametrize("field", ["asset_id", "component_id"])
@pytest.mark.parametrize("value", ["", "bad id", "ast/1", "-ast"])
def test_alert_rule_rejects_unsafe_asset_and_component_ids(field: str, value: str) -> None:
    with pytest.raises(ValidationError):
        make_rule(**{field: value})


def test_alert_rule_requires_asset_id() -> None:
    with pytest.raises(ValidationError):
        make_rule(asset_id=None)


def test_new_alert_rule_id_has_canonical_prefix() -> None:
    assert re.fullmatch(r"rule_[0-9a-f]{32}", new_alert_rule_id())


def test_alert_metric_enum_is_gone() -> None:
    assert not hasattr(alerts_module, "AlertMetric")
    assert not hasattr(alert_events_module, "AlertMetric")


def test_alert_rule_enums_match_phase_3a_contract() -> None:
    assert {operator.value for operator in AlertOperator} == {"<", "<=", ">", ">="}
    assert {aggregation.value for aggregation in AlertAggregation} == {
        "min",
        "max",
        "mean",
        "last",
    }
    assert {severity.value for severity in AlertSeverity} == {"warning", "critical"}


def test_alert_event_addresses_asset_component_and_metric_key() -> None:
    event = make_event(component_id="cmp_1")

    assert (event.asset_id, event.component_id, event.metric_key) == (
        "ast_1",
        "cmp_1",
        "water.dissolved_oxygen",
    )
    assert make_event().component_id is None
    assert {"pond_id", "device_id", "metric"}.isdisjoint(event.model_dump(mode="json"))


def test_alert_event_rejects_metric_keys_outside_the_catalog() -> None:
    with pytest.raises(ValidationError, match="metric_key"):
        make_event(metric_key="do_mg_l")


def test_alert_event_requires_asset_id() -> None:
    with pytest.raises(ValidationError):
        make_event(asset_id=None)
