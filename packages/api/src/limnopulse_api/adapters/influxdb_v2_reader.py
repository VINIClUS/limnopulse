"""InfluxDB reader for canonical `observation_numeric` points (P2-04).

Every literal built from a runtime value goes through `flux_string_literal`, and every ID is
validated before a query is built. Windows are half-open by `observed_at`.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, SupportsIndex, SupportsInt

from anyio import to_thread

from limnopulse_core.core.errors import TelemetryQueryError
from limnopulse_core.domain.ids import require_canonical_id, require_safe_id
from limnopulse_core.domain.metric_catalog import metric_catalog, metric_definition
from limnopulse_core.domain.telemetry_v2 import (
    ABSENT_SEQUENCE,
    ABSENT_STRING,
    QualityFlag,
    QualityState,
    StoredObservation,
)
from limnopulse_core.domain.telemetry_v2_schema import OBSERVATION_MEASUREMENT, flux_string_literal
from limnopulse_core.domain.v2_common import format_utc_timestamp
from limnopulse_core.repositories.telemetry_v2 import (
    MetricSummaryStatistics,
    ObservationSelector,
    ObservationSummary,
    ObservationSummaryPoint,
    SummaryPeriod,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_NANOSECONDS_PER_MICROSECOND = 1000
_SELECTOR_TAGS = {"asset": "asset_id", "component": "component_id", "device": "device_id"}
_SUMMARY_INTERVALS = {"24h": "5m", "7d": "1h", "30d": "1h"}
_SUMMARY_PERIODS = {"24h": timedelta(hours=24), "7d": timedelta(days=7), "30d": timedelta(days=30)}
_SUMMARY_STATISTICS = ("mean", "min", "max")
_PIVOT = '  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")'
_WITHOUT_REPLAY = f"""  |> filter(fn: (r) => r["quality_flags_json"] !~ /"{QualityFlag.REPLAY}"/)"""
_RELATIVE_DURATION_PATTERN = re.compile(r"^-\d+(ns|us|ms|s|m|h|d|w)$")


def validate_flux_time_bound(value: str) -> str:
    if _RELATIVE_DURATION_PATTERN.match(value):
        return value
    datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


class InfluxObservationReader:
    def __init__(self, *, query_api: Any, org: str, bucket: str) -> None:
        self.query_api = query_api
        self.org = org
        self.bucket = bucket

    async def query_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        metric_keys: frozenset[str] | None,
        quality_states: frozenset[QualityState] | None,
        start: datetime,
        stop: datetime,
        limit: int,
    ) -> list[StoredObservation]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        if stop <= start:
            raise ValueError("stop must be after start")
        lines = self._pivoted_points(tenant_id, selector, metric_keys, start=start, stop=stop)
        if quality_states is not None:
            # quality_state is a field (D5), so it is compared on the pivoted row.
            states = sorted(str(QualityState(state)) for state in quality_states)
            lines.append(_contains_filter("quality_state", states))
        lines += [
            "  |> group()",
            '  |> sort(columns: ["_time", "component_id", "metric_key"])',
            f"  |> limit(n: {int(limit)})",
        ]
        return await self._run("\n".join(lines))

    async def query_latest_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        metric_keys: frozenset[str] | None,
        lookback: timedelta,
        now: datetime,
    ) -> list[StoredObservation]:
        lines = self._pivoted_points(
            tenant_id, selector, metric_keys, start=now - lookback, stop=now
        )
        # Latest by observed_at only; receipt and ingest times never decide (D11).
        lines += [
            '  |> group(columns: ["component_id", "metric_key"])',
            '  |> sort(columns: ["_time"])',
            '  |> last(column: "_time")',
            "  |> group()",
            '  |> sort(columns: ["component_id", "metric_key"])',
        ]
        return await self._run("\n".join(lines))

    async def query_received_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
        received_since: datetime,
        limit: int,
    ) -> list[StoredObservation]:
        received = f'r["received_at_ns"] >= {_epoch_ns(received_since)}'
        lines = [
            *self._points_function(tenant_id, selector),
            f"received = points(start: {_flux_time(start)}, stop: {_flux_time(stop)})",
            _equals_filter("_field", "received_at_ns"),
            f'  |> filter(fn: (r) => r["_value"] >= {_epoch_ns(received_since)})',
            "  |> first()",
            "  |> group()",
            '  |> min(column: "_time")',
            "  |> findRecord(fn: (key) => true, idx: 0)",
            f"begin = if exists received._time then received._time else {_last_instant(stop)}",
            f"points(start: begin, stop: {_flux_time(stop)})",
            _PIVOT,
            f"  |> filter(fn: (r) => {received})",
            "  |> group()",
            '  |> sort(columns: ["_time", "component_id", "metric_key"])',
            f"  |> limit(n: {int(limit)})",
        ]
        return await self._run("\n".join(lines))

    async def query_latest_live_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
    ) -> list[StoredObservation]:
        latest_live = [
            _PIVOT,
            _WITHOUT_REPLAY,
            '  |> group(columns: ["component_id", "metric_key"])',
            '  |> sort(columns: ["received_at_ns", "_time"])',
            '  |> last(column: "_time")',
            "  |> group()",
        ]
        lines = [
            'import "array"',
            *self._points_function(tenant_id, selector),
            f"times = points(start: {_flux_time(start)}, stop: {_flux_time(stop)})",
            _any_equals_filter("_field", ("quality_flags_json", "received_at_ns")),
            *latest_live,
            '  |> distinct(column: "_time")',
            '  |> findColumn(fn: (key) => true, column: "_value")',
            f"bounds = [{_flux_time(start)}, {_last_instant(stop)}]",
            "at = (t) => points(start: t, stop: time(v: int(v: t) + 1))",
            "winners = array.concat(arr: bounds, v: times)",
            "union(tables: array.map(arr: winners, fn: (x) => at(t: x)))",
            *latest_live,
            '  |> sort(columns: ["component_id", "metric_key"])',
        ]
        return await self._run("\n".join(lines))

    async def query_observation_summary(
        self,
        *,
        tenant_id: str,
        asset_id: str,
        metric_keys: frozenset[str] | None,
        period: SummaryPeriod,
        now: datetime,
    ) -> ObservationSummary:
        if period not in _SUMMARY_INTERVALS:
            raise ValueError("period must be one of 24h, 7d or 30d")
        require_safe_id(tenant_id)
        require_canonical_id(asset_id, "ast")
        scope = _summary_scope(metric_keys)
        interval = _SUMMARY_INTERVALS[period]
        start = now - _SUMMARY_PERIODS[period]
        lines = [
            f"data = from(bucket: {flux_string_literal(self.bucket)})",
            f"  |> range(start: {_flux_time(start)}, stop: {_flux_time(now)})",
            _equals_filter("_measurement", OBSERVATION_MEASUREMENT),
            _equals_filter("tenant_id", tenant_id),
            _equals_filter("asset_id", asset_id),
        ]
        if metric_keys is not None:
            lines.append(_any_equals_filter("metric_key", scope))
        lines += [
            _any_equals_filter("_field", ("quality_state", "value")),
            _PIVOT,
            _equals_filter("quality_state", str(QualityState.VALID)),
            '  |> keep(columns: ["_start", "_stop", "_time", "metric_key", "value"])',
            '  |> group(columns: ["metric_key"])',
            (
                f'data |> aggregateWindow(column: "value", every: {interval}, fn: mean,'
                ' createEmpty: false) |> yield(name: "series")'
            ),
            *(
                f'data |> {name}(column: "value") |> yield(name: "{name}")'
                for name in (*_SUMMARY_STATISTICS, "count")
            ),
        ]
        try:
            tables = await to_thread.run_sync(self.query_api.query, "\n".join(lines), self.org)
        except Exception as exc:
            raise TelemetryQueryError("observation summary query failed") from exc
        try:
            return _summary(_records(tables), scope, interval)
        except (KeyError, TypeError, ValueError) as exc:
            raise TelemetryQueryError("observation summary could not be decoded") from exc

    def _pivoted_points(
        self,
        tenant_id: str,
        selector: ObservationSelector,
        metric_keys: frozenset[str] | None,
        *,
        start: datetime,
        stop: datetime,
    ) -> list[str]:
        require_safe_id(tenant_id)
        lines = [
            f"from(bucket: {flux_string_literal(self.bucket)})",
            f"  |> range(start: {_flux_time(start)}, stop: {_flux_time(stop)})",
            _equals_filter("_measurement", OBSERVATION_MEASUREMENT),
            _equals_filter("tenant_id", tenant_id),
            _equals_filter(_SELECTOR_TAGS[selector.kind], selector.entity_id),
        ]
        if metric_keys is not None:
            for metric_key in metric_keys:
                if metric_definition(metric_key) is None:
                    raise ValueError(f"metric_key {metric_key!r} is not in the metric catalog")
            lines.append(_contains_filter("metric_key", sorted(metric_keys)))
        # Each table is one series, so `_time` alone keys one row per point.
        lines.append(_PIVOT)
        return lines

    def _points_function(self, tenant_id: str, selector: ObservationSelector) -> list[str]:
        require_safe_id(tenant_id)
        return [
            f"points = (start, stop) => from(bucket: {flux_string_literal(self.bucket)})",
            "  |> range(start: start, stop: stop)",
            _equals_filter("_measurement", OBSERVATION_MEASUREMENT),
            _equals_filter("tenant_id", tenant_id),
            _equals_filter(_SELECTOR_TAGS[selector.kind], selector.entity_id),
        ]

    async def _run(self, query: str) -> list[StoredObservation]:
        try:
            tables = await to_thread.run_sync(self.query_api.query, query, self.org)
        except Exception as exc:
            raise TelemetryQueryError("observation query failed") from exc
        try:
            return [_stored_observation(record.values) for record in _records(tables)]
        except (KeyError, TypeError, ValueError) as exc:
            raise TelemetryQueryError("stored observation could not be decoded") from exc


def _records(tables: Iterable[Any]) -> Iterable[Any]:
    for table in tables:
        yield from table.records


def _flux_time(value: datetime) -> str:
    return f"time(v: {flux_string_literal(format_utc_timestamp(value))})"


def _last_instant(stop: datetime) -> str:
    return _flux_time(stop - timedelta(microseconds=1))


def _equals_filter(column: str, value: str) -> str:
    return f'  |> filter(fn: (r) => r["{column}"] == {flux_string_literal(value)})'


def _any_equals_filter(column: str, values: Iterable[str]) -> str:
    clauses = " or ".join(f'r["{column}"] == {flux_string_literal(value)}' for value in values)
    return f"  |> filter(fn: (r) => {clauses})"


def _summary_scope(metric_keys: frozenset[str] | None) -> tuple[str, ...]:
    catalog = tuple(definition.metric_key for definition in metric_catalog())
    if metric_keys is None:
        return catalog
    if not metric_keys:
        raise ValueError("metric_keys must not be empty")
    unknown = sorted(metric_keys.difference(catalog))
    if unknown:
        raise ValueError(f"metric_key {unknown[0]!r} is not in the metric catalog")
    return tuple(key for key in catalog if key in metric_keys)


def _number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError("an aggregate must be a number")
    return float(value)


def _count(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("a count must be an integer")
    return value


def _aware(value: object) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise TypeError("a window time must be an aware datetime")
    return value


def _summary(records: Iterable[Any], scope: tuple[str, ...], interval: str) -> ObservationSummary:
    found: dict[str, dict[str, float]] = {key: {} for key in scope}
    counts: dict[str, int] = {}
    series: list[ObservationSummaryPoint] = []
    for record in records:
        values = record.values
        metric_key = values.get("metric_key")
        if metric_key not in found:
            continue
        result = values.get("result")
        if result == "series":
            series.append(
                ObservationSummaryPoint(
                    observed_at=_aware(values["_time"]),
                    metric_key=metric_key,
                    mean=_number(values["value"]),
                )
            )
        elif result == "count":
            counts[metric_key] = _count(values["value"])
        elif result in _SUMMARY_STATISTICS:
            found[metric_key][result] = _number(values["value"])
    position = {key: index for index, key in enumerate(scope)}
    return ObservationSummary(
        interval=interval,
        statistics={
            key: MetricSummaryStatistics(
                count=counts.get(key, 0),
                min=aggregates.get("min"),
                max=aggregates.get("max"),
                mean=aggregates.get("mean"),
            )
            for key, aggregates in found.items()
        },
        series=tuple(
            sorted(series, key=lambda point: (point.observed_at, position[point.metric_key]))
        ),
    )


def _contains_filter(column: str, values: Iterable[str]) -> str:
    literals = ", ".join(flux_string_literal(value) for value in values)
    return f'  |> filter(fn: (r) => contains(value: r["{column}"], set: [{literals}]))'


def _epoch_ns(value: datetime) -> int:
    return (value - _EPOCH) // timedelta(microseconds=1) * _NANOSECONDS_PER_MICROSECOND


def _datetime_from_ns(value: int) -> datetime:
    # Integer division only: a float conversion loses microseconds near MAX_TELEMETRY_TIME.
    return _EPOCH + timedelta(microseconds=int(value) // _NANOSECONDS_PER_MICROSECOND)


def _optional_string(value: object) -> str | None:
    if value is None or value == ABSENT_STRING:
        return None
    return str(value)


def _sequence(value: object) -> int | None:
    if value is None or value == ABSENT_SEQUENCE:
        return None
    if not isinstance(value, str | bytes | bytearray | SupportsInt | SupportsIndex):
        raise TypeError("a sequence must be an integer")
    return int(value)


def _stored_observation(values: Mapping[str, Any]) -> StoredObservation:
    metric_key = values["metric_key"]
    # The unit is resolved under the catalog version the point was normalized with (ADR-005).
    catalog_version = values["catalog_version"]
    definition = metric_definition(metric_key, version=catalog_version)
    if definition is None:
        raise ValueError(f"stored metric_key {metric_key!r} is not in {catalog_version}")
    return StoredObservation(
        event_id=values["event_id"],
        observed_at=values["_time"],
        received_at=_datetime_from_ns(values["received_at_ns"]),
        ingested_at=_datetime_from_ns(values["ingested_at_ns"]),
        metric_key=metric_key,
        value=float(values["value"]),
        canonical_unit=definition.canonical_unit,
        site_id=values["site_id"],
        asset_id=values["asset_id"],
        device_id=values["device_id"],
        component_id=values["component_id"],
        probe_id=_optional_string(values.get("probe_id")),
        deployment_id=values["deployment_id"],
        quality_state=values["quality_state"],
        quality_flags=tuple(json.loads(values["quality_flags_json"])),
        quality_provenance=tuple(json.loads(values["quality_provenance_json"])),
        sequence=_sequence(values.get("sequence")),
        source_type=values["source_type"],
    )
