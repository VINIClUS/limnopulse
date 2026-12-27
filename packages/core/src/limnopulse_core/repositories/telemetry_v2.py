from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Literal, Protocol, runtime_checkable

from limnopulse_core.domain.ids import require_canonical_id, require_device_id
from limnopulse_core.domain.telemetry_v2 import (
    CanonicalObservation,
    QualityState,
    StoredObservation,
)

SummaryPeriod = Literal["24h", "7d", "30d"]
SUMMARY_PERIODS: Mapping[SummaryPeriod, timedelta] = MappingProxyType(
    {"24h": timedelta(hours=24), "7d": timedelta(days=7), "30d": timedelta(days=30)}
)


@dataclass(frozen=True)
class MetricSummaryStatistics:
    count: int
    min: float | None
    max: float | None
    mean: float | None


@dataclass(frozen=True)
class ObservationSummaryPoint:
    observed_at: datetime
    metric_key: str
    mean: float


@dataclass(frozen=True)
class ObservationSummary:
    interval: str
    statistics: Mapping[str, MetricSummaryStatistics]
    series: tuple[ObservationSummaryPoint, ...]


@runtime_checkable
class ObservationWriter(Protocol):
    async def write_observations(self, observations: Sequence[CanonicalObservation]) -> None: ...


@dataclass(frozen=True)
class ObservationSelector:
    kind: Literal["asset", "component", "device"]
    entity_id: str

    def __post_init__(self) -> None:
        if self.kind == "asset":
            require_canonical_id(self.entity_id, "ast")
        elif self.kind == "component":
            require_canonical_id(self.entity_id, "cmp")
        elif self.kind == "device":
            require_device_id(self.entity_id)
        else:
            raise ValueError("selector kind must be asset, component or device")


@runtime_checkable
class ObservationReader(Protocol):
    """Windows are half-open by `observed_at`: `[start, stop)` and `[now - lookback, now)`."""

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
    ) -> list[StoredObservation]: ...

    async def query_latest_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        metric_keys: frozenset[str] | None,
        lookback: timedelta,
        now: datetime,
    ) -> list[StoredObservation]: ...

    async def query_observation_summary(
        self,
        *,
        tenant_id: str,
        asset_id: str,
        metric_keys: frozenset[str] | None,
        period: SummaryPeriod,
        now: datetime,
    ) -> ObservationSummary: ...


@runtime_checkable
class LiveObservationReader(Protocol):
    async def query_received_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
        received_since: datetime,
        limit: int,
    ) -> list[StoredObservation]: ...

    async def query_latest_live_observations(
        self,
        *,
        tenant_id: str,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
    ) -> list[StoredObservation]: ...
