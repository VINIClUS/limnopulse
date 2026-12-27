from collections.abc import Callable, Coroutine, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from limnopulse_core.domain.telemetry_v2 import (
    MAX_TELEMETRY_TIME,
    CanonicalObservation,
    QualityFlag,
    StoredObservation,
)
from limnopulse_core.repositories.telemetry_v2 import ObservationSelector
from tests.support.canonical_observations import stored_for, variant
from tests.support.telemetry_v2_vectors import scenario

TENANT = "tnt_local_001"
OTHER_TENANT = "tnt_foreign_002"
NOW = datetime(2026, 7, 9, 12, 0, tzinfo=UTC)
WEEK = timedelta(days=7)
MARGIN = timedelta(hours=12)
MINUTE = timedelta(minutes=1)


def _selected(item: StoredObservation, selector: ObservationSelector) -> bool:
    owner: str = getattr(item, f"{selector.kind}_id")
    return owner == selector.entity_id


@dataclass
class InMemoryObservationStore:
    rows: dict[tuple[str, str], StoredObservation] = field(default_factory=dict)
    calls: list[tuple[str, ObservationSelector, int | None]] = field(default_factory=list)
    error: Exception | None = None
    failing: str | None = None

    def add(self, tenant_id: str, items: Iterable[StoredObservation]) -> None:
        self.rows |= {(tenant_id, item.event_id): item for item in items}

    def _within(
        self, tenant_id: str, selector: ObservationSelector, start: datetime, stop: datetime
    ) -> list[StoredObservation]:
        return [
            item
            for (owner, _), item in self.rows.items()
            if owner == tenant_id and _selected(item, selector) and start <= item.observed_at < stop
        ]

    def _record(self, name: str, selector: ObservationSelector, limit: int | None) -> None:
        self.calls.append((name, selector, limit))
        if self.error is not None and self.failing in {None, name}:
            raise self.error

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
        self._record("window", selector, limit)
        found = [
            item
            for item in self._within(tenant_id, selector, start, stop)
            if item.received_at >= received_since
        ]
        found.sort(key=lambda item: (item.observed_at, item.component_id, item.metric_key))
        return found[:limit]

    async def query_latest_live_observations(
        self, *, tenant_id: str, selector: ObservationSelector, start: datetime, stop: datetime
    ) -> list[StoredObservation]:
        self._record("latest", selector, None)
        winners: dict[tuple[str, str], StoredObservation] = {}
        for item in sorted(
            self._within(tenant_id, selector, start, stop),
            key=lambda item: (item.received_at, item.observed_at),
        ):
            if QualityFlag.REPLAY not in item.quality_flags:
                winners[(item.component_id, item.metric_key)] = item
        return [winners[key] for key in sorted(winners)]


class LiveObservationSubject(Protocol):
    async def seed(self, items: Sequence[CanonicalObservation]) -> None: ...

    async def window(
        self,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
        limit: int,
        *,
        received_since: datetime,
    ) -> list[StoredObservation]: ...

    async def latest(
        self, selector: ObservationSelector, start: datetime, stop: datetime
    ) -> list[StoredObservation]: ...


def _point(
    age: timedelta,
    *,
    received_age: timedelta | None = None,
    metric_key: str = "water.ph",
    replay: bool = False,
    probe: int = 0,
    tenant_id: str = TENANT,
) -> CanonicalObservation:
    base = scenario("two_probes_same_metric").observations[probe]
    owned = base.model_copy(
        update={"resolved": base.resolved.model_copy(update={"tenant_id": tenant_id})}
    )
    received_at = NOW - (age if received_age is None else received_age)
    return variant(
        owned,
        observed_at=NOW - age,
        received_at=received_at,
        ingested_at=received_at,
        metric_key=metric_key,
        replay=replay,
    )


def _device() -> ObservationSelector:
    resolved = scenario("two_probes_same_metric").observations[0].resolved
    return ObservationSelector("device", resolved.device_id)


async def _latest(subject: LiveObservationSubject) -> list[StoredObservation]:
    return await subject.latest(_device(), NOW - WEEK, NOW + MARGIN)


async def a_replay_never_hides_an_older_live_reading(subject: LiveObservationSubject) -> None:
    live = _point(timedelta(hours=30))
    replay = _point(timedelta(hours=3), replay=True)
    await subject.seed([live, replay])

    assert await _latest(subject) == [stored_for(live)]


async def a_metric_with_only_replays_has_no_live_reading(subject: LiveObservationSubject) -> None:
    await subject.seed([_point(timedelta(hours=3), replay=True)])

    assert await _latest(subject) == []


async def the_latest_live_reading_is_the_last_received(subject: LiveObservationSubject) -> None:
    ahead = _point(-6 * timedelta(hours=1), received_age=timedelta(hours=20))
    corrected = _point(timedelta(hours=5))
    await subject.seed([ahead, corrected])

    assert await _latest(subject) == [stored_for(corrected)]


async def the_latest_live_reading_covers_each_component_and_metric(
    subject: LiveObservationSubject,
) -> None:
    newest = [
        _point(timedelta(minutes=index + 1), metric_key=metric_key, probe=probe)
        for index, (probe, metric_key) in enumerate(
            (probe, key) for probe in (0, 1) for key in ("water.ph", "water.dissolved_oxygen")
        )
    ]
    older = [_point(timedelta(hours=2), probe=probe) for probe in (0, 1)]
    await subject.seed([*newest, *older])

    expected = sorted(
        (stored_for(item) for item in newest), key=lambda i: (i.component_id, i.metric_key)
    )
    assert await _latest(subject) == expected


async def a_full_page_loses_the_newest_points(subject: LiveObservationSubject) -> None:
    points = [_point(MINUTE * age) for age in (4, 3, 2, 1)]
    await subject.seed(points)

    page = await subject.window(_device(), NOW - WEEK, NOW + MARGIN, 3, received_since=NOW - WEEK)

    assert page == [stored_for(item) for item in points[:3]]


async def the_window_is_half_open_and_reaches_past_now(subject: LiveObservationSubject) -> None:
    start, stop = NOW - timedelta(hours=2), NOW + MARGIN
    first = _point(timedelta(hours=2), received_age=MINUTE)
    ahead = _point(-timedelta(hours=11), received_age=MINUTE)
    outside = _point(-MARGIN, received_age=MINUTE)
    await subject.seed([first, ahead, outside])

    assert await subject.window(_device(), start, stop, 10, received_since=start) == [
        stored_for(first),
        stored_for(ahead),
    ]


async def the_limit_counts_only_rows_received_in_the_window(
    subject: LiveObservationSubject,
) -> None:
    received_since = NOW - timedelta(hours=2)
    late = _point(timedelta(hours=5), received_age=timedelta(hours=2))
    recent = _point(MINUTE)
    too_old = _point(timedelta(hours=4), received_age=timedelta(hours=2, microseconds=1))
    await subject.seed([late, recent, too_old])

    page = await subject.window(
        _device(), NOW - WEEK, NOW + MARGIN, 2, received_since=received_since
    )

    assert page == [stored_for(late), stored_for(recent)]


async def the_window_finds_a_receipt_of_any_age(subject: LiveObservationSubject) -> None:
    received_since = NOW - timedelta(hours=2)
    behind = _point(timedelta(days=6), received_age=timedelta(minutes=30))
    far_ahead = _point(-timedelta(days=400), received_age=timedelta(minutes=20), probe=1)
    current = _point(MINUTE)
    unrelated = [_point(timedelta(days=age)) for age in (1, 3, 5)]
    await subject.seed([behind, far_ahead, current, *unrelated])

    page = await subject.window(
        _device(), NOW - WEEK, MAX_TELEMETRY_TIME, 10, received_since=received_since
    )

    assert page == [stored_for(item) for item in (behind, current, far_ahead)]


async def a_window_without_receipts_is_empty(subject: LiveObservationSubject) -> None:
    await subject.seed([_point(timedelta(hours=3)), _point(timedelta(days=2))])

    page = await subject.window(
        _device(), NOW - WEEK, NOW + MARGIN, 10, received_since=NOW - timedelta(hours=2)
    )

    assert page == []


async def the_latest_live_reading_may_sit_on_a_bound(subject: LiveObservationSubject) -> None:
    first = _point(WEEK)
    replay = _point(WEEK, metric_key="water.dissolved_oxygen", replay=True)
    last = _point(-MARGIN + timedelta(microseconds=1), received_age=MINUTE, probe=1)
    outside = [
        _point(WEEK + timedelta(microseconds=1), received_age=MINUTE),
        _point(-MARGIN, received_age=MINUTE),
    ]
    await subject.seed([first, replay, last, *outside])

    assert await _latest(subject) == sorted(
        [stored_for(first), stored_for(last)], key=lambda item: item.component_id
    )


async def the_latest_live_reading_may_be_dated_far_ahead(
    subject: LiveObservationSubject,
) -> None:
    far_ahead = _point(-timedelta(days=400), received_age=timedelta(hours=3))
    at_the_end = _point(
        NOW - MAX_TELEMETRY_TIME + timedelta(microseconds=1), received_age=MINUTE, probe=1
    )
    older = [_point(timedelta(hours=5), probe=probe) for probe in (0, 1)]
    await subject.seed([far_ahead, at_the_end, *older])

    found = await subject.latest(_device(), NOW - WEEK, MAX_TELEMETRY_TIME)

    assert found == sorted(
        [stored_for(far_ahead), stored_for(at_the_end)], key=lambda item: item.component_id
    )


async def a_shared_time_never_brings_back_an_older_reading(
    subject: LiveObservationSubject,
) -> None:
    shared = _point(timedelta(hours=5))
    newer = _point(timedelta(hours=1))
    stopped = _point(timedelta(hours=5), probe=1)
    await subject.seed([shared, newer, stopped])

    assert await _latest(subject) == sorted(
        [stored_for(newer), stored_for(stopped)], key=lambda item: item.component_id
    )


async def another_tenant_is_never_read(subject: LiveObservationSubject) -> None:
    await subject.seed([_point(MINUTE, tenant_id=OTHER_TENANT)])

    assert await _latest(subject) == []
    assert (
        await subject.window(_device(), NOW - WEEK, NOW + MARGIN, 10, received_since=NOW - WEEK)
        == []
    )


LiveObservationCase = Callable[[LiveObservationSubject], Coroutine[Any, Any, None]]
LIVE_OBSERVATION_CONTRACT: tuple[LiveObservationCase, ...] = (
    a_replay_never_hides_an_older_live_reading,
    a_metric_with_only_replays_has_no_live_reading,
    the_latest_live_reading_is_the_last_received,
    the_latest_live_reading_covers_each_component_and_metric,
    a_full_page_loses_the_newest_points,
    the_window_is_half_open_and_reaches_past_now,
    the_limit_counts_only_rows_received_in_the_window,
    the_window_finds_a_receipt_of_any_age,
    a_window_without_receipts_is_empty,
    the_latest_live_reading_may_sit_on_a_bound,
    the_latest_live_reading_may_be_dated_far_ahead,
    a_shared_time_never_brings_back_an_older_reading,
    another_tenant_is_never_read,
)
