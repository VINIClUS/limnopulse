from collections.abc import Sequence
from datetime import datetime, timedelta

import pytest

from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_core.domain.telemetry_v2 import CanonicalObservation, StoredObservation
from limnopulse_core.repositories.telemetry_v2 import LiveObservationReader, ObservationSelector
from tests.support.canonical_observations import stored_for
from tests.support.live_observation_kits import (
    LIVE_OBSERVATION_CONTRACT,
    NOW,
    TENANT,
    WEEK,
    InMemoryObservationStore,
    LiveObservationCase,
)


class FakeSubject:
    def __init__(self) -> None:
        self.store = InMemoryObservationStore()

    async def seed(self, items: Sequence[CanonicalObservation]) -> None:
        for item in items:
            self.store.add(item.resolved.tenant_id, [stored_for(item)])

    async def window(
        self,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
        limit: int,
        *,
        received_since: datetime,
    ) -> list[StoredObservation]:
        return await self.store.query_received_observations(
            tenant_id=TENANT,
            selector=selector,
            start=start,
            stop=stop,
            received_since=received_since,
            limit=limit,
        )

    async def latest(
        self, selector: ObservationSelector, start: datetime, stop: datetime
    ) -> list[StoredObservation]:
        return await self.store.query_latest_live_observations(
            tenant_id=TENANT, selector=selector, start=start, stop=stop
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("case", LIVE_OBSERVATION_CONTRACT, ids=lambda case: case.__name__)
async def test_the_fake_passes_the_live_observation_contract(case: LiveObservationCase) -> None:
    await case(FakeSubject())


class RecordingQueryApi:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def query(self, query: str, org: str) -> list[object]:
        self.queries.append(query)
        return []


def test_the_fake_and_the_reader_implement_the_live_port() -> None:
    reader = InfluxObservationReader(query_api=RecordingQueryApi(), org="org", bucket="raw")

    assert isinstance(reader, LiveObservationReader)
    assert isinstance(InMemoryObservationStore(), LiveObservationReader)


@pytest.mark.asyncio
async def test_only_the_live_query_drops_replays() -> None:
    api = RecordingQueryApi()
    reader = InfluxObservationReader(query_api=api, org="org", bucket="raw")
    selector = ObservationSelector("device", "dev_" + "2" * 32)

    await reader.query_latest_observations(
        tenant_id=TENANT, selector=selector, metric_keys=None, lookback=WEEK, now=NOW
    )
    await reader.query_latest_live_observations(
        tenant_id=TENANT, selector=selector, start=NOW - WEEK, stop=NOW
    )

    existing, live = api.queries
    assert "replay" not in existing and "received_at_ns" not in existing
    pivot, without_replay, last = (live.index(part) for part in ("pivot(", '/"replay"/', "last("))
    assert pivot < without_replay < last


@pytest.mark.asyncio
async def test_each_live_query_reads_the_whole_range_once_and_by_named_fields() -> None:
    api = RecordingQueryApi()
    reader = InfluxObservationReader(query_api=api, org="org", bucket="raw")
    selector = ObservationSelector("device", "dev_" + "2" * 32)

    await reader.query_received_observations(
        tenant_id=TENANT,
        selector=selector,
        start=NOW - WEEK,
        stop=NOW,
        received_since=NOW - timedelta(hours=2),
        limit=10,
    )
    await reader.query_latest_live_observations(
        tenant_id=TENANT, selector=selector, start=NOW - WEEK, stop=NOW
    )

    for query in api.queries:
        whole_range = f'points(start: time(v: "{(NOW - WEEK):%Y-%m-%dT%H:%M:%S}'
        assert query.count(whole_range) == 1
        assert '"_field"] ==' in query[query.index(whole_range) :].splitlines()[1]
