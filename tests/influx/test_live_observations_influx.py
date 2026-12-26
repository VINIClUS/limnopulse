from collections.abc import Iterator, Sequence
from datetime import datetime

import pytest

from limnopulse_api.adapters.influxdb_v2_reader import InfluxObservationReader
from limnopulse_core.domain.telemetry_v2 import CanonicalObservation, StoredObservation
from limnopulse_core.domain.telemetry_v2_schema import encode_observation_line
from limnopulse_core.repositories.telemetry_v2 import ObservationSelector
from tests.support.influx_harness import influx_clients, influx_settings, write_lines
from tests.support.live_observation_kits import (
    LIVE_OBSERVATION_CONTRACT,
    TENANT,
    LiveObservationCase,
)


class InfluxSubject:
    def __init__(self, reader: InfluxObservationReader, bucket: str) -> None:
        self.reader = reader
        self.bucket = bucket

    async def seed(self, items: Sequence[CanonicalObservation]) -> None:
        write_lines(self.bucket, [encode_observation_line(item) for item in items])

    async def window(
        self,
        selector: ObservationSelector,
        start: datetime,
        stop: datetime,
        limit: int,
        *,
        received_since: datetime,
    ) -> list[StoredObservation]:
        return await self.reader.query_received_observations(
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
        return await self.reader.query_latest_live_observations(
            tenant_id=TENANT, selector=selector, start=start, stop=stop
        )


@pytest.fixture
def subject(influx_bucket: str) -> Iterator[InfluxSubject]:
    with influx_clients(influx_bucket) as (query_api, _):
        reader = InfluxObservationReader(
            query_api=query_api, org=influx_settings().org, bucket=influx_bucket
        )
        yield InfluxSubject(reader, influx_bucket)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", LIVE_OBSERVATION_CONTRACT, ids=lambda case: case.__name__)
async def test_the_store_passes_the_live_observation_contract(
    case: LiveObservationCase, subject: InfluxSubject
) -> None:
    await case(subject)
