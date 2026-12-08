import asyncio
import dataclasses
import inspect
from collections.abc import Sequence

import pytest

from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.telemetry_v2 import MAX_OBSERVATIONS_PER_BATCH, CanonicalObservation
from limnopulse_core.services.telemetry_v2_writes import (
    ObservationWriteService,
    TelemetryWriteOutcome,
)
from tests.support.telemetry_v2_vectors import scenario


class FakeObservationWriter:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.batches: list[list[CanonicalObservation]] = []

    async def write_observations(self, observations: Sequence[CanonicalObservation]) -> None:
        self.batches.append(list(observations))
        if self.error is not None:
            raise self.error

    @property
    def written(self) -> list[CanonicalObservation]:
        return [item for batch in self.batches for item in batch]


def _batch(size: int) -> list[CanonicalObservation]:
    observations = scenario("multi_point_series").observations
    return [observations[index % len(observations)] for index in range(size)]


def test_the_write_service_takes_only_the_observation_writer() -> None:
    parameters = inspect.signature(ObservationWriteService).parameters

    assert list(parameters) == ["writer"]
    assert parameters["writer"].kind is inspect.Parameter.KEYWORD_ONLY
    with pytest.raises(TypeError):
        ObservationWriteService(FakeObservationWriter())  # type: ignore[misc]


def test_the_write_outcome_counts_only_v2_points() -> None:
    assert [field.name for field in dataclasses.fields(TelemetryWriteOutcome)] == ["v2_points"]
    with pytest.raises(dataclasses.FrozenInstanceError):
        TelemetryWriteOutcome(v2_points=1).v2_points = 2  # type: ignore[misc]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["legacy_sample", "two_probes_same_metric", "relocation"])
async def test_every_observation_is_written_in_one_call(name: str) -> None:
    item = scenario(name)
    writer = FakeObservationWriter()

    outcome = await ObservationWriteService(writer=writer).write(item.observations)

    assert outcome == TelemetryWriteOutcome(v2_points=len(item.observations))
    assert writer.batches == [list(item.observations)]


@pytest.mark.asyncio
async def test_an_empty_batch_writes_zero_points() -> None:
    writer = FakeObservationWriter()

    outcome = await ObservationWriteService(writer=writer).write(())

    assert outcome.v2_points == 0
    assert writer.written == []


@pytest.mark.asyncio
@pytest.mark.parametrize("retryable", [True, False])
async def test_a_classified_writer_failure_propagates_unchanged(retryable: bool) -> None:
    error = TelemetryWriteError("v2 write failed", retryable=retryable)

    with pytest.raises(TelemetryWriteError) as raised:
        await ObservationWriteService(writer=FakeObservationWriter(error)).write(
            scenario("legacy_sample").observations
        )

    assert raised.value is error


@pytest.mark.asyncio
async def test_an_unclassified_writer_failure_is_a_permanent_telemetry_write_error() -> None:
    error = RuntimeError("boom")

    with pytest.raises(TelemetryWriteError) as raised:
        await ObservationWriteService(writer=FakeObservationWriter(error)).write(
            scenario("legacy_sample").observations
        )

    assert raised.value.retryable is False
    assert raised.value.__cause__ is error


@pytest.mark.asyncio
async def test_writer_cancellation_propagates_unwrapped() -> None:
    writer = FakeObservationWriter(asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await ObservationWriteService(writer=writer).write(scenario("legacy_sample").observations)


@pytest.mark.asyncio
async def test_batch_at_the_limit_is_accepted() -> None:
    writer = FakeObservationWriter()

    outcome = await ObservationWriteService(writer=writer).write(_batch(MAX_OBSERVATIONS_PER_BATCH))

    assert MAX_OBSERVATIONS_PER_BATCH == 1000
    assert outcome.v2_points == MAX_OBSERVATIONS_PER_BATCH
    assert len(writer.written) == MAX_OBSERVATIONS_PER_BATCH


@pytest.mark.asyncio
async def test_batch_over_the_limit_is_rejected_before_any_write() -> None:
    writer = FakeObservationWriter()

    with pytest.raises(TelemetryWriteError) as raised:
        await ObservationWriteService(writer=writer).write(_batch(MAX_OBSERVATIONS_PER_BATCH + 1))

    assert raised.value.retryable is False
    assert writer.batches == []
