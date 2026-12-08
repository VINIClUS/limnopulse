from collections.abc import Awaitable, Sequence
from dataclasses import dataclass

from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.telemetry_v2 import MAX_OBSERVATIONS_PER_BATCH, CanonicalObservation
from limnopulse_core.repositories.telemetry_v2 import ObservationWriter


@dataclass(frozen=True)
class TelemetryWriteOutcome:
    v2_points: int


class ObservationWriteService:
    def __init__(self, *, writer: ObservationWriter) -> None:
        self.writer = writer

    async def write(self, observations: Sequence[CanonicalObservation]) -> TelemetryWriteOutcome:
        if len(observations) > MAX_OBSERVATIONS_PER_BATCH:
            raise TelemetryWriteError(
                f"telemetry batch exceeds {MAX_OBSERVATIONS_PER_BATCH} observations",
                retryable=False,
            )
        await _guarded(self.writer.write_observations(observations))
        return TelemetryWriteOutcome(v2_points=len(observations))


async def _guarded(write: Awaitable[None]) -> None:
    try:
        await write
    except TelemetryWriteError:
        raise
    except Exception as exc:
        raise TelemetryWriteError("telemetry write failed unexpectedly", retryable=False) from exc
