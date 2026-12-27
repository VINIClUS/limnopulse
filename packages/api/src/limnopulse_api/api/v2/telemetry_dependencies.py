from collections.abc import Callable
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, HTTPException, Request

from limnopulse_api.services.telemetry_v2 import HistoryGate
from limnopulse_core.repositories.telemetry_v2 import LiveObservationReader, ObservationReader


def get_observation_reader(request: Request) -> ObservationReader:
    reader: ObservationReader | None = getattr(request.app.state, "observation_reader", None)
    if reader is None:
        raise HTTPException(status_code=503, detail="service unavailable")
    return reader


def get_live_observation_reader(request: Request) -> LiveObservationReader | None:
    reader: LiveObservationReader | None = getattr(request.app.state, "observation_reader", None)
    return reader


def get_history_gate(request: Request) -> HistoryGate | None:
    gate: HistoryGate | None = getattr(request.app.state, "history_gate", None)
    return gate


def _utc_now() -> datetime:
    return datetime.now(UTC)


def get_clock() -> Callable[[], datetime]:
    return _utc_now


ObservationReaderDep = Annotated[ObservationReader, Depends(get_observation_reader)]
LiveObservationReaderDep = Annotated[
    LiveObservationReader | None, Depends(get_live_observation_reader)
]
HistoryGateDep = Annotated[HistoryGate | None, Depends(get_history_gate)]
ClockDep = Annotated[Callable[[], datetime], Depends(get_clock)]
