from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from limnopulse_core.domain.telemetry_v2 import (
    CanonicalObservation,
    NormalizationResult,
    QuarantinedObservation,
    SourceObservation,
    TrustedSourceContext,
)
from limnopulse_core.services.telemetry_v2_writes import (
    ObservationWriteService,
    TelemetryWriteOutcome,
)
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer


@dataclass(frozen=True)
class PipelineOutcome:
    written: TelemetryWriteOutcome
    quarantined: tuple[QuarantinedObservation, ...]
    counts: Mapping[str, int]  # read-only; closed keys of `NormalizationResult.counts()`
    # The observations actually written; P3 derives ingest marks and sequence events from them.
    accepted: tuple[CanonicalObservation, ...] = ()


class TelemetryPipeline:
    def __init__(
        self, *, normalizer: TelemetryNormalizer, write_service: ObservationWriteService
    ) -> None:
        self.normalizer = normalizer
        self.write_service = write_service

    async def ingest(
        self, context: TrustedSourceContext, observations: Sequence[SourceObservation]
    ) -> PipelineOutcome:
        normalized = await self.normalizer.normalize(context, observations)
        written = await self.write_service.write(normalized.accepted)
        return PipelineOutcome(
            written=written,
            quarantined=normalized.quarantined,
            counts=MappingProxyType(dict(normalized.counts())),
            accepted=normalized.accepted,
        )
