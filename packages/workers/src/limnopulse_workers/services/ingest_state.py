from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.domain.ingestion import (
    CertificateGuard,
    IngestMarks,
    IngressAcceptance,
    IngressAcceptanceResult,
    IngressCompletionOutcome,
    IngressEnvelope,
    IngressFence,
    ProviderPayloadRejection,
    SequenceEvent,
    build_ingest_marks,
    classify_component_sequence,
    provider_rejection_marks,
    resolution_horizons,
)
from limnopulse_core.repositories.ingestion import IngestStateRepository
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome


@dataclass(frozen=True)
class RecordedOutcome:
    result: IngressAcceptanceResult
    events: tuple[SequenceEvent, ...]


class IngestStateService:
    def __init__(
        self, repository: IngestStateRepository, *, clock: Callable[[], datetime] = utc_now
    ) -> None:
        self.repository = repository
        self.clock = clock

    async def is_completed(self, ingress_id: str) -> bool:
        return await self.repository.is_ingress_completed(ingress_id)

    async def advance_horizons(self, envelope: IngressEnvelope) -> None:
        await self.repository.advance_resolution_horizons(
            envelope.tenant_id, envelope.device_id, resolution_horizons(envelope.observations)
        )

    async def record_outcome(
        self,
        envelope: IngressEnvelope,
        outcome: PipelineOutcome,
        *,
        receive_count: int,
        certificate: CertificateGuard | None = None,
    ) -> RecordedOutcome:
        events: tuple[SequenceEvent, ...] = ()
        if not envelope.replay and receive_count == 1:
            events = await self._classify(envelope, outcome)
        now = self.clock()
        result = await self.repository.accept_ingress(
            IngressAcceptance(
                ingress_id=envelope.ingress_id,
                tenant_id=envelope.tenant_id,
                outcome=IngressCompletionOutcome.PROCESSED,
                completed_at=now,
                marks=build_ingest_marks(envelope, outcome, ingested_at=now),
                integration_guard=envelope.device_integration_id,
                certificate_guard=certificate,
            )
        )
        return RecordedOutcome(result, events if result is IngressAcceptanceResult.ACCEPTED else ())

    async def record_fence(
        self, envelope: IngressEnvelope, fence: IngressFence
    ) -> IngressAcceptanceResult:
        now = self.clock()
        return await self._complete(
            envelope.ingress_id,
            build_ingest_marks(envelope, None, fence=fence, ingested_at=now),
            now,
        )

    async def record_rejection(
        self, rejection: ProviderPayloadRejection
    ) -> IngressAcceptanceResult:
        return await self._complete(
            rejection.ingress_id, provider_rejection_marks(rejection), self.clock()
        )

    async def _complete(
        self, ingress_id: str, marks: IngestMarks, now: datetime
    ) -> IngressAcceptanceResult:
        return await self.repository.accept_ingress(
            IngressAcceptance(
                ingress_id=ingress_id,
                tenant_id=marks.tenant_id,
                outcome=IngressCompletionOutcome.FENCED,
                completed_at=now,
                marks=marks,
            )
        )

    async def _classify(
        self, envelope: IngressEnvelope, outcome: PipelineOutcome
    ) -> tuple[SequenceEvent, ...]:
        pairs: dict[str, list[tuple[datetime, int | None]]] = defaultdict(list)
        for observation in outcome.accepted:
            sequence = observation.observation.sequence
            if sequence is not None:
                pairs[observation.resolved.component_id].append(
                    (observation.observation.observed_at, sequence)
                )
        if not pairs:
            return ()
        states = await self.repository.get_component_states(envelope.tenant_id, sorted(pairs))
        events: list[SequenceEvent] = []
        for component_id in sorted(pairs):
            events.extend(
                classify_component_sequence(states.get(component_id), pairs[component_id])
            )
        return tuple(events)
