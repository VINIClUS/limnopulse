import logging
import math
import random as _random
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import TelemetryWriteError
from limnopulse_core.domain.backoff import full_jitter_backoff_seconds
from limnopulse_core.domain.ingestion import (
    INGRESS_ENVELOPE_SCHEMA,
    INGRESS_FAILURE_TABLE,
    INGRESS_RETRY_ATTEMPTS,
    PROVIDER_PENDING_RETRY_FLOOR_SECONDS,
    CertificateGuard,
    IngressAcceptanceResult,
    IngressAdmissionDenied,
    IngressDefer,
    IngressDeferReason,
    IngressEnvelope,
    IngressFailureCategory,
    IngressFence,
    IngressRecord,
    IngressRecordAction,
    ProviderAdmission,
    ProviderAdmitted,
    ProviderPayloadRejection,
    ProviderPending,
    SequenceEvent,
    TrustedIngress,
    build_quarantine_entries,
    provider_pending_may_retry,
    provider_rejection_quarantine_entry,
)
from limnopulse_core.domain.provider_ingress import (
    PROVIDER_INGRESS_SCHEMA,
    ProviderIngressMessage,
)
from limnopulse_core.domain.telemetry_v2 import SourceObservation, TrustedSourceContext
from limnopulse_core.repositories.ingestion import (
    IngressRateLimiter,
    QuarantineRepository,
    TelemetryMetrics,
    TrustedMapping,
)
from limnopulse_workers.services.ingest_state import RecordedOutcome
from limnopulse_workers.services.suspension_gate import Admission, SuspensionGate
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome

logger = logging.getLogger("limnopulse.telemetry.ingest")

_Category = IngressFailureCategory
_STORE_ERRORS = (BotoCoreError, ClientError)
_DENIED = "ingest_admission_denied_total"


@dataclass(frozen=True)
class RecordDecision:
    action: IngressRecordAction
    delay_seconds: int | None
    category: IngressFailureCategory
    counts_attempt: bool = True


@dataclass(frozen=True)
class RetryPolicy:
    base: int = 30
    cap: int = 900
    max_attempts: int = INGRESS_RETRY_ATTEMPTS
    random: Callable[[], float] = _random.random

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")

    def backoff(self, attempt: int) -> int:
        return full_jitter_backoff_seconds(
            attempt, base=self.base, cap=self.cap, random=self.random
        )

    def decision(
        self,
        category: IngressFailureCategory,
        attempt: int,
        *,
        floor: int = 0,
        counts_attempt: bool = True,
    ) -> RecordDecision:
        action = INGRESS_FAILURE_TABLE[category][1]
        if action is not IngressRecordAction.RETRY:
            return RecordDecision(action, None, category)
        if counts_attempt and attempt >= self.max_attempts:
            return RecordDecision(IngressRecordAction.DEAD_LETTER, None, category)
        delay = max(floor, self.backoff(attempt)) if counts_attempt else max(floor, 1)
        return RecordDecision(IngressRecordAction.RETRY, delay, category, counts_attempt)


class IngestPipeline(Protocol):
    """The `TelemetryPipeline.ingest` surface the processor uses."""

    async def ingest(
        self, context: TrustedSourceContext, observations: tuple[SourceObservation, ...]
    ) -> PipelineOutcome: ...


class IngestState(Protocol):
    async def is_completed(self, ingress_id: str) -> bool: ...

    async def advance_horizons(self, envelope: IngressEnvelope) -> None: ...

    async def record_outcome(
        self,
        envelope: IngressEnvelope,
        outcome: PipelineOutcome,
        *,
        attempt: int,
        certificate: CertificateGuard | None = None,
    ) -> RecordedOutcome: ...

    async def record_fence(
        self, envelope: IngressEnvelope, fence: IngressFence
    ) -> IngressAcceptanceResult: ...

    async def record_rejection(
        self, rejection: ProviderPayloadRejection
    ) -> IngressAcceptanceResult: ...


class ProviderMapping(Protocol):
    def ingress_id(self, message: ProviderIngressMessage) -> str: ...

    async def admit(self, message: ProviderIngressMessage) -> ProviderAdmission: ...


@dataclass(frozen=True)
class ProviderIngress:
    mapping: ProviderMapping
    limiter: IngressRateLimiter
    monotonic: Callable[[], float] = field(default=time.monotonic)


@dataclass(frozen=True)
class _Verdict:
    category: IngressFailureCategory
    floor: int = 0
    counts_attempt: bool = True


class _SchemaProbe(BaseModel):
    model_config = ConfigDict(extra="ignore")

    schema_: str | None = Field(default=None, alias="schema")


class _ContractViolation(Exception):
    """A `ValueError` raised by the pipeline itself (unknown mapping version, over-limit batch)."""


class _AcceptanceContended(Exception):
    pass


class IngestMessageProcessor:
    def __init__(
        self,
        *,
        mapping: TrustedMapping,
        pipeline: IngestPipeline,
        quarantine: QuarantineRepository,
        state: IngestState,
        metrics: TelemetryMetrics,
        clock: Callable[[], datetime],
        provider: ProviderIngress,
        suspension: SuspensionGate,
        retry: RetryPolicy | None = None,
    ) -> None:
        self.mapping = mapping
        self.pipeline = pipeline
        self.quarantine = quarantine
        self.state = state
        self.metrics = metrics
        self.clock = clock
        self.retry = retry or RetryPolicy()
        self.provider = provider
        self.suspension = suspension

    async def process(self, record: IngressRecord) -> RecordDecision:
        verdict = await self._categorize(record)
        category = verdict.category
        if category not in (_Category.PROCESSED, _Category.FENCED, _Category.DUPLICATE):
            logger.warning("ingress record not processed: category=%s", category.value)
        return self.retry.decision(
            category, record.attempt, floor=verdict.floor, counts_attempt=verdict.counts_attempt
        )

    async def _categorize(self, record: IngressRecord) -> _Verdict:
        schema = _schema_of(record.body)
        try:
            if schema == INGRESS_ENVELOPE_SCHEMA:
                return await self._categorize_envelope(record)
            if schema == PROVIDER_INGRESS_SCHEMA:
                return await self._categorize_provider(record, self.provider)
            return _Verdict(_Category.ENVELOPE_INVALID)
        except TelemetryWriteError as error:
            self._increment(
                "ingress_write_failures_total", retryable="true" if error.retryable else "false"
            )
            return _Verdict(
                _Category.WRITE_RETRYABLE if error.retryable else _Category.WRITE_PERMANENT
            )
        except (*_STORE_ERRORS, _AcceptanceContended):
            return _Verdict(_Category.STORE_UNAVAILABLE)
        except _ContractViolation:
            return _Verdict(_Category.CONTRACT_VIOLATION)
        except Exception:
            return _Verdict(_Category.UNEXPECTED)

    async def _categorize_envelope(self, record: IngressRecord) -> _Verdict:
        try:
            envelope = IngressEnvelope.model_validate_json(record.body)
        except ValueError:
            return _Verdict(_Category.ENVELOPE_INVALID)
        if not envelope.replay:
            return _Verdict(_Category.ENVELOPE_INVALID)
        if await self.state.is_completed(envelope.ingress_id):
            return _Verdict(_Category.DUPLICATE)
        result = await self.mapping.fence(envelope)
        if isinstance(result, IngressDefer):
            return self._defer(result.reason)
        if isinstance(result, IngressFence):
            return await self._fence(envelope, result)
        return await self._ingest(envelope, result, record.attempt, None)

    async def _categorize_provider(
        self, record: IngressRecord, provider: ProviderIngress
    ) -> _Verdict:
        try:
            wire = ProviderIngressMessage.model_validate_json(record.body)
        except ValueError:
            return _Verdict(_Category.ENVELOPE_INVALID)
        retry_after = provider.limiter.try_acquire(
            wire.device_integration_id, now=provider.monotonic()
        )
        if retry_after is not None:
            return self._defer(
                IngressDeferReason.RATE_LIMITED,
                floor=math.ceil(retry_after),
                counts_attempt=False,
            )
        if await self.state.is_completed(provider.mapping.ingress_id(wire)):
            return _Verdict(_Category.DUPLICATE)
        admission = await provider.mapping.admit(wire)
        if isinstance(admission, ProviderAdmitted):
            return await self._ingest(
                admission.envelope,
                admission.trusted,
                record.attempt,
                admission.certificate,
            )
        if isinstance(admission, ProviderPayloadRejection):
            return await self._reject_payload(admission)
        if isinstance(admission, ProviderPending):
            if provider_pending_may_retry(admission, now=self.clock(), attempt=record.attempt):
                return self._defer(
                    IngressDeferReason.CREDENTIAL_PENDING,
                    floor=PROVIDER_PENDING_RETRY_FLOOR_SECONDS,
                )
            return self._reject(IngressAdmissionDenied.CREDENTIAL_INACTIVE)
        return self._reject(admission.reason)

    def _defer(
        self, reason: IngressDeferReason, *, floor: int = 0, counts_attempt: bool = True
    ) -> _Verdict:
        self._increment("ingress_deferred_total", reason=reason.value)
        return _Verdict(_Category.DEFERRED, floor, counts_attempt)

    def _reject(self, reason: IngressAdmissionDenied) -> _Verdict:
        self._increment(_DENIED, reason=reason.value)
        return _Verdict(_Category.REJECTED)

    async def _fence(self, envelope: IngressEnvelope, fence: IngressFence) -> _Verdict:
        if not fence.account_verified:
            self._increment("ingress_fenced_total", reason=fence.reason.value)
            return _Verdict(_Category.FENCED_UNVERIFIED)
        rows = build_quarantine_entries(envelope, fence=fence, now=self.clock())
        await self.quarantine.put_quarantine_entries(rows)
        _require_completed(await self.state.record_fence(envelope, fence))
        self._increment("ingress_fenced_total", reason=fence.reason.value)
        return _Verdict(_Category.FENCED)

    async def _reject_payload(self, rejection: ProviderPayloadRejection) -> _Verdict:
        await self.quarantine.put_quarantine_entries(
            [provider_rejection_quarantine_entry(rejection, now=self.clock())]
        )
        _require_completed(await self.state.record_rejection(rejection))
        self._increment("ingress_fenced_total", reason=rejection.reason.value)
        return _Verdict(_Category.FENCED)

    async def _ingest(
        self,
        envelope: IngressEnvelope,
        trusted: TrustedIngress,
        attempt: int,
        certificate: CertificateGuard | None,
    ) -> _Verdict:
        admission = await self.suspension.admission(
            trusted.context.tenant_id, received_at=envelope.received_at, at=self.clock()
        )
        if admission is Admission.DROP:
            self._increment("ingress_suspension_dropped_total")
            return _Verdict(_Category.REJECTED)
        if admission is Admission.RETRY:
            return _Verdict(_Category.STORE_UNAVAILABLE)
        await self.state.advance_horizons(envelope)
        started = self.clock()
        try:
            outcome = await self.pipeline.ingest(trusted.context, trusted.observations)
        except ValueError as error:
            raise _ContractViolation from error
        duration = max((self.clock() - started).total_seconds(), 0.0)
        rows = build_quarantine_entries(envelope, outcome=outcome, now=self.clock())
        if rows:
            await self.quarantine.put_quarantine_entries(rows)
        recorded = await self.state.record_outcome(
            envelope, outcome, attempt=attempt, certificate=certificate
        )
        if recorded.result is IngressAcceptanceResult.ACCEPTED:
            self._emit_processed(outcome, recorded.events, duration)
            if admission is Admission.WOULD_DROP:
                self._increment("ingress_suspension_would_drop_total")
            return _Verdict(_Category.PROCESSED)
        if recorded.result is IngressAcceptanceResult.ALREADY_COMPLETED:
            return _Verdict(_Category.DUPLICATE)
        if recorded.result is IngressAcceptanceResult.CREDENTIAL_NOT_ENABLED:
            return self._reject(IngressAdmissionDenied.CREDENTIAL_INACTIVE)
        if recorded.result is IngressAcceptanceResult.CONTENDED:
            raise _AcceptanceContended
        return await self._refence(envelope)

    async def _refence(self, envelope: IngressEnvelope) -> _Verdict:
        result = await self.mapping.fence(envelope)
        if isinstance(result, IngressFence):
            return await self._fence(envelope, result)
        if isinstance(result, IngressDefer):
            return self._defer(result.reason)
        return self._defer(IngressDeferReason.INTEGRATION_NOT_ACTIVE)

    def _emit_processed(
        self, outcome: PipelineOutcome, events: tuple[SequenceEvent, ...], duration: float
    ) -> None:
        if outcome.accepted:
            self._increment("ingress_observations_total", len(outcome.accepted), result="accepted")
        if outcome.quarantined:
            self._increment(
                "ingress_observations_total", len(outcome.quarantined), result="quarantined"
            )
        reasons = Counter(item.reason.value for item in outcome.quarantined)
        for reason, count in sorted(reasons.items()):
            self._increment("ingress_quarantined_total", count, reason=reason)
        flags = Counter(
            flag.value for observation in outcome.accepted for flag in observation.quality.flags
        )
        for flag, count in sorted(flags.items()):
            self._increment("ingress_quality_flags_total", count, flag=flag)
        for event, count in Counter(event.value for event in events).items():
            self._increment("ingress_sequence_events_total", count, event=event)
        try:
            self.metrics.observe("ingress_normalization_duration_seconds", duration)
        except Exception as error:
            _metric_failed("ingress_normalization_duration_seconds", error)

    def _increment(self, name: str, value: int = 1, **labels: str) -> None:
        try:
            self.metrics.increment(name, value, **labels)
        except Exception as error:
            _metric_failed(name, error)


def _schema_of(body: str) -> str | None:
    try:
        return _SchemaProbe.model_validate_json(body).schema_
    except ValueError:
        return None


def _require_completed(result: IngressAcceptanceResult) -> None:
    if result is IngressAcceptanceResult.CONTENDED:
        raise _AcceptanceContended


def _metric_failed(name: str, error: Exception) -> None:
    logger.warning("ingress metric failed: metric=%s (%s)", name, type(error).__name__)
