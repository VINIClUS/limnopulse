import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    Instant,
    ProviderObjectId,
    UsageCounter,
)
from limnopulse_core.domain.entitlement_decisions import tenant_limit
from limnopulse_core.domain.plans import (
    Entitlements,
    PlanKey,
    PlanVersion,
    PlanVersionId,
    catalog_plan_version,
)
from limnopulse_core.domain.v2_common import QuotaDimension, SafeId, Sha256Hex

SEND_LEASE = timedelta(minutes=10)
QUIET_PERIOD = timedelta(minutes=2)
SETTLE_AFTER = timedelta(minutes=5)
SETTLE_AFTER_FAILURES = 3
ANSWER_RETENTION = timedelta(days=30)
SOLD_PLAN_KEYS = (PlanKey.STARTER, PlanKey.FARM, PlanKey.PRO, PlanKey.BUSINESS)


class PlanChangeTiming(StrEnum):
    NOW = "now"
    PERIOD_END = "period_end"
    KEEP = "keep"


class PlanChangeState(StrEnum):
    OPEN = "open"
    APPLIED = "applied"
    CLOSED = "closed"


class PlanChangeFailure(StrEnum):
    PAYMENT_FAILED = "payment_failed"
    PAYMENT_NEEDS_CUSTOMER = "payment_needs_customer"
    SUBSCRIPTION_OWES = "subscription_owes"
    SUBSCRIPTION_ENDING = "subscription_ending"
    SUBSCRIPTION_MISSING = "no_active_subscription"
    CHANGE_SCHEDULED = "plan_change_scheduled"
    PROVIDER_REFUSED = "billing_provider_refused"
    NOT_APPLIED = "plan_change_not_applied"


def plan_change_request_hash(idempotency_key: str, timing: PlanChangeTiming) -> str:
    return sha256(json.dumps([idempotency_key, timing.value]).encode()).hexdigest()


def plan_key_of(plan_version_id: str) -> PlanKey:
    return PlanKey(plan_version_id.partition("@")[0])


class _Record(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)


class PlanChange(_Record):
    tenant_id: SafeId
    provider_customer_id: ProviderObjectId
    provider_subscription_id: ProviderObjectId
    request_hash: Sha256Hex
    target_plan_version_id: PlanVersionId
    timing: PlanChangeTiming
    effective_at: Instant
    attempt: Annotated[int, Field(ge=1)]
    state: PlanChangeState
    failure: PlanChangeFailure | None = None
    failures: Annotated[int, Field(ge=0)] = 0
    started_at: Instant
    lease_until: Instant | None = None
    last_ended_at: Instant | None = None
    settled_at: Instant | None = None
    version: Annotated[int, Field(ge=1)]
    schema_version: Literal[1] = 1

    @property
    def provider_key(self) -> str:
        return f"{self.tenant_id}:plan-change:{self.attempt}"

    def asks_for(self, target: PlanKey) -> bool:
        return plan_key_of(self.target_plan_version_id) is target


class PlanChangeAnswer(_Record):
    tenant_id: SafeId
    request_hash: Sha256Hex
    target_plan_version_id: PlanVersionId
    timing: PlanChangeTiming
    effective_at: Instant
    state: Literal[PlanChangeState.APPLIED, PlanChangeState.CLOSED]
    failure: PlanChangeFailure | None = None
    answered_at: Instant
    expires_at: Instant
    schema_version: Literal[1] = 1

    def asks_for(self, target: PlanKey) -> bool:
        return plan_key_of(self.target_plan_version_id) is target


def _replace(change: PlanChange, **changes: object) -> PlanChange:
    return PlanChange.model_validate({**dict(change), "version": change.version + 1, **changes})


def is_running(change: PlanChange, at: datetime) -> bool:
    return (
        change.state is PlanChangeState.OPEN
        and change.lease_until is not None
        and at < change.lease_until
    )


def is_quiet(change: PlanChange, at: datetime) -> bool:
    if change.lease_until is not None:
        return at >= change.lease_until
    return change.last_ended_at is None or at >= change.last_ended_at + QUIET_PERIOD


def is_settled_by_reading(change: PlanChange, at: datetime) -> bool:
    return not is_running(change, at) and (
        change.failures >= SETTLE_AFTER_FAILURES or at >= change.started_at + SETTLE_AFTER
    )


def _require_open(change: PlanChange) -> None:
    if change.state is not PlanChangeState.OPEN:
        raise ConflictError("the plan change is already answered")


def start_sending(change: PlanChange, at: datetime) -> PlanChange:
    _require_open(change)
    if is_running(change, at):
        raise ConflictError("the plan change is running")
    return _replace(change, lease_until=at + SEND_LEASE)


def end_without_answer(
    change: PlanChange, at: datetime, failure: PlanChangeFailure | None = None
) -> PlanChange:
    _require_open(change)
    return _replace(
        change,
        lease_until=None,
        last_ended_at=at,
        failures=change.failures + 1,
        failure=failure or change.failure,
    )


def settle(change: PlanChange, failure: PlanChangeFailure | None, at: datetime) -> PlanChange:
    _require_open(change)
    return _replace(
        change,
        state=PlanChangeState.APPLIED if failure is None else PlanChangeState.CLOSED,
        failure=failure,
        lease_until=None,
        settled_at=at,
    )


def answer_of(change: PlanChange, request_hash: str) -> PlanChangeAnswer:
    if change.settled_at is None:
        raise ValueError("an open plan change has no answer")
    return PlanChangeAnswer.model_validate(
        {
            "tenant_id": change.tenant_id,
            "request_hash": request_hash,
            "target_plan_version_id": change.target_plan_version_id,
            "timing": change.timing,
            "effective_at": change.effective_at,
            "state": change.state,
            "failure": change.failure,
            "answered_at": change.settled_at,
            "expires_at": change.settled_at + ANSWER_RETENTION,
        }
    )


def sold_plan(plan_key: PlanKey) -> PlanVersion | None:
    if plan_key not in SOLD_PLAN_KEYS:
        return None
    return catalog_plan_version(f"{plan_key.value}@1")


def change_timing(current_plan_version_id: str, target: PlanKey) -> PlanChangeTiming | None:
    current = plan_key_of(current_plan_version_id)
    if current not in SOLD_PLAN_KEYS or target not in SOLD_PLAN_KEYS:
        return None
    if target is current:
        return PlanChangeTiming.KEEP
    dearer = SOLD_PLAN_KEYS.index(target) > SOLD_PLAN_KEYS.index(current)
    return PlanChangeTiming.NOW if dearer else PlanChangeTiming.PERIOD_END


def is_in_effect(
    target_plan_version_id: str,
    timing: PlanChangeTiming,
    *,
    current: str,
    scheduled: str | None,
) -> bool:
    if timing is PlanChangeTiming.NOW:
        return current == target_plan_version_id
    return (current if scheduled is None else scheduled) == target_plan_version_id


class Fit(StrEnum):
    FITS = "fits"
    EXCEEDS = "exceeds"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class DimensionFit:
    dimension: QuotaDimension
    used: int | None
    limit: int
    fit: Fit


@dataclass(frozen=True)
class PlanFit:
    fit: Fit
    dimensions: tuple[DimensionFit, ...]


def _dimension_fit(
    dimension: QuotaDimension, counter: UsageCounter | None, limit: int
) -> DimensionFit:
    if counter is None or not counter.initialized:
        return DimensionFit(dimension, None, limit, Fit.UNKNOWN)
    fit = Fit.EXCEEDS if counter.used > limit else Fit.FITS
    return DimensionFit(dimension, counter.used, limit, fit)


def plan_fit(
    entitlements: Entitlements, counters: Mapping[QuotaDimension, UsageCounter | None]
) -> PlanFit:
    dimensions = tuple(
        _dimension_fit(dimension, counters.get(dimension), limit)
        for dimension in COUNTED_DIMENSIONS
        if (limit := tenant_limit(entitlements, dimension)) is not None
    )
    found = {item.fit for item in dimensions}
    worst = next(fit for fit in (Fit.EXCEEDS, Fit.UNKNOWN, Fit.FITS) if fit in found)
    return PlanFit(worst, dimensions)
