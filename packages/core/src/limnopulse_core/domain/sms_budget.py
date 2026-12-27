from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.entitlement_decisions import (
    EntitlementAction,
    TenantEntitlements,
    Verdict,
    decide_action,
)
from limnopulse_core.domain.plans import PlanVersionId
from limnopulse_core.domain.v2_common import SafeId

PERIOD_PATTERN = r"^[0-9]{4}-(?:0[1-9]|1[0-2])$"

MinorUnits = Annotated[int, Field(ge=0)]
Count = Annotated[int, Field(ge=0)]
SmsPeriod = Annotated[str, Field(pattern=PERIOD_PATTERN)]


class SmsCountry(StrEnum):
    BR = "BR"
    US = "US"


class SmsReservationState(StrEnum):
    RESERVED = "reserved"
    RELEASED = "released"
    PROVIDER_CALL_STARTED = "provider_call_started"
    ACCEPTED = "accepted"
    AMBIGUOUS = "ambiguous"
    NOT_CHARGED = "not_charged"
    SETTLED = "settled"


class SmsDenial(StrEnum):
    NOT_ENTITLED = "sms_not_entitled"
    COUNTRY_NOT_READY = "sms_country_not_ready"
    PRICE_ABOVE_CAP = "sms_price_above_cap"
    CALLS_EXHAUSTED = "sms_calls_exhausted"
    BUDGET_EXHAUSTED = "sms_budget_exhausted"


SMS_RESERVATION_TRANSITIONS: Mapping[SmsReservationState, frozenset[SmsReservationState]] = (
    MappingProxyType(
        {
            SmsReservationState.RESERVED: frozenset(
                {SmsReservationState.RELEASED, SmsReservationState.PROVIDER_CALL_STARTED}
            ),
            SmsReservationState.PROVIDER_CALL_STARTED: frozenset(
                {
                    SmsReservationState.ACCEPTED,
                    SmsReservationState.AMBIGUOUS,
                    SmsReservationState.NOT_CHARGED,
                    SmsReservationState.SETTLED,
                }
            ),
            SmsReservationState.ACCEPTED: frozenset({SmsReservationState.SETTLED}),
            SmsReservationState.AMBIGUOUS: frozenset(
                {
                    SmsReservationState.ACCEPTED,
                    SmsReservationState.NOT_CHARGED,
                    SmsReservationState.SETTLED,
                }
            ),
        }
    )
)


SUPERSEDING = frozenset({SmsReservationState.SETTLED})


class SmsBudgetPeriod(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: SafeId
    period: SmsPeriod
    plan_version_id: PlanVersionId
    snapshot_version: int = Field(ge=1)
    currency: Literal["USD"]
    message_limit: Count
    monetary_limit_minor: MinorUnits
    max_price_per_message_minor: MinorUnits
    calls_reserved: Count
    calls_started: Count
    monetary_reserved_minor: MinorUnits
    monetary_settled_minor: MinorUnits
    monetary_released_minor: MinorUnits
    version: int = Field(ge=1)


class SmsReservation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    reservation_id: SafeId
    tenant_id: SafeId
    period: SmsPeriod
    amount_minor: int = Field(ge=1)
    state: SmsReservationState
    settled_minor: MinorUnits | None = None


@dataclass(frozen=True)
class SmsRequest:
    destination_country: str
    ready_countries: frozenset[SmsCountry]
    price_minor: int


@dataclass(frozen=True)
class SmsLedger:
    period: SmsBudgetPeriod
    reservation: SmsReservation


def new_sms_budget_period(period: str, entitlements: TenantEntitlements) -> SmsBudgetPeriod:
    sms = entitlements.plan.entitlements.sms
    return SmsBudgetPeriod(
        tenant_id=entitlements.snapshot.tenant_id,
        period=period,
        plan_version_id=entitlements.plan.plan_version_id,
        snapshot_version=entitlements.snapshot.snapshot_version,
        currency=sms.monthly_budget_currency,
        message_limit=sms.monthly_messages_max,
        monetary_limit_minor=sms.monthly_budget_minor,
        max_price_per_message_minor=sms.max_price_per_message_minor,
        calls_reserved=0,
        calls_started=0,
        monetary_reserved_minor=0,
        monetary_settled_minor=0,
        monetary_released_minor=0,
        version=1,
    )


def align_sms_budget_period(
    period: SmsBudgetPeriod, entitlements: TenantEntitlements
) -> SmsBudgetPeriod:
    _require_tenant(period.tenant_id, entitlements)
    if entitlements.snapshot.snapshot_version < period.snapshot_version:
        raise ConflictError("the SMS budget period follows a newer entitlement snapshot")
    fresh = new_sms_budget_period(period.period, entitlements)
    aligned = _changed(
        period,
        plan_version_id=fresh.plan_version_id,
        snapshot_version=fresh.snapshot_version,
        message_limit=fresh.message_limit,
        monetary_limit_minor=fresh.monetary_limit_minor,
        max_price_per_message_minor=fresh.max_price_per_message_minor,
    )
    return period if aligned == period else _bumped(aligned)


def check_sms(
    period: SmsBudgetPeriod,
    request: SmsRequest,
    entitlements: TenantEntitlements,
    at: datetime,
) -> SmsDenial | None:
    _require_tenant(period.tenant_id, entitlements)
    if period.snapshot_version != entitlements.snapshot.snapshot_version:
        raise ConflictError("the SMS budget period is not aligned with the entitlement snapshot")
    if not _is_entitled(entitlements, at):
        return SmsDenial.NOT_ENTITLED
    if request.destination_country not in request.ready_countries:
        return SmsDenial.COUNTRY_NOT_READY
    if not 0 < request.price_minor <= period.max_price_per_message_minor:
        return SmsDenial.PRICE_ABOVE_CAP
    if period.calls_reserved + period.calls_started >= period.message_limit:
        return SmsDenial.CALLS_EXHAUSTED
    committed = period.monetary_reserved_minor + period.monetary_settled_minor
    if committed + request.price_minor > period.monetary_limit_minor:
        return SmsDenial.BUDGET_EXHAUSTED
    return None


def reserve_sms(
    period: SmsBudgetPeriod,
    reservation_id: str,
    request: SmsRequest,
    entitlements: TenantEntitlements,
    at: datetime,
) -> SmsLedger | SmsDenial:
    denial = check_sms(period, request, entitlements, at)
    if denial is not None:
        return denial
    return SmsLedger(
        period=_bumped(
            period,
            calls_reserved=period.calls_reserved + 1,
            monetary_reserved_minor=period.monetary_reserved_minor + request.price_minor,
        ),
        reservation=SmsReservation(
            reservation_id=reservation_id,
            tenant_id=period.tenant_id,
            period=period.period,
            amount_minor=request.price_minor,
            state=SmsReservationState.RESERVED,
        ),
    )


def release_before_call(ledger: SmsLedger) -> SmsLedger:
    target = SmsReservationState.RELEASED
    if _is_repeat(ledger, target):
        return ledger
    amount = ledger.reservation.amount_minor
    return _advanced(
        ledger,
        target,
        calls_reserved=ledger.period.calls_reserved - 1,
        monetary_reserved_minor=ledger.period.monetary_reserved_minor - amount,
        monetary_released_minor=ledger.period.monetary_released_minor + amount,
    )


def start_provider_call(
    ledger: SmsLedger, entitlements: TenantEntitlements, at: datetime
) -> SmsLedger | SmsDenial:
    target = SmsReservationState.PROVIDER_CALL_STARTED
    if _is_repeat(ledger, target):
        raise ConflictError("the provider call of this reservation already started")
    _require_tenant(ledger.period.tenant_id, entitlements)
    if not _is_entitled(entitlements, at):
        return SmsDenial.NOT_ENTITLED
    return _advanced(
        ledger,
        target,
        calls_reserved=ledger.period.calls_reserved - 1,
        calls_started=ledger.period.calls_started + 1,
    )


def record_accepted(ledger: SmsLedger) -> SmsLedger:
    target = SmsReservationState.ACCEPTED
    return ledger if _is_repeat(ledger, target, SUPERSEDING) else _advanced(ledger, target)


def record_ambiguous(ledger: SmsLedger) -> SmsLedger:
    target = SmsReservationState.AMBIGUOUS
    return ledger if _is_repeat(ledger, target, SUPERSEDING) else _advanced(ledger, target)


def record_not_charged(ledger: SmsLedger) -> SmsLedger:
    target = SmsReservationState.NOT_CHARGED
    if _is_repeat(ledger, target):
        return ledger
    amount = ledger.reservation.amount_minor
    return _advanced(
        ledger,
        target,
        monetary_reserved_minor=ledger.period.monetary_reserved_minor - amount,
        monetary_released_minor=ledger.period.monetary_released_minor + amount,
    )


def settle_cost(ledger: SmsLedger, actual_minor: int) -> SmsLedger:
    if actual_minor < 0:
        raise ValueError("a cost is not negative")
    target = SmsReservationState.SETTLED
    if _is_repeat(ledger, target):
        if ledger.reservation.settled_minor != actual_minor:
            raise ConflictError("the reservation is settled with another cost")
        return ledger
    amount = ledger.reservation.amount_minor
    settled = _advanced(
        ledger,
        target,
        monetary_reserved_minor=ledger.period.monetary_reserved_minor - amount,
        monetary_settled_minor=ledger.period.monetary_settled_minor + actual_minor,
        monetary_released_minor=(
            ledger.period.monetary_released_minor + max(amount - actual_minor, 0)
        ),
    )
    return SmsLedger(
        period=settled.period,
        reservation=SmsReservation.model_validate(
            {**dict(settled.reservation), "settled_minor": actual_minor}
        ),
    )


def _is_entitled(entitlements: TenantEntitlements, at: datetime) -> bool:
    decision = decide_action(
        EntitlementAction.CRITICAL_SMS, entitlements, EnforcementMode.ENFORCE, at
    )
    return decision.verdict is Verdict.ALLOW


def _require_tenant(tenant_id: str, entitlements: TenantEntitlements) -> None:
    if entitlements.snapshot.tenant_id != tenant_id:
        raise ConflictError("the entitlements belong to another tenant")


def _is_repeat(
    ledger: SmsLedger,
    target: SmsReservationState,
    superseded_by: frozenset[SmsReservationState] = frozenset(),
) -> bool:
    reservation = ledger.reservation
    owner = (ledger.period.tenant_id, ledger.period.period)
    if (reservation.tenant_id, reservation.period) != owner:
        raise ConflictError("the reservation belongs to another budget period")
    if reservation.state is target or reservation.state in superseded_by:
        return True
    if target not in SMS_RESERVATION_TRANSITIONS.get(reservation.state, frozenset()):
        raise ConflictError(f"a reservation cannot go from {reservation.state} to {target}")
    return False


def _advanced(ledger: SmsLedger, target: SmsReservationState, **totals: int) -> SmsLedger:
    return SmsLedger(
        period=_bumped(ledger.period, **totals),
        reservation=SmsReservation.model_validate({**dict(ledger.reservation), "state": target}),
    )


def _bumped(period: SmsBudgetPeriod, **totals: int) -> SmsBudgetPeriod:
    return _changed(period, version=period.version + 1, **totals)


def _changed(period: SmsBudgetPeriod, **changes: object) -> SmsBudgetPeriod:
    return SmsBudgetPeriod.model_validate({**dict(period), **changes})
