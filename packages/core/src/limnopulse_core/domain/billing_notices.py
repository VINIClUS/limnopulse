from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from hashlib import sha256
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingBasis,
    BillingFacts,
    BillingPeriods,
    Instant,
    stop_schedule,
)
from limnopulse_core.domain.notification_handoff import (
    fixed_instant,
    require_identity_fields,
)
from limnopulse_core.domain.v2_common import SafeId

BILLING_NOTICE_KIND = "billing"
BILLING_OUTBOX_PREFIX = "outbox_billing_"


class NoticeStep(StrEnum):
    TRIAL_ENDING = "trial_ending"
    PAID_PERIOD_ENDING = "paid_period_ending"
    PAYMENT_FAILED = "payment_failed"
    RESTRICTED = "restricted"
    STOP_DUE = "stop_due"
    STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class DueNotice:
    step: NoticeStep
    caused_at: datetime
    effective_at: datetime
    send_until: datetime


class BillingNoticeIntent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    tenant_id: SafeId
    step: NoticeStep
    caused_at: Instant
    round: int = Field(ge=1)
    effective_at: Instant
    send_until: Instant
    created_at: Instant
    cancelled_at: Instant | None = None

    @model_validator(mode="after")
    def validate_window(self) -> Self:
        if self.created_at >= self.send_until:
            raise ValueError("a notice is written before its last send instant")
        return self

    @property
    def outbox_id(self) -> str:
        return billing_outbox_id(self.tenant_id, self.step, self.caused_at, self.round)

    def announces(self, notice: DueNotice) -> bool:
        return (self.step, self.caused_at) == (notice.step, notice.caused_at)

    def may_be_sent(self, at: datetime) -> bool:
        return self.cancelled_at is None and at < self.send_until


def billing_outbox_id(tenant_id: str, step: NoticeStep, caused_at: datetime, round_: int) -> str:
    require_identity_fields(tenant_id)
    if round_ < 1:
        raise ValueError("a notice round starts at 1")
    canonical = "\0".join(
        (
            "limnopulse:billing-outbox:v1",
            tenant_id,
            step.value,
            fixed_instant(caused_at),
            str(round_),
        )
    )
    return f"{BILLING_OUTBOX_PREFIX}{sha256(canonical.encode()).hexdigest()}"


def due_notice(
    facts: BillingFacts, at: datetime, periods: BillingPeriods = LAUNCH_PERIODS
) -> DueNotice | None:
    if facts.stopped_at is not None:
        stopped_at = facts.stopped_at
        return _open(NoticeStep.STOPPED, stopped_at, stopped_at, stopped_at + periods.history, at)
    schedule = stop_schedule(facts, periods)
    if schedule is None:
        return None
    due_at = schedule.due_at
    if not schedule.needs_notice:
        return _ending(NoticeStep.PAID_PERIOD_ENDING, due_at, at, periods)
    restricted_at = due_at - periods.restricted
    if at >= due_at - periods.notice:
        stops_at = max(due_at, at + periods.notice)
        return _open(NoticeStep.STOP_DUE, due_at, stops_at, stops_at, at)
    if at >= restricted_at:
        last = due_at - periods.notice
        return _open(NoticeStep.RESTRICTED, restricted_at, due_at, last, at)
    if facts.unpaid_at is not None:
        return _open(NoticeStep.PAYMENT_FAILED, facts.unpaid_at, restricted_at, restricted_at, at)
    step = (
        NoticeStep.TRIAL_ENDING
        if facts.basis is BillingBasis.TRIAL
        else NoticeStep.PAID_PERIOD_ENDING
    )
    return _ending(step, restricted_at, at, periods)


def next_intent(
    tenant_id: str, notice: DueNotice, latest: BillingNoticeIntent | None, at: datetime
) -> BillingNoticeIntent:
    return BillingNoticeIntent(
        tenant_id=tenant_id,
        step=notice.step,
        caused_at=notice.caused_at,
        round=1 if latest is None else latest.round + 1,
        effective_at=notice.effective_at,
        send_until=notice.send_until,
        created_at=at,
    )


def _open(
    step: NoticeStep,
    caused_at: datetime,
    effective_at: datetime,
    send_until: datetime,
    at: datetime,
) -> DueNotice | None:
    return DueNotice(step, caused_at, effective_at, send_until) if at < send_until else None


def _ending(
    step: NoticeStep, ends_at: datetime, at: datetime, periods: BillingPeriods
) -> DueNotice | None:
    return _open(step, ends_at, ends_at, ends_at, at) if at >= ends_at - periods.notice else None
