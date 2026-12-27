from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime

from limnopulse_api.services.billing import BillingStore
from limnopulse_core.core.errors import EntitlementsUnavailableError
from limnopulse_core.domain.billing import (
    COUNTED_DIMENSIONS,
    LAUNCH_PERIODS,
    BillingAccount,
    BillingFacts,
    BillingPeriods,
    BillingStatus,
    EnforcementMode,
    UsageCounter,
    effective_status,
    stop_schedule,
)
from limnopulse_core.domain.entitlement_decisions import (
    EntitlementAction,
    EntitlementDecision,
    SnapshotGap,
    TenantEntitlements,
    decide_action,
    decide_history_read,
)
from limnopulse_core.domain.plan_change_requests import PlanChange, PlanChangeState
from limnopulse_core.domain.plans import PlanVersion
from limnopulse_core.domain.v2_common import QuotaDimension


@dataclass(frozen=True)
class BillingDates:
    trial_started_at: datetime | None
    trial_ends_at: datetime | None
    paid_through: datetime | None
    subscription_ended_at: datetime | None
    unpaid_at: datetime | None
    grace_ends_at: datetime | None
    restricted_from: datetime | None
    notice_at: datetime | None
    stop_not_before: datetime | None
    stopped_at: datetime | None
    history_readable_until: datetime | None


@dataclass(frozen=True)
class BillingOverview:
    enforcement: EnforcementMode
    status: BillingStatus | None
    plan: PlanVersion | None
    dates: BillingDates | None
    usage: Mapping[QuotaDimension, UsageCounter | None]
    decisions: tuple[EntitlementDecision, ...]
    account: BillingAccount | None
    open_change: PlanChange | None

    @property
    def monitoring_stopped_at(self) -> datetime | None:
        if self.enforcement is EnforcementMode.AUDIT or self.dates is None:
            return None
        return self.dates.stopped_at


def billing_dates(
    facts: BillingFacts, at: datetime, periods: BillingPeriods = LAUNCH_PERIODS
) -> BillingDates:
    schedule = stop_schedule(facts, periods)
    restricted_from = stop_not_before = None
    if schedule is not None:
        stop_not_before = schedule.due_at
        if schedule.needs_notice:
            restricted_from = schedule.due_at - periods.restricted
            noticed = at if facts.notice_at is None else facts.notice_at
            stop_not_before = max(schedule.due_at, noticed + periods.notice)
    trial = facts.trial_started_at
    unpaid, stopped = facts.unpaid_at, facts.stopped_at
    return BillingDates(
        trial_started_at=trial,
        trial_ends_at=None if trial is None else trial + periods.trial,
        paid_through=facts.paid_through,
        subscription_ended_at=facts.ended_at,
        unpaid_at=unpaid,
        grace_ends_at=None if unpaid is None else unpaid + periods.grace,
        restricted_from=restricted_from,
        notice_at=facts.notice_at,
        stop_not_before=stop_not_before,
        stopped_at=stopped,
        history_readable_until=None if stopped is None else stopped + periods.history,
    )


class BillingOverviewService:
    def __init__(
        self, store: BillingStore, mode: EnforcementMode, *, clock: Callable[[], datetime]
    ) -> None:
        self._store = store
        self._mode = mode
        self._clock = clock

    async def read(self, tenant_id: str) -> BillingOverview:
        snapshot = await self._store.get_entitlement_snapshot(tenant_id, consistent=True)
        account = await self._store.get_billing_account(tenant_id)
        change = await self._store.get_plan_change(tenant_id)
        usage = {
            dimension: await self._store.get_usage_counter(tenant_id, dimension)
            for dimension in COUNTED_DIMENSIONS
        }
        at = self._clock()
        status = plan = dates = None
        lookup: TenantEntitlements | SnapshotGap = SnapshotGap.MISSING
        if snapshot is not None:
            plan = await self._store.get_plan_version(snapshot.plan_version_id)
            if plan is None:
                raise EntitlementsUnavailableError("the plan of the tenant does not exist")
            lookup = TenantEntitlements(snapshot, plan)
            status = effective_status(snapshot.facts, at)
            dates = billing_dates(snapshot.facts, at)
        return BillingOverview(
            enforcement=self._mode,
            status=status,
            plan=plan,
            dates=dates,
            usage=usage,
            decisions=tuple(
                decide_history_read(at, lookup, self._mode, at)
                if action is EntitlementAction.READ_HISTORY
                else decide_action(action, lookup, self._mode, at)
                for action in EntitlementAction
            ),
            account=account,
            open_change=(
                change if change is not None and change.state is PlanChangeState.OPEN else None
            ),
        )
