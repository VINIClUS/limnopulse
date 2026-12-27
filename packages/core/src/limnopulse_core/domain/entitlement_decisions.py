from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType

from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingPeriods,
    BillingStatus,
    EnforcementMode,
    EntitlementSnapshot,
    UsageCounter,
    effective_status,
)
from limnopulse_core.domain.plans import Entitlements, PlanVersion
from limnopulse_core.domain.v2_common import QuotaDimension


class EntitlementAction(StrEnum):
    INGEST_TELEMETRY = "ingest_telemetry"
    CRITICAL_NOTIFICATION = "critical_notification"
    INCREASE_RESOURCE = "increase_resource"
    READ_HISTORY = "read_history"
    CRITICAL_SMS = "critical_sms"
    MANUAL_COMMAND = "manual_command"
    ASSISTED_COMMAND = "assisted_command"
    AUTOMATIC_POLICY = "automatic_policy"


class Rule(StrEnum):
    ALLOW = "allow"
    DENY = "deny"
    PER_PLAN = "per_plan"
    WITHIN_QUOTA = "within_quota"
    WITHIN_HORIZON = "within_horizon"
    AFTER_STOP_WINDOW = "after_stop_window"
    NOTHING_TO_REPORT = "nothing_to_report"


class Verdict(StrEnum):
    ALLOW = "allow"
    DENY = "deny"
    RETRY = "retry"


class ReasonCode(StrEnum):
    ALLOWED = "allowed"
    NO_NET_INCREASE = "no_net_increase"
    NO_TENANT_LIMIT = "no_tenant_limit"
    COUNTER_UNINITIALIZED = "counter_uninitialized"
    NOTHING_NEW_TO_REPORT = "nothing_new_to_report"
    SNAPSHOT_MISSING = "entitlement_snapshot_missing"
    STORE_UNAVAILABLE = "entitlement_store_unavailable"
    BILLING_STATUS = "billing_status_denies"
    PLAN_EXCLUDES = "plan_excludes_action"
    QUOTA_EXCEEDED = "quota_exceeded"
    BEYOND_HORIZON = "history_beyond_horizon"
    HISTORY_CLOSED = "history_window_closed"


class SnapshotGap(StrEnum):
    MISSING = "missing"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class TenantEntitlements:
    snapshot: EntitlementSnapshot
    plan: PlanVersion

    def __post_init__(self) -> None:
        if self.snapshot.plan_version_id != self.plan.plan_version_id:
            raise ValueError("the plan is not the PlanVersion of the snapshot")


type EntitlementLookup = TenantEntitlements | SnapshotGap


@dataclass(frozen=True)
class EntitlementDecision:
    action: EntitlementAction
    verdict: Verdict
    applied: bool
    reason: ReasonCode
    status: BillingStatus | None = None
    dimension: QuotaDimension | None = None

    @property
    def permits(self) -> bool:
        return self.verdict is Verdict.ALLOW or not self.applied


@dataclass(frozen=True)
class ResourceChange:
    dimension: QuotaDimension
    net: int
    counter: UsageCounter | None


ALWAYS_APPLIED = frozenset(
    {
        EntitlementAction.CRITICAL_SMS,
        EntitlementAction.MANUAL_COMMAND,
        EntitlementAction.ASSISTED_COMMAND,
        EntitlementAction.AUTOMATIC_POLICY,
    }
)


def _row(
    trial: Rule, active: Rule, grace: Rule, restricted: Rule, stopped: Rule
) -> Mapping[BillingStatus, Rule]:
    return MappingProxyType(
        {
            BillingStatus.TRIAL: trial,
            BillingStatus.ACTIVE: active,
            BillingStatus.GRACE: grace,
            BillingStatus.RESTRICTED: restricted,
            BillingStatus.SUSPENDED: stopped,
            BillingStatus.CANCELED: stopped,
        }
    )


ACTION_TABLE: Mapping[EntitlementAction, Mapping[BillingStatus, Rule]] = MappingProxyType(
    {
        EntitlementAction.INGEST_TELEMETRY: _row(
            Rule.ALLOW, Rule.ALLOW, Rule.ALLOW, Rule.ALLOW, Rule.DENY
        ),
        EntitlementAction.CRITICAL_NOTIFICATION: _row(
            Rule.ALLOW, Rule.ALLOW, Rule.ALLOW, Rule.ALLOW, Rule.NOTHING_TO_REPORT
        ),
        EntitlementAction.INCREASE_RESOURCE: _row(
            Rule.WITHIN_QUOTA, Rule.WITHIN_QUOTA, Rule.DENY, Rule.DENY, Rule.DENY
        ),
        EntitlementAction.READ_HISTORY: _row(
            Rule.WITHIN_HORIZON,
            Rule.WITHIN_HORIZON,
            Rule.WITHIN_HORIZON,
            Rule.WITHIN_HORIZON,
            Rule.AFTER_STOP_WINDOW,
        ),
        EntitlementAction.CRITICAL_SMS: _row(
            Rule.DENY, Rule.PER_PLAN, Rule.PER_PLAN, Rule.PER_PLAN, Rule.DENY
        ),
        EntitlementAction.MANUAL_COMMAND: _row(
            Rule.DENY, Rule.PER_PLAN, Rule.PER_PLAN, Rule.DENY, Rule.DENY
        ),
        EntitlementAction.ASSISTED_COMMAND: _row(
            Rule.DENY, Rule.PER_PLAN, Rule.DENY, Rule.DENY, Rule.DENY
        ),
        EntitlementAction.AUTOMATIC_POLICY: _row(
            Rule.DENY, Rule.PER_PLAN, Rule.DENY, Rule.DENY, Rule.DENY
        ),
    }
)

GAP_VERDICTS: Mapping[EntitlementAction, Mapping[SnapshotGap, Verdict]] = MappingProxyType(
    {
        action: MappingProxyType({SnapshotGap.MISSING: missing, SnapshotGap.UNAVAILABLE: down})
        for action, missing, down in (
            (EntitlementAction.INGEST_TELEMETRY, Verdict.ALLOW, Verdict.RETRY),
            (EntitlementAction.CRITICAL_NOTIFICATION, Verdict.ALLOW, Verdict.ALLOW),
            (EntitlementAction.INCREASE_RESOURCE, Verdict.DENY, Verdict.RETRY),
            (EntitlementAction.READ_HISTORY, Verdict.ALLOW, Verdict.ALLOW),
            (EntitlementAction.CRITICAL_SMS, Verdict.DENY, Verdict.DENY),
            (EntitlementAction.MANUAL_COMMAND, Verdict.DENY, Verdict.DENY),
            (EntitlementAction.ASSISTED_COMMAND, Verdict.DENY, Verdict.DENY),
            (EntitlementAction.AUTOMATIC_POLICY, Verdict.DENY, Verdict.DENY),
        )
    }
)
GAP_REASONS: Mapping[SnapshotGap, ReasonCode] = MappingProxyType(
    {
        SnapshotGap.MISSING: ReasonCode.SNAPSHOT_MISSING,
        SnapshotGap.UNAVAILABLE: ReasonCode.STORE_UNAVAILABLE,
    }
)


def is_applied(action: EntitlementAction, mode: EnforcementMode) -> bool:
    return mode is EnforcementMode.ENFORCE or action in ALWAYS_APPLIED


def tenant_limit(entitlements: Entitlements, dimension: QuotaDimension) -> int | None:
    limits = {
        QuotaDimension.SITES: entitlements.sites_max,
        QuotaDimension.DEVICES: entitlements.devices_max,
        QuotaDimension.COMPONENTS: entitlements.components_max,
        QuotaDimension.CONNECTOR_ACCOUNTS: entitlements.connector_accounts_max,
        QuotaDimension.ACTIVE_ALERT_RULES: entitlements.active_alert_rules_max,
    }
    return limits.get(dimension)


def _plan_includes(entitlements: Entitlements, action: EntitlementAction) -> bool:
    included = {
        EntitlementAction.CRITICAL_SMS: entitlements.sms.critical,
        EntitlementAction.MANUAL_COMMAND: entitlements.manual_commands,
        EntitlementAction.ASSISTED_COMMAND: entitlements.assisted_commands,
        EntitlementAction.AUTOMATIC_POLICY: entitlements.automatic_policies,
    }
    return included.get(action, True)


def _status_ruling(
    action: EntitlementAction, status: BillingStatus, entitlements: Entitlements
) -> tuple[Verdict, ReasonCode]:
    rule = ACTION_TABLE[action][status]
    if rule is Rule.DENY:
        return Verdict.DENY, ReasonCode.BILLING_STATUS
    if rule is Rule.NOTHING_TO_REPORT:
        return Verdict.ALLOW, ReasonCode.NOTHING_NEW_TO_REPORT
    if rule is Rule.PER_PLAN and not _plan_includes(entitlements, action):
        return Verdict.DENY, ReasonCode.PLAN_EXCLUDES
    return Verdict.ALLOW, ReasonCode.ALLOWED


def decide_action(
    action: EntitlementAction,
    lookup: EntitlementLookup,
    mode: EnforcementMode,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> EntitlementDecision:
    applied = is_applied(action, mode)
    if isinstance(lookup, SnapshotGap):
        return EntitlementDecision(
            action, GAP_VERDICTS[action][lookup], applied, GAP_REASONS[lookup]
        )
    status = effective_status(lookup.snapshot.facts, at, periods)
    verdict, reason = _status_ruling(action, status, lookup.plan.entitlements)
    return EntitlementDecision(action, verdict, applied, reason, status)


def decide_ingestion(
    standing: EntitlementSnapshot | SnapshotGap,
    mode: EnforcementMode,
    received_at: datetime | None,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> EntitlementDecision:
    action = EntitlementAction.INGEST_TELEMETRY
    applied = is_applied(action, mode)
    if isinstance(standing, SnapshotGap):
        return EntitlementDecision(
            action, GAP_VERDICTS[action][standing], applied, GAP_REASONS[standing]
        )
    status = effective_status(standing.facts, at, periods)
    stopped_at = standing.facts.stopped_at
    if (
        ACTION_TABLE[action][status] is Rule.DENY
        and stopped_at is not None
        and received_at is not None
        and received_at >= stopped_at
    ):
        return EntitlementDecision(action, Verdict.DENY, applied, ReasonCode.BILLING_STATUS, status)
    return EntitlementDecision(action, Verdict.ALLOW, applied, ReasonCode.ALLOWED, status)


def decide_history_read(
    oldest: datetime,
    lookup: EntitlementLookup,
    mode: EnforcementMode,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> EntitlementDecision:
    action = EntitlementAction.READ_HISTORY
    decision = decide_action(action, lookup, mode, at, periods)
    if isinstance(lookup, SnapshotGap) or decision.status is None:
        return decision
    stopped_at = lookup.snapshot.facts.stopped_at
    if stopped_at is not None and at - stopped_at >= periods.history:
        return EntitlementDecision(
            action, Verdict.DENY, decision.applied, ReasonCode.HISTORY_CLOSED, decision.status
        )
    measured_from = at if stopped_at is None else stopped_at
    if measured_from - oldest > timedelta(days=lookup.plan.entitlements.history_days):
        return EntitlementDecision(
            action, Verdict.DENY, decision.applied, ReasonCode.BEYOND_HORIZON, decision.status
        )
    return decision


def decide_resource_change(
    changes: Sequence[ResourceChange],
    lookup: EntitlementLookup,
    mode: EnforcementMode,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> EntitlementDecision:
    action = EntitlementAction.INCREASE_RESOURCE
    nets: dict[QuotaDimension, ResourceChange] = {}
    for change in changes:
        earlier = nets.get(change.dimension)
        net = change.net if earlier is None else earlier.net + change.net
        nets[change.dimension] = replace(change, net=net)
    increases = [change for change in nets.values() if change.net > 0]
    if not increases:
        return EntitlementDecision(
            action, Verdict.ALLOW, is_applied(action, mode), ReasonCode.NO_NET_INCREASE
        )
    decision = decide_action(action, lookup, mode, at, periods)
    if isinstance(lookup, SnapshotGap) or decision.verdict is not Verdict.ALLOW:
        return decision
    reasons = [(change, _quota_reason(change, lookup.plan.entitlements)) for change in increases]
    for change, reason in reasons:
        if reason is ReasonCode.QUOTA_EXCEEDED:
            return EntitlementDecision(
                action, Verdict.DENY, decision.applied, reason, decision.status, change.dimension
            )
    change, reason = next(
        (pair for pair in reasons if pair[1] is not ReasonCode.ALLOWED), reasons[0]
    )
    return EntitlementDecision(
        action, Verdict.ALLOW, decision.applied, reason, decision.status, change.dimension
    )


def _quota_reason(change: ResourceChange, entitlements: Entitlements) -> ReasonCode:
    limit = tenant_limit(entitlements, change.dimension)
    if limit is None:
        return ReasonCode.NO_TENANT_LIMIT
    if change.counter is None or not change.counter.initialized:
        return ReasonCode.COUNTER_UNINITIALIZED
    if change.counter.used + change.net > limit:
        return ReasonCode.QUOTA_EXCEEDED
    return ReasonCode.ALLOWED


def decide_push_destination(
    used_by_user: int,
    net: int,
    lookup: EntitlementLookup,
    mode: EnforcementMode,
    at: datetime,
    periods: BillingPeriods = LAUNCH_PERIODS,
) -> EntitlementDecision:
    dimension = QuotaDimension.NOTIFICATION_DESTINATIONS
    decision = decide_resource_change(
        [ResourceChange(dimension, net, None)], lookup, mode, at, periods
    )
    if isinstance(lookup, SnapshotGap) or net <= 0 or decision.verdict is not Verdict.ALLOW:
        return decision
    within = used_by_user + net <= lookup.plan.entitlements.push_destinations_per_user_max
    return EntitlementDecision(
        decision.action,
        Verdict.ALLOW if within else Verdict.DENY,
        decision.applied,
        ReasonCode.ALLOWED if within else ReasonCode.QUOTA_EXCEEDED,
        decision.status,
        dimension,
    )
