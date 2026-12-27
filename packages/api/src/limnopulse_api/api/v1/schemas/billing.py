from datetime import datetime

from pydantic import BaseModel, ConfigDict

from limnopulse_api.services.billing_checkout import BillingReturnPath
from limnopulse_core.domain.billing import (
    BillingBasis,
    BillingCurrency,
    BillingInterval,
    BillingStatus,
    EnforcementMode,
    StopKind,
)
from limnopulse_core.domain.entitlement_decisions import EntitlementAction, ReasonCode
from limnopulse_core.domain.plan_change_requests import Fit, PlanChangeTiming
from limnopulse_core.domain.plans import Entitlements, PlanKey
from limnopulse_core.domain.v2_common import QuotaDimension


class _BillingRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CheckoutSessionCreate(_BillingRequest):
    plan_key: PlanKey
    billing_interval: BillingInterval
    currency: BillingCurrency
    success_path: BillingReturnPath
    cancel_path: BillingReturnPath


class PlanChangePreviewCreate(_BillingRequest):
    plan_key: PlanKey


class PlanChangeCreate(_BillingRequest):
    plan_key: PlanKey
    timing: PlanChangeTiming


class CheckoutSessionResponse(BaseModel):
    url: str
    expires_at: datetime


class PortalSessionResponse(BaseModel):
    url: str


class UsageResponse(BaseModel):
    dimension: QuotaDimension
    initialized: bool
    used: int | None
    limit: int | None


class BillingDatesResponse(BaseModel):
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


class BillingPlanResponse(BaseModel):
    plan_key: PlanKey
    plan_version_id: str
    limits: Entitlements


class BillingStandingResponse(BaseModel):
    enforcement: EnforcementMode
    initialized: bool
    status: BillingStatus | None
    plan: BillingPlanResponse | None
    dates: BillingDatesResponse | None
    usage: list[UsageResponse]


class BillingSubscriptionResponse(BaseModel):
    billing_interval: BillingInterval
    currency: BillingCurrency


class OpenPlanChangeResponse(BaseModel):
    plan_version_id: str
    timing: PlanChangeTiming
    effective_at: datetime
    started_at: datetime


class ScheduledPlanResponse(BaseModel):
    plan_version_id: str
    effective_at: datetime


class SubscriptionStateResponse(BaseModel):
    ends_at: datetime | None
    scheduled_plan: ScheduledPlanResponse | None


class BillingSummaryResponse(BillingStandingResponse):
    basis: BillingBasis | None
    stop_kind: StopKind | None
    monitoring_stopped_at: datetime | None
    subscription: BillingSubscriptionResponse | None
    open_plan_change: OpenPlanChangeResponse | None
    self_service_available: bool


class ActionResponse(BaseModel):
    action: EntitlementAction
    allowed: bool
    enforced: bool
    reason: ReasonCode


class BillingEntitlementsResponse(BillingStandingResponse):
    actions: list[ActionResponse]


class PlanOfferResponse(BaseModel):
    billing_interval: BillingInterval
    currency: BillingCurrency


class OfferedPlanResponse(BillingPlanResponse):
    offers: list[PlanOfferResponse]


class BillingPlansResponse(BaseModel):
    items: list[OfferedPlanResponse]


class DimensionFitResponse(BaseModel):
    dimension: QuotaDimension
    used: int | None
    limit: int
    fit: Fit


class PlanFitResponse(BaseModel):
    fit: Fit
    dimensions: list[DimensionFitResponse]


class PlanChangePreviewResponse(BaseModel):
    plan_version_id: str
    timing: PlanChangeTiming
    effective_at: datetime
    currency: BillingCurrency
    amount_due_minor: int
    usage_fit: PlanFitResponse


class PlanChangeResponse(BaseModel):
    plan_version_id: str
    timing: PlanChangeTiming
    effective_at: datetime
    usage_fit: PlanFitResponse
