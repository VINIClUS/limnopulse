from dataclasses import asdict
from typing import Annotated, Any

from fastapi import APIRouter, Depends, status

from limnopulse_api.api.billing_dependencies import (
    BillingAuthorDep,
    CheckoutServiceDep,
    IdempotencyKeyDep,
    OfferedGatewayDep,
    OverviewServiceDep,
    PlanChangeServiceDep,
    refused_response,
    require_billing_manager,
)
from limnopulse_api.api.dependencies import require_tenant_read_access
from limnopulse_api.api.redacted_validation import _RedactedValidationRoute
from limnopulse_api.api.v1.schemas import ErrorResponse
from limnopulse_api.api.v1.schemas.billing import (
    ActionResponse,
    BillingDatesResponse,
    BillingEntitlementsResponse,
    BillingPlanResponse,
    BillingPlansResponse,
    BillingStandingResponse,
    BillingSubscriptionResponse,
    BillingSummaryResponse,
    CheckoutSessionCreate,
    CheckoutSessionResponse,
    DimensionFitResponse,
    OfferedPlanResponse,
    OpenPlanChangeResponse,
    PlanChangeCreate,
    PlanChangePreviewCreate,
    PlanChangePreviewResponse,
    PlanChangeResponse,
    PlanFitResponse,
    PlanOfferResponse,
    PortalSessionResponse,
    ScheduledPlanResponse,
    SubscriptionStateResponse,
    UsageResponse,
)
from limnopulse_api.services.billing import BillingDetail, BillingRefused
from limnopulse_api.services.billing_checkout import CheckoutOrder
from limnopulse_api.services.billing_overview import BillingOverview
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.entitlement_decisions import Verdict, tenant_limit
from limnopulse_core.domain.plan_change_requests import (
    SOLD_PLAN_KEYS,
    PlanFit,
    plan_change_request_hash,
    sold_plan,
)
from limnopulse_core.domain.plans import PlanVersion

router = APIRouter(
    prefix="/tenants/{tenant_id}/billing", tags=["billing"], route_class=_RedactedValidationRoute
)
ReadAccess = Annotated[TenantAccess, Depends(require_tenant_read_access())]
READ_ERRORS: dict[int | str, dict[str, Any]] = {
    code: {"model": ErrorResponse} for code in (403, 503)
}
SUBSCRIPTION_ERRORS: dict[int | str, dict[str, Any]] = {
    code: {"model": ErrorResponse} for code in (403, 409, 503)
}
SESSION_ERRORS: dict[int | str, dict[str, Any]] = {
    code: {"model": ErrorResponse} for code in (402, 403, 409, 503)
}


def _plan(plan: PlanVersion) -> BillingPlanResponse:
    return BillingPlanResponse(
        plan_key=plan.plan_key, plan_version_id=plan.plan_version_id, limits=plan.entitlements
    )


def _standing(overview: BillingOverview) -> BillingStandingResponse:
    plan = overview.plan
    usage = [
        UsageResponse(
            dimension=dimension,
            initialized=counter is not None and counter.initialized,
            used=counter.used if counter is not None and counter.initialized else None,
            limit=None if plan is None else tenant_limit(plan.entitlements, dimension),
        )
        for dimension, counter in overview.usage.items()
    ]
    dates = overview.dates
    return BillingStandingResponse(
        enforcement=overview.enforcement,
        initialized=plan is not None,
        status=overview.status,
        plan=None if plan is None else _plan(plan),
        dates=None if dates is None else BillingDatesResponse(**asdict(dates)),
        usage=usage,
    )


def _fit(fit: PlanFit) -> PlanFitResponse:
    return PlanFitResponse(
        fit=fit.fit,
        dimensions=[
            DimensionFitResponse(
                dimension=item.dimension, used=item.used, limit=item.limit, fit=item.fit
            )
            for item in fit.dimensions
        ],
    )


@router.get("/summary", response_model=BillingSummaryResponse, responses=READ_ERRORS)
async def get_billing_summary(
    tenant_id: str, _access: ReadAccess, service: OverviewServiceDep, gateway: OfferedGatewayDep
) -> BillingSummaryResponse:
    overview = await service.read(tenant_id)
    account, change = overview.account, overview.open_change
    subscription = None
    if (
        account is not None
        and account.billing_interval is not None
        and account.billing_currency is not None
    ):
        subscription = BillingSubscriptionResponse(
            billing_interval=account.billing_interval, currency=account.billing_currency
        )
    return BillingSummaryResponse(
        **dict(_standing(overview)),
        basis=None if account is None else account.facts.basis,
        stop_kind=None if account is None else account.facts.stop_kind,
        monitoring_stopped_at=overview.monitoring_stopped_at,
        subscription=subscription,
        open_plan_change=None
        if change is None
        else OpenPlanChangeResponse(
            plan_version_id=change.target_plan_version_id,
            timing=change.timing,
            effective_at=change.effective_at,
            started_at=change.started_at,
        ),
        self_service_available=gateway is not None,
    )


@router.get("/entitlements", response_model=BillingEntitlementsResponse, responses=READ_ERRORS)
async def get_billing_entitlements(
    tenant_id: str, _access: ReadAccess, service: OverviewServiceDep
) -> BillingEntitlementsResponse:
    overview = await service.read(tenant_id)
    return BillingEntitlementsResponse(
        **dict(_standing(overview)),
        actions=[
            ActionResponse(
                action=decision.action,
                allowed=decision.verdict is Verdict.ALLOW,
                enforced=decision.applied,
                reason=decision.reason,
            )
            for decision in overview.decisions
        ],
    )


@router.get("/plans", response_model=BillingPlansResponse, responses=READ_ERRORS)
async def list_billing_plans(
    _access: ReadAccess, gateway: OfferedGatewayDep
) -> BillingPlansResponse:
    offers = () if gateway is None else gateway.offers
    plans = [plan for key in SOLD_PLAN_KEYS if (plan := sold_plan(key)) is not None]
    return BillingPlansResponse(
        items=[
            OfferedPlanResponse(
                **dict(_plan(plan)),
                offers=[
                    PlanOfferResponse(billing_interval=offer.interval, currency=offer.currency)
                    for offer in offers
                    if offer.plan_version_id == plan.plan_version_id
                ],
            )
            for plan in plans
        ]
    )


@router.get(
    "/subscription",
    response_model=SubscriptionStateResponse,
    responses=SUBSCRIPTION_ERRORS,
    dependencies=[Depends(require_billing_manager("subscription"))],
)
async def get_billing_subscription(
    author: BillingAuthorDep, service: PlanChangeServiceDep
) -> SubscriptionStateResponse:
    try:
        state = await service.read_subscription(author.tenant_id)
    except BillingRefused as refused:
        raise refused_response(refused) from None
    scheduled = state.scheduled
    return SubscriptionStateResponse(
        ends_at=state.ends_at,
        scheduled_plan=None if scheduled is None else ScheduledPlanResponse(**asdict(scheduled)),
    )


@router.post(
    "/checkout-sessions",
    response_model=CheckoutSessionResponse,
    status_code=status.HTTP_201_CREATED,
    responses=SESSION_ERRORS,
    dependencies=[Depends(require_billing_manager("checkout"))],
)
async def create_checkout_session(
    payload: CheckoutSessionCreate, author: BillingAuthorDep, service: CheckoutServiceDep
) -> CheckoutSessionResponse:
    plan = sold_plan(payload.plan_key)
    try:
        if plan is None:
            raise BillingRefused(BillingDetail.PLAN_NOT_OFFERED)
        checkout = await service.open_checkout(
            CheckoutOrder(
                plan_version_id=plan.plan_version_id,
                interval=payload.billing_interval,
                currency=payload.currency,
                success_path=payload.success_path,
                cancel_path=payload.cancel_path,
            ),
            author,
        )
    except BillingRefused as refused:
        raise refused_response(refused) from None
    return CheckoutSessionResponse(url=checkout.url, expires_at=checkout.expires_at)


@router.post(
    "/portal-sessions",
    response_model=PortalSessionResponse,
    status_code=status.HTTP_201_CREATED,
    responses=SESSION_ERRORS,
    dependencies=[Depends(require_billing_manager("portal"))],
)
async def create_portal_session(
    author: BillingAuthorDep, service: CheckoutServiceDep
) -> PortalSessionResponse:
    try:
        return PortalSessionResponse(url=await service.open_portal(author))
    except BillingRefused as refused:
        raise refused_response(refused) from None


@router.post(
    "/plan-change-preview",
    response_model=PlanChangePreviewResponse,
    responses=SESSION_ERRORS,
    dependencies=[Depends(require_billing_manager("plan_change_preview"))],
)
async def preview_plan_change(
    payload: PlanChangePreviewCreate, author: BillingAuthorDep, service: PlanChangeServiceDep
) -> PlanChangePreviewResponse:
    try:
        previewed = await service.preview(payload.plan_key, author)
    except BillingRefused as refused:
        raise refused_response(refused) from None
    return PlanChangePreviewResponse(
        plan_version_id=previewed.target_plan_version_id,
        timing=previewed.timing,
        effective_at=previewed.preview.effective_at,
        currency=previewed.preview.currency,
        amount_due_minor=previewed.preview.amount_due_minor,
        usage_fit=_fit(previewed.fit),
    )


@router.post(
    "/plan-changes",
    response_model=PlanChangeResponse,
    responses=SESSION_ERRORS,
    dependencies=[Depends(require_billing_manager("plan_change"))],
)
async def change_plan(
    payload: PlanChangeCreate,
    author: BillingAuthorDep,
    idempotency_key: IdempotencyKeyDep,
    service: PlanChangeServiceDep,
) -> PlanChangeResponse:
    try:
        changed = await service.change(
            payload.plan_key,
            payload.timing,
            plan_change_request_hash(idempotency_key, payload.timing),
            author,
        )
    except BillingRefused as refused:
        raise refused_response(refused) from None
    return PlanChangeResponse(
        plan_version_id=changed.target_plan_version_id,
        timing=changed.timing,
        effective_at=changed.effective_at,
        usage_fit=_fit(changed.fit),
    )
