import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from hashlib import sha256
from typing import Annotated

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import Depends, Header, HTTPException, Request

from limnopulse_api.api.dependencies import (
    MembershipServiceDep,
    PrincipalDep,
    TenantAccessDep,
    _get_state_dependency,
)
from limnopulse_api.services.billing import (
    BillingAuthor,
    BillingDetail,
    BillingGateway,
    BillingRefusal,
    BillingRefused,
    BillingStore,
)
from limnopulse_api.services.billing_checkout import BillingCheckoutService
from limnopulse_api.services.billing_overview import BillingOverviewService
from limnopulse_api.services.billing_plan_changes import BillingPlanChangeService
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.roles import WRITE_ROLES
from limnopulse_core.domain.v2_common import (
    IDEMPOTENCY_KEY_MAX_LENGTH,
    IDEMPOTENCY_KEY_MIN_LENGTH,
)

REFUSAL_STATUS = {
    BillingRefusal.PAYMENT_REQUIRED: 402,
    BillingRefusal.CONFLICT: 409,
    BillingRefusal.UNAVAILABLE: 503,
}

_LOGGER = logging.getLogger("limnopulse.billing")


def utc_now() -> datetime:
    return datetime.now(UTC)


def refused_response(refused: BillingRefused) -> HTTPException:
    return HTTPException(REFUSAL_STATUS[refused.refusal], refused.detail.value)


def get_billing_store(request: Request) -> BillingStore:
    store: BillingStore = _get_state_dependency(request, "billing_store")
    return store


BillingStoreDep = Annotated[BillingStore, Depends(get_billing_store)]


def get_billing_clock(request: Request) -> Callable[[], datetime]:
    clock: Callable[[], datetime] = getattr(request.app.state, "billing_clock", utc_now)
    return clock


BillingClockDep = Annotated[Callable[[], datetime], Depends(get_billing_clock)]


def get_offered_gateway(request: Request) -> BillingGateway | None:
    gateway: BillingGateway | None = getattr(request.app.state, "billing_gateway", None)
    return gateway


OfferedGatewayDep = Annotated[BillingGateway | None, Depends(get_offered_gateway)]


def require_billing_gateway(gateway: OfferedGatewayDep) -> BillingGateway:
    if gateway is None:
        raise HTTPException(503, BillingDetail.UNAVAILABLE.value)
    return gateway


BillingGatewayDep = Annotated[BillingGateway, Depends(require_billing_gateway)]


def get_overview_service(
    request: Request, store: BillingStoreDep, clock: BillingClockDep
) -> BillingOverviewService:
    settings = _get_state_dependency(request, "settings")
    return BillingOverviewService(store, settings.billing_enforcement, clock=clock)


def get_checkout_service(
    store: BillingStoreDep, gateway: BillingGatewayDep, clock: BillingClockDep
) -> BillingCheckoutService:
    return BillingCheckoutService(store, gateway, clock=clock)


def get_plan_change_service(
    store: BillingStoreDep, gateway: BillingGatewayDep, clock: BillingClockDep
) -> BillingPlanChangeService:
    return BillingPlanChangeService(store, gateway, clock=clock)


OverviewServiceDep = Annotated[BillingOverviewService, Depends(get_overview_service)]
CheckoutServiceDep = Annotated[BillingCheckoutService, Depends(get_checkout_service)]
PlanChangeServiceDep = Annotated[BillingPlanChangeService, Depends(get_plan_change_service)]


def require_billing_manager(operation: str) -> Callable[..., Awaitable[None]]:
    async def dependency(
        tenant_id: str,
        principal: PrincipalDep,
        memberships: MembershipServiceDep,
        store: BillingStoreDep,
        clock: BillingClockDep,
    ) -> None:
        membership = await memberships.read_active_membership(principal.cognito_sub, tenant_id)
        author = BillingAuthor(tenant_id, principal.cognito_sub)
        if membership is None or membership.role not in WRITE_ROLES:
            await _record_denial(store, author, operation, clock())
            raise HTTPException(status_code=403, detail="tenant access denied")
        try:
            await store.record_billing_decision(
                author.event(f"billing.{operation}.allowed", clock())
            )
        except ConflictError as error:
            raise HTTPException(status_code=503, detail="service unavailable") from error

    return dependency


async def _record_denial(
    store: BillingStore, author: BillingAuthor, operation: str, at: datetime
) -> None:
    try:
        await store.record_billing_decision(author.event(f"billing.{operation}.denied", at))
    except (BotoCoreError, ClientError, ConflictError, ValueError) as error:
        _LOGGER.warning("billing denial not audited (%s)", type(error).__name__)


def get_billing_author(tenant_id: str, access: TenantAccessDep) -> BillingAuthor:
    return BillingAuthor(tenant_id, access.principal.cognito_sub)


BillingAuthorDep = Annotated[BillingAuthor, Depends(get_billing_author)]


def get_request_hash(
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=IDEMPOTENCY_KEY_MIN_LENGTH,
            max_length=IDEMPOTENCY_KEY_MAX_LENGTH,
        ),
    ],
) -> str:
    return sha256(idempotency_key.encode()).hexdigest()


RequestHashDep = Annotated[str, Depends(get_request_hash)]
