import logging
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from limnopulse_core.core.errors import (
    BillingProviderError,
    BillingProviderErrorCode,
    LimnopulseError,
    NotFoundError,
)
from limnopulse_core.domain.billing import BillingAccount, BillingCurrency, BillingInterval
from limnopulse_core.domain.billing_audit import (
    BillingAuditActor,
    BillingAuditEvent,
    BillingAuditResource,
    new_billing_audit_event_id,
)
from limnopulse_core.repositories.billing import (
    BillingAccountRepository,
    BillingProvider,
    OpenCheckoutRepository,
    PlanVersionRepository,
    ProviderCustomerDirectory,
    UsageCounterRepository,
)
from limnopulse_core.repositories.billing_requests import (
    BillingDecisionLog,
    PlanChangeRepository,
    ProviderKeyAttemptRepository,
)

AUDIT_SOURCE = "api.billing"

_LOGGER = logging.getLogger("limnopulse.billing")


class BillingStore(
    BillingAccountRepository,
    UsageCounterRepository,
    ProviderCustomerDirectory,
    PlanVersionRepository,
    OpenCheckoutRepository,
    PlanChangeRepository,
    ProviderKeyAttemptRepository,
    BillingDecisionLog,
    Protocol,
): ...


class BillingDetail(StrEnum):
    UNAVAILABLE = "billing_unavailable"
    PROVIDER_UNAVAILABLE = "billing_provider_unavailable"
    PROVIDER_REFUSED = "billing_provider_refused"
    ACCOUNT_MISSING = "billing_account_missing"
    ACCOUNT_BUSY = "billing_account_busy"
    CUSTOMER_MISSING = "billing_customer_missing"
    PLAN_NOT_OFFERED = "plan_not_offered"
    SUBSCRIPTION_EXISTS = "subscription_exists"
    FIRST_PAYMENT_PENDING = "first_payment_pending"
    CHECKOUT_COMPLETED = "checkout_completed"
    NO_ACTIVE_SUBSCRIPTION = "no_active_subscription"
    PAYMENT_FAILED = "payment_failed"
    PAYMENT_NEEDS_CUSTOMER = "payment_needs_customer"
    PLAN_UNCHANGED = "plan_unchanged"
    PLAN_CHANGE_NOT_SUPPORTED = "plan_change_not_supported"
    PLAN_CHANGE_OPEN = "plan_change_open"
    PLAN_CHANGE_RUNNING = "plan_change_running"
    PLAN_CHANGE_SCHEDULED = "plan_change_scheduled"
    PLAN_CHANGE_UNCONFIRMED = "plan_change_unconfirmed"
    PLAN_CHANGE_NOT_APPLIED = "plan_change_not_applied"
    PLAN_CHANGE_OUTDATED = "plan_change_outdated"
    SUBSCRIPTION_OWES = "subscription_owes"
    SUBSCRIPTION_ENDING = "subscription_ending"
    IDEMPOTENCY_KEY_REUSED = "idempotency_key_reused"


class BillingRefusal(StrEnum):
    PAYMENT_REQUIRED = "payment_required"
    CONFLICT = "conflict"
    UNAVAILABLE = "unavailable"


_PAYMENT_DETAILS = frozenset({BillingDetail.PAYMENT_FAILED, BillingDetail.PAYMENT_NEEDS_CUSTOMER})
_UNAVAILABLE_DETAILS = frozenset(
    {
        BillingDetail.UNAVAILABLE,
        BillingDetail.PROVIDER_UNAVAILABLE,
        BillingDetail.PLAN_CHANGE_UNCONFIRMED,
    }
)
_PAYMENT_CODES = {
    BillingProviderErrorCode.PAYMENT_FAILED: BillingDetail.PAYMENT_FAILED,
    BillingProviderErrorCode.PAYMENT_NEEDS_CUSTOMER: BillingDetail.PAYMENT_NEEDS_CUSTOMER,
    BillingProviderErrorCode.CUSTOMER_DELETED: BillingDetail.CUSTOMER_MISSING,
}


class BillingRefused(LimnopulseError):
    def __init__(self, detail: BillingDetail) -> None:
        super().__init__(detail.value)
        self.detail = detail

    @property
    def refusal(self) -> BillingRefusal:
        if self.detail in _PAYMENT_DETAILS:
            return BillingRefusal.PAYMENT_REQUIRED
        if self.detail in _UNAVAILABLE_DETAILS:
            return BillingRefusal.UNAVAILABLE
        return BillingRefusal.CONFLICT


@dataclass(frozen=True)
class BillingOffer:
    plan_version_id: str
    interval: BillingInterval
    currency: BillingCurrency


@dataclass(frozen=True)
class BillingGateway:
    provider: BillingProvider
    offers: tuple[BillingOffer, ...]
    web_base_url: str

    def require_offer(
        self, plan_version_id: str, interval: BillingInterval, currency: BillingCurrency
    ) -> None:
        if BillingOffer(plan_version_id, interval, currency) not in self.offers:
            raise BillingRefused(BillingDetail.PLAN_NOT_OFFERED)


def provider_refusal(error: BillingProviderError) -> BillingRefused:
    _LOGGER.warning(
        "billing provider call failed: code=%s retryable=%s", error.code.value, error.retryable
    )
    if error.retryable:
        return BillingRefused(BillingDetail.PROVIDER_UNAVAILABLE)
    return BillingRefused(_PAYMENT_CODES.get(error.code, BillingDetail.PROVIDER_REFUSED))


async def ask_provider[T](call: Awaitable[T], *, missing: BillingDetail) -> T:
    try:
        return await call
    except BillingProviderError as error:
        raise provider_refusal(error) from None
    except NotFoundError:
        raise BillingRefused(missing) from None


async def require_account(store: BillingAccountRepository, tenant_id: str) -> BillingAccount:
    account = await store.get_billing_account(tenant_id)
    if account is None:
        raise BillingRefused(BillingDetail.ACCOUNT_MISSING)
    return account


@dataclass(frozen=True)
class BillingAuthor:
    tenant_id: str
    actor_id: str

    def event(
        self,
        action: str,
        at: datetime,
        *,
        before: str | None = None,
        after: str | None = None,
        evidence: tuple[str, ...] = (),
    ) -> BillingAuditEvent:
        return BillingAuditEvent(
            event_id=new_billing_audit_event_id(),
            tenant_id=self.tenant_id,
            actor_type=BillingAuditActor.USER,
            actor_id=self.actor_id,
            action=action,
            source=AUDIT_SOURCE,
            resource_type=BillingAuditResource.ACCOUNT,
            resource_id=self.tenant_id,
            before_status=before,
            after_status=after,
            provider_evidence=evidence,
            occurred_at=at,
        )
