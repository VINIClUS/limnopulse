from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol, runtime_checkable

from limnopulse_core.domain.billing import (
    BillingAccount,
    BillingCurrency,
    BillingFacts,
    BillingInterval,
    EntitlementSnapshot,
    ExternalProviderEventReceipt,
    ProviderEvidence,
    UsageCounter,
)
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.plans import EnterprisePlanVersion, PlanVersion
from limnopulse_core.domain.sms_budget import (
    SmsBudgetPeriod,
    SmsDenial,
    SmsLedger,
    SmsRequest,
)
from limnopulse_core.domain.v2_common import QuotaDimension


@dataclass(frozen=True)
class TenantPage:
    tenant_ids: tuple[str, ...]
    next_cursor: str | None


@dataclass(frozen=True)
class OpenCheckout:
    session_id: str
    tenant_id: str
    plan_version_id: str
    interval: BillingInterval
    currency: BillingCurrency
    url: str
    expires_at: datetime


class CheckoutState(StrEnum):
    OPEN = "open"
    COMPLETE = "complete"
    EXPIRED = "expired"


@dataclass(frozen=True)
class CheckoutRequest:
    tenant_id: str
    provider_customer_id: str
    plan_version_id: str
    interval: BillingInterval
    currency: BillingCurrency
    success_url: str
    cancel_url: str
    idempotency_key: str


@dataclass(frozen=True)
class PlanChangeRequest:
    provider_customer_id: str
    provider_subscription_id: str
    target_plan_version_id: str
    effective_at: datetime


@dataclass(frozen=True)
class PlanChangePreview:
    currency: BillingCurrency
    amount_due_minor: int
    effective_at: datetime


@dataclass(frozen=True)
class ScheduledPlan:
    plan_version_id: str
    effective_at: datetime


@dataclass(frozen=True)
class PlanState:
    plan_version_id: str
    interval: BillingInterval
    currency: BillingCurrency
    period_end: datetime
    ends_at: datetime | None
    scheduled: ScheduledPlan | None


@dataclass(frozen=True)
class ProviderEvent:
    event_id: str
    event_type: str
    livemode: bool
    created_at: datetime
    provider_customer_id: str | None
    provider_subscription_id: str | None


@runtime_checkable
class EntitlementReader(Protocol):
    async def get_entitlement_snapshot(
        self, tenant_id: str, *, consistent: bool = False
    ) -> EntitlementSnapshot | None: ...


@runtime_checkable
class BillingFactsReader(Protocol):
    async def get_billing_facts(
        self, tenant_id: str, *, consistent: bool = False
    ) -> BillingFacts | None: ...


@runtime_checkable
class BillingAccountRepository(EntitlementReader, Protocol):
    async def get_billing_account(self, tenant_id: str) -> BillingAccount | None: ...

    async def create_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        audit: BillingAuditEvent | None = None,
    ) -> None: ...

    async def save_billing_account(
        self,
        account: BillingAccount,
        snapshot: EntitlementSnapshot,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount: ...


@runtime_checkable
class UsageCounterRepository(Protocol):
    async def get_usage_counter(
        self, tenant_id: str, dimension: QuotaDimension
    ) -> UsageCounter | None: ...

    async def save_recount(
        self,
        tenant_id: str,
        dimension: QuotaDimension,
        *,
        read_version: int | None,
        counted: int,
        audit: BillingAuditEvent | None = None,
    ) -> UsageCounter: ...


@runtime_checkable
class ProviderEventReceiptRepository(Protocol):
    async def record_event_receipt(self, receipt: ExternalProviderEventReceipt) -> bool: ...

    async def settle_event_receipt(self, receipt: ExternalProviderEventReceipt) -> None: ...

    async def get_event_receipt(
        self, provider: str, event_id: str
    ) -> ExternalProviderEventReceipt | None: ...


@runtime_checkable
class ProviderCustomerDirectory(Protocol):
    async def link_provider_customer(
        self,
        tenant_id: str,
        provider: str,
        provider_customer_id: str,
        *,
        expected_version: int,
        audit: BillingAuditEvent | None = None,
    ) -> BillingAccount: ...

    async def find_customer_tenant(
        self, provider: str, provider_customer_id: str
    ) -> str | None: ...


@runtime_checkable
class BilledTenantRegistry(Protocol):
    async def list_billed_tenants(self, *, cursor: str | None, limit: int) -> TenantPage: ...


@runtime_checkable
class PlanVersionRepository(Protocol):
    async def create_enterprise_plan_version(self, plan: EnterprisePlanVersion) -> None: ...

    async def get_plan_version(self, plan_version_id: str) -> PlanVersion | None: ...


@runtime_checkable
class OpenCheckoutRepository(Protocol):
    async def get_open_checkout(self, tenant_id: str) -> OpenCheckout | None: ...

    async def replace_open_checkout(
        self, checkout: OpenCheckout, *, expected_session_id: str | None
    ) -> None: ...


@runtime_checkable
class SmsBudgetRepository(Protocol):
    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial: ...

    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial: ...

    async def get_sms_budget_period(
        self, tenant_id: str, period: str
    ) -> SmsBudgetPeriod | None: ...

    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None: ...

    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None: ...


@runtime_checkable
class BillingProvider(Protocol):
    async def create_customer(self, tenant_id: str, *, idempotency_key: str) -> str: ...

    async def open_checkout(self, request: CheckoutRequest) -> OpenCheckout: ...

    async def read_checkout(self, session_id: str) -> CheckoutState: ...

    async def expire_checkout(self, session_id: str) -> None: ...

    async def open_portal(self, provider_customer_id: str, *, return_url: str) -> str: ...

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence: ...

    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> PlanState: ...

    async def preview_plan_change(self, request: PlanChangeRequest) -> PlanChangePreview: ...

    async def schedule_plan_change(
        self, request: PlanChangeRequest, *, idempotency_key: str
    ) -> None: ...

    def verify_event(self, payload: bytes, signature: str) -> ProviderEvent: ...
