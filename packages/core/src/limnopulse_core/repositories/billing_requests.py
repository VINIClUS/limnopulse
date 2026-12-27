from enum import StrEnum
from typing import Protocol, runtime_checkable

from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.plan_change_requests import PlanChange, PlanChangeAnswer


class ProviderKeyPurpose(StrEnum):
    CUSTOMER = "customer"
    CHECKOUT = "checkout"


@runtime_checkable
class PlanChangeRepository(Protocol):
    async def get_plan_change(self, tenant_id: str) -> PlanChange | None: ...

    async def get_plan_change_answer(
        self, tenant_id: str, request_hash: str
    ) -> PlanChangeAnswer | None: ...

    async def open_plan_change(
        self,
        change: PlanChange,
        *,
        replaces: PlanChange | None,
        audit: BillingAuditEvent | None = None,
    ) -> None: ...

    async def save_plan_change(self, change: PlanChange) -> None: ...

    async def settle_plan_change(
        self, change: PlanChange, *, audit: BillingAuditEvent | None = None
    ) -> PlanChangeAnswer: ...

    async def record_plan_change_answer(self, answer: PlanChangeAnswer) -> PlanChangeAnswer: ...


@runtime_checkable
class ProviderKeyAttemptRepository(Protocol):
    async def get_key_attempt(self, tenant_id: str, purpose: ProviderKeyPurpose) -> int: ...

    async def advance_key_attempt(
        self, tenant_id: str, purpose: ProviderKeyPurpose, *, spent: int
    ) -> None: ...


@runtime_checkable
class BillingDecisionLog(Protocol):
    async def record_billing_decision(self, audit: BillingAuditEvent) -> None: ...
