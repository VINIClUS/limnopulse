from dataclasses import dataclass, field

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.plan_change_requests import (
    PlanChange,
    PlanChangeAnswer,
    PlanChangeState,
    answer_of,
)
from limnopulse_core.repositories.billing_requests import ProviderKeyPurpose


@dataclass
class InMemoryBillingRequestStore:
    changes: dict[str, PlanChange] = field(default_factory=dict)
    answers: dict[tuple[str, str], PlanChangeAnswer] = field(default_factory=dict)
    attempts: dict[tuple[str, ProviderKeyPurpose], int] = field(default_factory=dict)
    decisions: list[BillingAuditEvent] = field(default_factory=list)

    async def get_plan_change(self, tenant_id: str) -> PlanChange | None:
        return self.changes.get(tenant_id)

    async def get_plan_change_answer(
        self, tenant_id: str, request_hash: str
    ) -> PlanChangeAnswer | None:
        return self.answers.get((tenant_id, request_hash))

    async def open_plan_change(
        self,
        change: PlanChange,
        *,
        replaces: PlanChange | None,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        if change.state is not PlanChangeState.OPEN:
            raise ValueError("a plan change is opened before it is answered")
        if replaces is not None and replaces.tenant_id != change.tenant_id:
            raise ValueError("the replaced plan change belongs to another tenant")
        if replaces is not None and replaces.state is PlanChangeState.OPEN:
            raise ConflictError("another plan change is open")
        expected = (1, 1) if replaces is None else (replaces.version + 1, replaces.attempt + 1)
        if (change.version, change.attempt) != expected:
            raise ValueError("a new plan change follows the one that it replaces")
        self._require_own(change.tenant_id, audit)
        if self.changes.get(change.tenant_id) != replaces:
            raise ConflictError("the plan change was replaced")
        if (change.tenant_id, change.request_hash) in self.answers:
            raise ConflictError("the request is already answered")
        self._record(change.tenant_id, audit)
        self.changes[change.tenant_id] = change

    async def save_plan_change(self, change: PlanChange) -> None:
        if change.state is not PlanChangeState.OPEN:
            raise ValueError("an answer is saved through settle_plan_change")
        self._require_open(change)
        self.changes[change.tenant_id] = change

    async def settle_plan_change(
        self, change: PlanChange, *, audit: BillingAuditEvent | None = None
    ) -> PlanChangeAnswer:
        answer = answer_of(change, change.request_hash)
        self._require_own(change.tenant_id, audit)
        self._require_open(change)
        self._record(change.tenant_id, audit)
        self.changes[change.tenant_id] = change
        return self.answers.setdefault((change.tenant_id, change.request_hash), answer)

    async def plant_answer(self, answer: PlanChangeAnswer) -> None:
        self.answers[(answer.tenant_id, answer.request_hash)] = answer

    async def record_plan_change_answer(self, answer: PlanChangeAnswer) -> PlanChangeAnswer:
        key = (answer.tenant_id, answer.request_hash)
        held = self.changes.get(answer.tenant_id)
        if (
            key not in self.answers
            and held is not None
            and held.state is PlanChangeState.OPEN
            and held.request_hash == answer.request_hash
        ):
            raise ConflictError("the plan change of the request is open")
        return self.answers.setdefault(key, answer)

    async def get_key_attempt(self, tenant_id: str, purpose: ProviderKeyPurpose) -> int:
        return self.attempts.get((tenant_id, purpose), 1)

    async def advance_key_attempt(
        self, tenant_id: str, purpose: ProviderKeyPurpose, *, spent: int
    ) -> None:
        if await self.get_key_attempt(tenant_id, purpose) == spent:
            self.attempts[(tenant_id, purpose)] = spent + 1

    async def record_billing_decision(self, audit: BillingAuditEvent) -> None:
        self._record(audit.tenant_id, audit)

    def _require_open(self, change: PlanChange) -> None:
        stored = self.changes.get(change.tenant_id)
        if (
            stored is None
            or stored.state is not PlanChangeState.OPEN
            or (stored.version, stored.attempt) != (change.version - 1, change.attempt)
        ):
            raise ConflictError("the plan change moved")

    def _require_own(self, tenant_id: str, audit: BillingAuditEvent | None) -> None:
        if audit is not None and audit.tenant_id != tenant_id:
            raise ValueError("the audit event belongs to another tenant")

    def _record(self, tenant_id: str, audit: BillingAuditEvent | None) -> None:
        if audit is None:
            return
        self._require_own(tenant_id, audit)
        self.decisions.append(audit)
