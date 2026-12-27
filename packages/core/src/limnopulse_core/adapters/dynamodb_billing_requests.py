import math
from collections.abc import Mapping
from typing import Any

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_billing import (
    DynamoBillingRepository,
    closed_values,
    listed_values,
)
from limnopulse_core.adapters.dynamodb_v2 import DynamoConditionalConflict
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_core.domain.plan_change_requests import (
    PlanChange,
    PlanChangeAnswer,
    PlanChangeState,
    answer_of,
)
from limnopulse_core.repositories.billing_requests import ProviderKeyPurpose

Item = dict[str, Any]

PLAN_CHANGE_FIELDS = (
    "tenant_id",
    "provider_customer_id",
    "provider_subscription_id",
    "request_hash",
    "target_plan_version_id",
    "timing",
    "effective_at",
    "attempt",
    "state",
    "failure",
    "failures",
    "started_at",
    "lease_until",
    "last_ended_at",
    "settled_at",
    "version",
    "schema_version",
)
PLAN_CHANGE_ANSWER_FIELDS = (
    "tenant_id",
    "request_hash",
    "target_plan_version_id",
    "timing",
    "effective_at",
    "state",
    "failure",
    "answered_at",
    "expires_at",
    "schema_version",
)
FIRST_ATTEMPT = 1

_KEYS = BillingKeyBuilder()


def plan_change_to_item(change: PlanChange) -> Item:
    return {
        **_KEYS.plan_change(change.tenant_id),
        "entity_type": "billing_plan_change",
        **closed_values(PlanChange, change, PLAN_CHANGE_FIELDS),
    }


def plan_change_from_item(item: Mapping[str, Any]) -> PlanChange:
    return PlanChange.model_validate(listed_values(item, PLAN_CHANGE_FIELDS))


def plan_change_answer_to_item(answer: PlanChangeAnswer) -> Item:
    values = closed_values(PlanChangeAnswer, answer, PLAN_CHANGE_ANSWER_FIELDS)
    return {
        **_KEYS.plan_change_answer(answer.tenant_id, answer.request_hash),
        "entity_type": "billing_plan_change_answer",
        **values,
        "retained_until": values["expires_at"],
        "expires_at": math.ceil(answer.expires_at.timestamp()),
    }


def plan_change_answer_from_item(item: Mapping[str, Any]) -> PlanChangeAnswer:
    return PlanChangeAnswer.model_validate(
        {**listed_values(item, PLAN_CHANGE_ANSWER_FIELDS), "expires_at": item["retained_until"]}
    )


class DynamoBillingRequestRepository(DynamoBillingRepository):
    async def get_plan_change(self, tenant_id: str) -> PlanChange | None:
        item = await self.get_item(_KEYS.plan_change(tenant_id), consistent=True)
        return None if item is None else plan_change_from_item(item)

    async def get_plan_change_answer(
        self, tenant_id: str, request_hash: str
    ) -> PlanChangeAnswer | None:
        key = _KEYS.plan_change_answer(tenant_id, request_hash)
        item = await self.get_item(key, consistent=True)
        return None if item is None else plan_change_answer_from_item(item)

    async def open_plan_change(
        self,
        change: PlanChange,
        *,
        replaces: PlanChange | None,
        audit: BillingAuditEvent | None = None,
    ) -> None:
        if change.state is not PlanChangeState.OPEN:
            raise ValueError("a plan change is opened before it is answered")
        item = plan_change_to_item(change)
        if replaces is None:
            expected = (1, 1)
            put = self.put_new_request(item)
        else:
            if replaces.tenant_id != change.tenant_id:
                raise ValueError("the replaced plan change belongs to another tenant")
            if replaces.state is PlanChangeState.OPEN:
                raise ConflictError("another plan change is open")
            expected = (replaces.version + 1, replaces.attempt + 1)
            put = self.put_versioned_request(item, replaces.version)
        if (change.version, change.attempt) != expected:
            raise ValueError("a new plan change follows the one that it replaces")
        unanswered = self.condition_check_request(
            _KEYS.plan_change_answer(change.tenant_id, change.request_hash),
            condition="attribute_not_exists(PK)",
        )
        await self._commit(
            [
                {"Put": put},
                {"ConditionCheck": unanswered},
                *self._audit_actions(change.tenant_id, audit),
            ]
        )

    async def save_plan_change(self, change: PlanChange) -> None:
        if change.state is not PlanChangeState.OPEN:
            raise ValueError("an answer is saved through settle_plan_change")
        await self._commit([{"Put": self._open_change_put(change)}])

    async def settle_plan_change(
        self, change: PlanChange, *, audit: BillingAuditEvent | None = None
    ) -> PlanChangeAnswer:
        answer = answer_of(change, change.request_hash)
        close = {"Put": self._open_change_put(change)}
        audits = self._audit_actions(change.tenant_id, audit)
        try:
            await self._commit(
                [
                    close,
                    {"Put": self.put_new_request(plan_change_answer_to_item(answer))},
                    *audits,
                ]
            )
        except DynamoConditionalConflict:
            stored = await self.get_plan_change_answer(change.tenant_id, change.request_hash)
            if stored is None:
                raise
            await self._commit([close, *audits])
            return stored
        return answer

    async def record_plan_change_answer(self, answer: PlanChangeAnswer) -> PlanChangeAnswer:
        not_open_for_it = self.condition_check_request(
            _KEYS.plan_change(answer.tenant_id),
            condition="attribute_not_exists(PK) OR #hash <> :hash OR #state <> :open",
            names={"#hash": "request_hash", "#state": "state"},
            values={":hash": answer.request_hash, ":open": PlanChangeState.OPEN.value},
        )
        try:
            await self._commit(
                [
                    {"Put": self.put_new_request(plan_change_answer_to_item(answer))},
                    {"ConditionCheck": not_open_for_it},
                ]
            )
        except DynamoConditionalConflict:
            stored = await self.get_plan_change_answer(answer.tenant_id, answer.request_hash)
            if stored is None:
                raise
            return stored
        return answer

    async def get_key_attempt(self, tenant_id: str, purpose: ProviderKeyPurpose) -> int:
        key = _KEYS.provider_key_attempt(tenant_id, purpose.value)
        item = await self.get_item(key, consistent=True)
        return FIRST_ATTEMPT if item is None else int(item["version"])

    async def advance_key_attempt(
        self, tenant_id: str, purpose: ProviderKeyPurpose, *, spent: int
    ) -> None:
        item = {
            **_KEYS.provider_key_attempt(tenant_id, purpose.value),
            "entity_type": "billing_provider_key",
            "tenant_id": tenant_id,
            "version": spent + 1,
            "schema_version": 1,
        }
        put = (
            self.put_new_request(item)
            if spent == FIRST_ATTEMPT
            else self.put_versioned_request(item, spent)
        )
        try:
            await self._commit([{"Put": put}])
        except DynamoConditionalConflict:
            if await self.get_key_attempt(tenant_id, purpose) <= spent:
                raise

    async def record_billing_decision(self, audit: BillingAuditEvent) -> None:
        await self._commit(self._audit_actions(audit.tenant_id, audit))

    def _open_change_put(self, change: PlanChange) -> dict[str, Any]:
        return self.put_request(
            plan_change_to_item(change),
            condition="#version = :expected_version AND #state = :open AND #attempt = :attempt",
            names={"#version": "version", "#state": "state", "#attempt": "attempt"},
            values={
                ":expected_version": change.version - 1,
                ":open": PlanChangeState.OPEN.value,
                ":attempt": change.attempt,
            },
        )
