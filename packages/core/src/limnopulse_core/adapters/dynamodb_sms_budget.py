from collections.abc import Mapping, Sequence
from datetime import datetime
from functools import partial
from typing import Any

from limnopulse_core.adapters.billing_keys import BillingKeyBuilder
from limnopulse_core.adapters.dynamodb_billing import (
    closed_values,
    entitlement_snapshot_from_item,
    listed_values,
)
from limnopulse_core.adapters.dynamodb_usage import UsageCounterActions
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.adapters.transaction_retry import commit_transaction
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.entitlement_decisions import TenantEntitlements
from limnopulse_core.domain.sms_budget import (
    SMS_RESERVATION_TRANSITIONS,
    SmsBudgetPeriod,
    SmsDenial,
    SmsLedger,
    SmsRequest,
    SmsReservation,
    SmsReservationState,
    align_sms_budget_period,
    new_sms_budget_period,
    reserve_sms,
    start_provider_call,
)

PERIOD_FIELDS = (
    "tenant_id",
    "period",
    "plan_version_id",
    "snapshot_version",
    "currency",
    "message_limit",
    "monetary_limit_minor",
    "max_price_per_message_minor",
    "calls_reserved",
    "calls_started",
    "monetary_reserved_minor",
    "monetary_settled_minor",
    "monetary_released_minor",
    "version",
)
RESERVATION_FIELDS = (
    "reservation_id",
    "tenant_id",
    "period",
    "amount_minor",
    "state",
    "settled_minor",
)

_KEYS = BillingKeyBuilder()


def sms_period_to_item(period: SmsBudgetPeriod) -> dict[str, Any]:
    return {
        **_KEYS.sms_budget(period.tenant_id, period.period),
        "entity_type": "sms_budget_period",
        **closed_values(SmsBudgetPeriod, period, PERIOD_FIELDS),
        "schema_version": 1,
    }


def sms_period_from_item(item: Mapping[str, Any]) -> SmsBudgetPeriod:
    return SmsBudgetPeriod.model_validate(listed_values(item, PERIOD_FIELDS))


def sms_reservation_to_item(reservation: SmsReservation) -> dict[str, Any]:
    return {
        **_KEYS.sms_reservation(
            reservation.tenant_id, reservation.period, reservation.reservation_id
        ),
        "entity_type": "sms_reservation",
        **closed_values(SmsReservation, reservation, RESERVATION_FIELDS),
        "schema_version": 1,
    }


def sms_reservation_from_item(item: Mapping[str, Any]) -> SmsReservation:
    return SmsReservation.model_validate(listed_values(item, RESERVATION_FIELDS))


def _identity(ledger: SmsLedger) -> tuple[str, str, str, str, str]:
    return (
        ledger.period.tenant_id,
        ledger.period.period,
        ledger.reservation.tenant_id,
        ledger.reservation.period,
        ledger.reservation.reservation_id,
    )


def _require_saved_transition(ledger: SmsLedger, expected: SmsLedger) -> None:
    current, target = expected.reservation.state, ledger.reservation.state
    saved = SMS_RESERVATION_TRANSITIONS.get(current, frozenset()) - {
        SmsReservationState.PROVIDER_CALL_STARTED
    }
    if (
        target not in saved
        or _identity(ledger) != _identity(expected)
        or ledger.period.version != expected.period.version + 1
    ):
        raise ConflictError("a general save does not make this change")


class DynamoSmsBudgetRepository(DynamoV2RepositoryBase):
    async def get_sms_budget_period(self, tenant_id: str, period: str) -> SmsBudgetPeriod | None:
        item = await self.get_item(_KEYS.sms_budget(tenant_id, period), consistent=True)
        return None if item is None else sms_period_from_item(item)

    async def get_sms_ledger(
        self, tenant_id: str, period: str, reservation_id: str
    ) -> SmsLedger | None:
        budget = await self.get_sms_budget_period(tenant_id, period)
        if budget is None:
            return None
        key = _KEYS.sms_reservation(tenant_id, period, reservation_id)
        item = await self.get_item(key, consistent=True)
        return None if item is None else SmsLedger(budget, sms_reservation_from_item(item))

    async def reserve_sms_budget(
        self,
        tenant_id: str,
        period: str,
        reservation_id: str,
        entitlements: TenantEntitlements,
        request: SmsRequest,
        *,
        at: datetime,
    ) -> SmsLedger | SmsDenial:
        existing = await self.get_sms_ledger(tenant_id, period, reservation_id)
        if existing is not None:
            return existing
        await self._require_snapshot(tenant_id, entitlements)
        stored = await self.get_sms_budget_period(tenant_id, period)
        current = (
            new_sms_budget_period(period, entitlements)
            if stored is None
            else align_sms_budget_period(stored, entitlements)
        )
        result = reserve_sms(current, reservation_id, request, entitlements, at)
        if isinstance(result, SmsLedger):
            await self._commit(
                [
                    self._snapshot_check(entitlements),
                    {"Put": self._period_put(result.period, stored)},
                    {"Put": self.put_new_request(sms_reservation_to_item(result.reservation))},
                ]
            )
        elif stored is not None and current != stored:
            await self._commit(
                [
                    self._snapshot_check(entitlements),
                    {"Put": self._period_put(current, stored)},
                ]
            )
        return result

    async def start_sms_call(
        self, expected: SmsLedger, entitlements: TenantEntitlements, *, at: datetime
    ) -> SmsLedger | SmsDenial:
        await self._require_ledger(expected)
        await self._require_snapshot(expected.reservation.tenant_id, entitlements)
        result = start_provider_call(expected, entitlements, at)
        if isinstance(result, SmsLedger):
            await self._commit(
                [
                    self._snapshot_check(entitlements),
                    {"Put": self._period_put(result.period, expected.period)},
                    {"Put": self._reservation_put(result.reservation, expected.reservation)},
                ]
            )
        return result

    async def save_sms_ledger(self, ledger: SmsLedger, *, expected: SmsLedger) -> None:
        await self._require_ledger(expected)
        if ledger == expected:
            return
        _require_saved_transition(ledger, expected)
        await self._commit(
            [
                {"Put": self._period_put(ledger.period, expected.period)},
                {"Put": self._reservation_put(ledger.reservation, expected.reservation)},
            ]
        )

    async def _require_ledger(self, expected: SmsLedger) -> None:
        reservation = expected.reservation
        stored = await self.get_sms_ledger(
            reservation.tenant_id, reservation.period, reservation.reservation_id
        )
        if stored != expected:
            raise ConflictError("the SMS budget changed")

    async def _require_snapshot(self, tenant_id: str, entitlements: TenantEntitlements) -> None:
        if entitlements.snapshot.tenant_id != tenant_id:
            raise ConflictError("the entitlements belong to another tenant")
        item = await self.get_item(_KEYS.entitlements(tenant_id), consistent=True)
        if item is None or entitlement_snapshot_from_item(item) != entitlements.snapshot:
            raise ConflictError("the entitlement snapshot changed")

    def _snapshot_check(self, entitlements: TenantEntitlements) -> dict[str, Any]:
        snapshot = entitlements.snapshot
        return UsageCounterActions(self.table_name).snapshot_check(
            snapshot.tenant_id, snapshot.snapshot_version
        )

    def _period_put(
        self, period: SmsBudgetPeriod, stored: SmsBudgetPeriod | None
    ) -> dict[str, Any]:
        item = sms_period_to_item(period)
        if stored is None:
            return self.put_new_request(item)
        return self.put_versioned_request(item, stored.version)

    def _reservation_put(
        self, reservation: SmsReservation, stored: SmsReservation
    ) -> dict[str, Any]:
        return self.put_request(
            sms_reservation_to_item(reservation),
            condition="#state = :state",
            names={"#state": "state"},
            values={":state": stored.state.value},
        )

    async def _commit(self, actions: Sequence[Mapping[str, Any]]) -> None:
        await commit_transaction(partial(self.transact_write, actions))
