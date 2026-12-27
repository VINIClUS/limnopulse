import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

from limnopulse_core.adapters.dynamodb_billing import COUNTED_ROWS
from limnopulse_core.adapters.dynamodb_usage import UsageChange, UsageCounterActions
from limnopulse_core.adapters.dynamodb_v2 import (
    MAX_TRANSACTION_ACTIONS,
    DynamoConditionalConflict,
    DynamoV2RepositoryBase,
    conditional_failure_indexes,
    utc_now,
)
from limnopulse_core.adapters.entitlement_lookup import QuotaStore, log_decision, look_up_usage
from limnopulse_core.adapters.transaction_retry import (
    CONFLICT_ATTEMPTS,
    retry_transaction_conflicts,
)
from limnopulse_core.core.errors import EntitlementsUnavailableError, QuotaDeniedError
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.entitlement_decisions import (
    ReasonCode,
    ResourceChange,
    TenantEntitlements,
    Verdict,
    decide_resource_change,
)
from limnopulse_core.domain.v2_common import QuotaDimension

SNAPSHOT_ROUNDS = 3
SEND_DEADLINE_SECONDS = 10.0
NEW_ROW_CONDITION = "attribute_not_exists(PK)"

type Action = Mapping[str, Any]
type Send = Callable[[Sequence[Action]], Awaitable[None]]

_DESERIALIZER = TypeDeserializer()


class _DeadlinePassed(Exception):
    pass


@dataclass
class ConflictBudget:
    attempts: int = CONFLICT_ATTEMPTS
    seconds: float = SEND_DEADLINE_SECONDS
    monotonic: Callable[[], float] = time.monotonic
    started: float = field(init=False)

    def __post_init__(self) -> None:
        self.started = self.monotonic()

    @property
    def expired(self) -> bool:
        return self.monotonic() - self.started >= self.seconds


def merged_changes(changes: Sequence[UsageChange]) -> list[UsageChange]:
    nets: dict[QuotaDimension, int] = {}
    for change in changes:
        nets[change.dimension] = nets.get(change.dimension, 0) + change.net
    return [UsageChange(dimension, net) for dimension, net in nets.items()]


def counted_dimension(table_name: str, table: str, pk: str, sk: str) -> QuotaDimension | None:
    if table != table_name or not pk.startswith("TENANT#"):
        return None
    return next(
        (dimension for dimension, (prefix, _) in COUNTED_ROWS.items() if sk.startswith(prefix)),
        None,
    )


def created_changes(table_name: str, actions: Sequence[Action]) -> list[UsageChange]:
    changes = []
    for action in actions:
        (put,) = action.values()
        row = put.get("Item")
        if row is None:
            continue
        dimension = counted_dimension(table_name, put["TableName"], row["PK"]["S"], row["SK"]["S"])
        if dimension is None:
            continue
        if not put.get("ConditionExpression", "").startswith(NEW_ROW_CONDITION):
            raise ValueError("a put of a counted row creates it")
        _, counts = COUNTED_ROWS[dimension]
        item = {name: _DESERIALIZER.deserialize(value) for name, value in row.items()}
        changes.append(UsageChange(dimension, int(counts(item))))
    return merged_changes(changes)


class QuotaWriter:
    def __init__(
        self,
        table_name: str,
        *,
        store: QuotaStore | None = None,
        mode: EnforcementMode = EnforcementMode.AUDIT,
        clock: Callable[[], datetime] = utc_now,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if mode is EnforcementMode.ENFORCE and store is None:
            raise ValueError("enforcement needs a billing store")
        self.table_name = table_name
        self.mode = mode
        self._store = store
        self._clock = clock
        self._sleep = sleep
        self._usage = UsageCounterActions(table_name)

    def counted(
        self, tenant_id: str, actions: Sequence[Action], changes: Sequence[UsageChange] = ()
    ) -> list[Action]:
        usage = merged_changes([*created_changes(self.table_name, actions), *changes])
        return [*actions, *self._usage.change(tenant_id, usage)]

    async def commit(
        self,
        tenant_id: str,
        actions: Sequence[Action],
        send: Send,
        *,
        changes: Sequence[UsageChange] = (),
        budget: ConflictBudget | None = None,
    ) -> None:
        usage = merged_changes([*created_changes(self.table_name, actions), *changes])
        spent = ConflictBudget() if budget is None else budget
        for sent in range(SNAPSHOT_ROUNDS):
            if sent and spent.expired:
                break
            counters = await self._usage_actions(tenant_id, usage)
            transaction = [*actions, *counters]
            if len(transaction) > MAX_TRANSACTION_ACTIONS:
                raise ValueError("a transaction needs 1 to 100 actions")
            try:
                await self._send(transaction, send, spent)
                return
            except (ClientError, DynamoConditionalConflict) as exc:
                failed = conditional_failure_indexes(exc)
                if not any(index >= len(actions) for index in failed):
                    raise
                host = tuple(index for index in failed if index < len(actions))
                if host and isinstance(exc, DynamoConditionalConflict):
                    raise DynamoConditionalConflict(host) from exc
                if host:
                    raise
                if len(actions) + len(usage) not in failed:
                    full = usage[failed[0] - len(actions)].dimension
                    raise QuotaDeniedError(ReasonCode.QUOTA_EXCEEDED.value, full.value) from exc
        raise EntitlementsUnavailableError("the entitlements changed during the write")

    async def _usage_actions(
        self, tenant_id: str, changes: Sequence[UsageChange]
    ) -> list[dict[str, Any]]:
        increases = [change.dimension for change in changes if change.net > 0]
        if self._store is None or not increases:
            return self._usage.change(tenant_id, changes)
        lookup, counters = await look_up_usage(self._store, tenant_id, increases)
        decision = decide_resource_change(
            [
                ResourceChange(change.dimension, change.net, counters.get(change.dimension))
                for change in changes
            ],
            lookup,
            self.mode,
            self._clock(),
        )
        log_decision(tenant_id, self.mode, decision)
        if self.mode is EnforcementMode.AUDIT:
            return self._usage.change(tenant_id, changes)
        if decision.verdict is Verdict.DENY:
            raise QuotaDeniedError(
                decision.reason.value,
                None if decision.dimension is None else decision.dimension.value,
            )
        if not isinstance(lookup, TenantEntitlements):
            raise EntitlementsUnavailableError(decision.reason.value)
        return self._usage.change_within_limits(tenant_id, changes, lookup)

    async def _send(
        self, transaction: Sequence[Action], send: Send, budget: ConflictBudget
    ) -> None:
        conflict: ClientError | None = None

        async def once() -> None:
            nonlocal conflict
            if conflict is not None and budget.expired:
                raise _DeadlinePassed
            budget.attempts -= 1
            try:
                await send(transaction)
            except ClientError as exc:
                conflict = exc
                raise

        try:
            await retry_transaction_conflicts(
                once, attempts=max(1, budget.attempts), sleep=self._sleep
            )
        except _DeadlinePassed:
            assert conflict is not None
            raise conflict from None


class CountedRepositoryBase(DynamoV2RepositoryBase):
    def __init__(
        self,
        table_name: str,
        client: Any,
        *,
        clock: Callable[[], datetime] = utc_now,
        quotas: QuotaWriter | None = None,
    ) -> None:
        super().__init__(table_name, client, clock=clock)
        self.quotas = QuotaWriter(table_name) if quotas is None else quotas

    async def counted_write(
        self,
        tenant_id: str,
        actions: Sequence[Action],
        *,
        changes: Sequence[UsageChange] = (),
        budget: ConflictBudget | None = None,
    ) -> None:
        await self.quotas.commit(
            tenant_id, actions, self.transact_write, changes=changes, budget=budget
        )
