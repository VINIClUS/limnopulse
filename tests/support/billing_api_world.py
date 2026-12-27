import asyncio
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pytest

from limnopulse_api.core.config import Settings
from limnopulse_api.services.billing import BillingGateway, BillingOffer
from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.adapters.dynamodb_billing_requests import DynamoBillingRequestRepository
from limnopulse_core.adapters.dynamodb_v2 import DynamoV2RepositoryBase
from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import (
    BillingCurrency,
    BillingInterval,
    EnforcementMode,
    InvoiceState,
    SubscriptionFacts,
)
from limnopulse_core.domain.plan_change_requests import (
    PlanChange,
    PlanChangeTiming,
    change_timing,
)
from limnopulse_core.domain.plans import PlanKey
from limnopulse_core.domain.roles import TenantRole
from limnopulse_core.repositories.billing import (
    CheckoutRequest,
    OpenCheckout,
    PlanChangeRequest,
)
from tests.support.billing_fakes import FakeBillingProvider, provider_error
from tests.support.billing_strategies import DAY_ZERO, invoice, subscription
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_farm import Farm, open_farm

OWNER = "sub_1"
BILLING = "/v1/tenants/{t}/billing"
SUMMARY = f"{BILLING}/summary"
ENTITLEMENTS = f"{BILLING}/entitlements"
PLANS = f"{BILLING}/plans"
SUBSCRIPTION = f"{BILLING}/subscription"
CHECKOUT = f"{BILLING}/checkout-sessions"
PORTAL = f"{BILLING}/portal-sessions"
PREVIEW = f"{BILLING}/plan-change-preview"
CHANGES = f"{BILLING}/plan-changes"
WEB = "https://app.example"
OFFERS = tuple(
    BillingOffer(plan, interval, BillingCurrency.BRL)
    for plan in ("starter@1", "farm@1", "pro@1")
    for interval in BillingInterval
)
ORDER = {
    "plan_key": "farm",
    "billing_interval": "month",
    "currency": "BRL",
    "success_path": "/settings/billing/success",
    "cancel_path": "/settings/billing",
}

type Step = Callable[[], Awaitable[object] | None]


@dataclass
class Sent:
    request: PlanChangeRequest
    key: str


@dataclass
class ScriptedProvider(FakeBillingProvider):
    failures: dict[str, list[BillingProviderErrorCode]] = field(default_factory=dict)
    losses: list[bool] = field(default_factory=list)
    declines: list[BillingProviderErrorCode] = field(default_factory=list)
    late: list[Sent] = field(default_factory=list)
    sent: list[Sent] = field(default_factory=list)
    opened: list[CheckoutRequest] = field(default_factory=list)
    customer_keys: list[str] = field(default_factory=list)
    before: dict[str, Step] = field(default_factory=dict)

    async def _enter(self, operation: str) -> None:
        step = self.before.pop(operation, None)
        waiting = None if step is None else step()
        if waiting is not None:
            await waiting
        planned = self.failures.get(operation)
        if planned:
            raise provider_error(planned.pop(0))

    async def create_customer(self, tenant_id: str, *, idempotency_key: str) -> str:
        self.customer_keys.append(idempotency_key)
        await self._enter("create_customer")
        return await super().create_customer(tenant_id, idempotency_key=idempotency_key)

    async def open_checkout(self, request: CheckoutRequest) -> OpenCheckout:
        self.opened.append(request)
        await self._enter("open_checkout")
        return await super().open_checkout(request)

    async def read_checkout(self, session_id: str) -> Any:
        await self._enter("read_checkout")
        return await super().read_checkout(session_id)

    async def expire_checkout(self, session_id: str) -> None:
        await self._enter("expire_checkout")
        await super().expire_checkout(session_id)

    async def open_portal(self, provider_customer_id: str, *, return_url: str) -> str:
        await self._enter("open_portal")
        return await super().open_portal(provider_customer_id, return_url=return_url)

    async def retrieve_evidence(self, provider_customer_id: str) -> Any:
        await self._enter("retrieve_evidence")
        return await super().retrieve_evidence(provider_customer_id)

    async def read_plan_state(
        self, provider_customer_id: str, provider_subscription_id: str
    ) -> Any:
        await self._enter("read_plan_state")
        return await super().read_plan_state(provider_customer_id, provider_subscription_id)

    async def preview_plan_change(self, request: PlanChangeRequest) -> Any:
        await self._enter("preview_plan_change")
        return await super().preview_plan_change(request)

    async def schedule_plan_change(
        self, request: PlanChangeRequest, *, idempotency_key: str
    ) -> None:
        self.sent.append(Sent(request, idempotency_key))
        await self._enter("schedule_plan_change")
        if self.declines:
            raise provider_error(self.declines.pop(0))
        if self.losses:
            if self.losses.pop(0):
                await super().schedule_plan_change(request, idempotency_key=idempotency_key)
            else:
                self.late.append(Sent(request, idempotency_key))
            raise provider_error(BillingProviderErrorCode.CONNECTION_FAILED)
        await super().schedule_plan_change(request, idempotency_key=idempotency_key)

    def land_late_writes(self) -> None:
        while self.late:
            write = self.late.pop()
            asyncio.run(
                FakeBillingProvider.schedule_plan_change(
                    self, write.request, idempotency_key=write.key
                )
            )


@dataclass
class BillingWorld:
    farm: Farm
    provider: ScriptedProvider
    store: DynamoBillingRequestRepository
    clicked: dict[tuple[str, str], PlanChangeTiming] = field(default_factory=dict)

    @property
    def tenant_id(self) -> str:
        return self.farm.tenant_id

    @property
    def state(self) -> Any:
        return self.farm.http.app.state  # type: ignore[attr-defined]

    def now(self) -> datetime:
        return self.provider.now

    def wait(self, **elapsed: float) -> None:
        self.provider.now += timedelta(**elapsed)

    def ask(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        key: str | None = None,
        user: str = OWNER,
        tenant: str | None = None,
    ) -> tuple[int, Any]:
        self.farm.sent += 1
        response = self.farm.http.request(
            method,
            path.replace("{t}", tenant or self.tenant_id),
            json=body,
            headers={
                "X-Dev-User-Sub": user,
                "Idempotency-Key": key or f"request-{self.farm.sent:04d}",
            },
        )
        return response.status_code, response.json()

    def checkout(self, **changes: str) -> tuple[int, Any]:
        return self.ask("POST", CHECKOUT, {**ORDER, **changes})

    def shown_timing(self, plan: str) -> PlanChangeTiming:
        current = [
            item.plan_version_id for held in self.provider.subscriptions.values() for item in held
        ]
        shown = change_timing(current[0], PlanKey(plan)) if current else None
        return shown or PlanChangeTiming.NOW

    def change(
        self, plan: str, key: str | None = None, *, timing: PlanChangeTiming | None = None
    ) -> tuple[int, Any]:
        chosen = timing or self.shown_timing(plan)
        if key is not None:
            chosen = self.clicked.setdefault((key, plan), chosen) if timing is None else timing
        return self.ask("POST", CHANGES, {"plan_key": plan, "timing": chosen.value}, key=key)

    def preview(self, plan: str) -> tuple[int, Any]:
        return self.ask("POST", PREVIEW, {"plan_key": plan})

    def join(self, user: str, role: TenantRole, status: str = "active") -> None:
        row = dict(self.farm.dynamo.items[(f"USER#{OWNER}", f"TENANT#{self.tenant_id}")])
        row.update(PK=f"USER#{user}", cognito_sub=user, role=role.value, status=status)
        self.farm.dynamo.items[(row["PK"], row["SK"])] = row

    def link(self) -> str:
        async def linked() -> str:
            account = await self.store.get_billing_account(self.tenant_id)
            assert account is not None
            if account.provider_customer_id is not None:
                return account.provider_customer_id
            customer = await FakeBillingProvider.create_customer(
                self.provider, self.tenant_id, idempotency_key="seed"
            )
            await self.store.link_provider_customer(
                self.tenant_id, BILLING_PROVIDER_KEY, customer, expected_version=account.version
            )
            return customer

        return asyncio.run(linked())

    def subscribe(self, plan: str = "farm@1", *, facts: SubscriptionFacts | None = None) -> str:
        customer = self.link()
        paid = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=0)
        self.provider.subscriptions[customer] = [facts or subscription(paid, plan=plan)]
        return customer

    def plan(self) -> str:
        (listed,) = self.provider.subscriptions.values()
        return listed[0].plan_version_id

    def scheduled(self) -> str | None:
        change = self.provider.scheduled.get("sub_a")
        return None if change is None else change.target_plan_version_id

    def held(self) -> PlanChange | None:
        return asyncio.run(self.store.get_plan_change(self.tenant_id))

    def audits(self, tenant: str | None = None) -> list[dict[str, Any]]:
        reader = DynamoV2RepositoryBase("LimnopulseAudit", self.farm.dynamo)
        month = f"{self.now():%Y-%m}"
        rows = reader.query_prefix_sync(
            f"TENANT#{tenant or self.tenant_id}#MONTH#{month}", "20", consistent=True
        )
        return [row for row in rows if row.get("source") == "api.billing"]

    def actions(self, tenant: str | None = None) -> list[tuple[str, str]]:
        return [(row["action"], row["actor_id"]) for row in self.audits(tenant)]


def open_world(
    monkeypatch: pytest.MonkeyPatch, mode: EnforcementMode = EnforcementMode.ENFORCE
) -> Iterator[BillingWorld]:
    dynamo = IngestionDynamoClient()
    settings = Settings(_env_file=None, app_env="test", billing_enforcement=mode)
    for farm in open_farm(monkeypatch, settings, dynamo):
        provider = ScriptedProvider(now=DAY_ZERO + timedelta(minutes=1))
        store = DynamoBillingRequestRepository(
            "LimnopulseDomain", dynamo, audit_table_name="LimnopulseAudit"
        )
        world = BillingWorld(farm, provider, store)
        world.state.billing_gateway = BillingGateway(provider, OFFERS, WEB)
        world.state.billing_clock = world.now
        yield world
