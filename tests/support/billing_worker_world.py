import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.adapters.dynamodb_billing import UsageMeasurement
from limnopulse_core.domain.billing import (
    BillingAccount,
    ProviderEvidence,
    SubscriptionFacts,
    project_snapshot,
)
from limnopulse_core.domain.billing_audit import BillingAuditActor
from limnopulse_core.domain.billing_events import BillingEvent
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_core.domain.work_queue import WorkQueueMessage
from limnopulse_workers.billing_metrics import StructuredLogBillingMetrics
from limnopulse_workers.services.billing_messages import BillingEventProcessor, RetrySchedule
from limnopulse_workers.services.billing_pass import BillingPass
from limnopulse_workers.services.billing_reconciler import (
    EvidenceSource,
    NoStopNotices,
    StopNotice,
    StopNotices,
    TenantReconciler,
)
from limnopulse_workers.services.billing_recount import AuditOrigin, UsageRecounter
from tests.support.billing_fakes import FakeBillingProvider, InMemoryBillingStore
from tests.support.billing_strategies import CUSTOMER, DAY_ZERO, TENANT, trial_account

EVENT_ORIGIN = AuditOrigin(BillingAuditActor.WORKER, "billing-worker", "billing_worker.event")
PASS_ORIGIN = AuditOrigin(BillingAuditActor.WORKER, "billing-worker", "billing_worker.pass")


@dataclass
class CountingBillingStore(InMemoryBillingStore):
    counted: dict[tuple[str, QuotaDimension], int] = field(default_factory=dict)

    async def measure_usage(self, tenant_id: str, dimension: QuotaDimension) -> UsageMeasurement:
        counter = await self.get_usage_counter(tenant_id, dimension)
        await asyncio.sleep(0)
        return UsageMeasurement(counter, self.counted.get((tenant_id, dimension), 0))

    def add_account(self, account: BillingAccount) -> None:
        self.accounts[account.tenant_id] = account
        self.snapshots[account.tenant_id] = project_snapshot(account, None, account.created_at)
        if account.provider_customer_id is not None:
            key = (BILLING_PROVIDER_KEY, account.provider_customer_id)
            self.customers[key] = account.tenant_id


@dataclass
class RecordingBillingMetrics:
    recorded: list[tuple[str, float, dict[str, str]]] = field(default_factory=list)

    def record(self, name: str, value: float = 1, **labels: str) -> None:
        StructuredLogBillingMetrics(logging.getLogger("tests.billing")).record(
            name, value, **labels
        )
        self.recorded.append((name, value, labels))

    def labelled(self, name: str, label: str) -> list[str]:
        return [labels[label] for recorded, _, labels in self.recorded if recorded == name]

    def values(self, name: str) -> list[float]:
        return [value for recorded, value, _ in self.recorded if recorded == name]


@dataclass
class IssuingNotices:
    issued: list[StopNotice] = field(default_factory=list)
    accepts: bool = True

    async def issue_stop_notice(self, notice: StopNotice) -> bool:
        await asyncio.sleep(0)
        if self.accepts:
            self.issued.append(notice)
        return self.accepts


@dataclass
class ProviderProbe:
    provider: FakeBillingProvider
    before: Callable[[], None] = lambda: None
    after: Callable[[], None] = lambda: None
    calls: int = 0

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        self.calls += 1
        self.before()
        found = await self.provider.retrieve_evidence(provider_customer_id)
        self.after()
        return found


def linked_provider(*subscriptions: SubscriptionFacts) -> FakeBillingProvider:
    provider = FakeBillingProvider()
    provider.customers["customer"] = CUSTOMER
    provider.subscriptions[CUSTOMER] = list(subscriptions)
    return provider


class BillingWorkerWorld:
    def __init__(
        self,
        *subscriptions: SubscriptionFacts,
        account: BillingAccount | None = None,
        notices: StopNotices | None = None,
        store: CountingBillingStore | None = None,
        source: EvidenceSource | None = None,
        with_provider: bool = True,
    ) -> None:
        self.store = store or CountingBillingStore()
        self.store.add_account(account or trial_account())
        self.provider = linked_provider(*subscriptions)
        self.probe = ProviderProbe(self.provider)
        self.metrics = RecordingBillingMetrics()
        self.notices = notices or NoStopNotices()
        self.source = (source or self.probe) if with_provider else None
        self.monotonic = 0.0
        self.marks = 0

    @property
    def now(self) -> datetime:
        return self.provider.now

    def clock(self) -> datetime:
        return self.provider.now

    def at_day(self, number: float) -> None:
        self.provider.now = DAY_ZERO + timedelta(days=number)

    def advance(self, **duration: float) -> None:
        self.provider.now += timedelta(**duration)

    def show(self, *subscriptions: SubscriptionFacts) -> None:
        self.provider.subscriptions[CUSTOMER] = list(subscriptions)

    @property
    def account(self) -> BillingAccount:
        return self.store.accounts[TENANT]

    def reconciler(self, origin: AuditOrigin = PASS_ORIGIN) -> TenantReconciler:
        return TenantReconciler(
            self.store,
            self.source,
            self.notices,
            origin=origin,
            metrics=self.metrics,
            clock=self.clock,
        )

    def processor(self) -> BillingEventProcessor:
        return BillingEventProcessor(
            receipts=self.store,
            customers=self.store,
            reconciler=self.reconciler(EVENT_ORIGIN),
            provider_key=BILLING_PROVIDER_KEY,
            livemode=False,
            retry=RetrySchedule(base=30, cap=900, random=lambda: 1.0),
            metrics=self.metrics,
            clock=self.clock,
        )

    def billing_pass(
        self,
        *,
        budget_seconds: float = 300.0,
        page_size: int = 2,
        tenant_deadline_seconds: float = 5.0,
    ) -> BillingPass:
        def mark() -> None:
            self.marks += 1

        return BillingPass(
            registry=self.store,
            accounts=self.store,
            reconciler=self.reconciler(),
            recounter=UsageRecounter(self.store, origin=PASS_ORIGIN, clock=self.clock),
            metrics=self.metrics,
            clock=self.clock,
            monotonic=lambda: self.monotonic,
            liveness=mark,
            budget_seconds=budget_seconds,
            tenant_deadline_seconds=tenant_deadline_seconds,
            page_size=page_size,
        )

    def audits(self) -> list[tuple[str, str | None, str | None]]:
        return [
            (event.action, event.before_status, event.after_status)
            for event in self.store.audits.values()
        ]


def billing_event(
    number: int = 1,
    *,
    customer: str | None = CUSTOMER,
    livemode: bool = False,
    created: datetime = DAY_ZERO,
) -> BillingEvent:
    return BillingEvent(
        event_id=f"evt_{number}",
        event_type="invoice.paid",
        livemode=livemode,
        created=created,
        customer_id=customer,
        subscription_id=None,
    )


def queue_message(body: str, *, receive_count: int = 1, number: int = 1) -> WorkQueueMessage:
    return WorkQueueMessage(
        message_id=f"m-{number}",
        receipt_handle=f"r-{number}-{receive_count}",
        body=body,
        receive_count=receive_count,
        sent_at=DAY_ZERO,
    )
