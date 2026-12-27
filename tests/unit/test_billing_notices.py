import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest

from limnopulse_core.domain.billing import (
    InvoiceState,
    ProviderEvidence,
    StopKind,
    SubscriptionFacts,
    assign_plan,
)
from limnopulse_core.domain.billing_notices import NoticeStep
from limnopulse_workers.billing_notice_outbox import intent_from_item, intent_to_item
from limnopulse_workers.services.billing_notices import (
    AuditedNotices,
    RelayedNotices,
    StoredIntent,
)
from limnopulse_workers.services.billing_outcomes import (
    EvidenceExpired,
    EvidenceUnavailable,
    TenantResult,
)
from tests.support.billing_dynamo_kits import DynamoWorld
from tests.support.billing_notice_kits import NOTICE_OUTBOX_CONTRACT, stop_intent
from tests.support.billing_notice_stages import (
    DynamoNoticeStage,
    InMemoryNoticeOutbox,
    NoticeStage,
    RelayModel,
)
from tests.support.billing_strategies import TENANT, day, invoice, subscription, trial_account
from tests.support.billing_worker_world import BillingWorkerWorld, RecordingBillingMetrics
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient

FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1)
FAILED = invoice(1, failed=True, period_end=60, due=30)
STEP = NoticeStep


def live(*invoices: object) -> SubscriptionFacts:
    return subscription(FIRST, *invoices)  # type: ignore[arg-type]


def paid_on(number: float) -> SubscriptionFacts:
    paid = invoice(1, InvoiceState.PAID, period_end=60, due=30, settled=30)
    return live(paid.model_copy(update={"settled_at": day(number)}))


class Scene:
    def __init__(
        self,
        *subscriptions: SubscriptionFacts,
        audit: bool = False,
        members: tuple[str, ...] = ("ana",),
    ) -> None:
        self.stage = InMemoryNoticeOutbox()
        self.relay = RelayModel(self.stage)
        metrics = RecordingBillingMetrics()
        kind = AuditedNotices if audit else RelayedNotices
        notices = kind(self.stage, metrics)
        if subscriptions:
            self.world = BillingWorkerWorld(*subscriptions, notices=notices)
        else:
            self.world = BillingWorkerWorld(
                account=trial_account(customer=None), notices=notices, with_provider=False
            )
        self.world.metrics = metrics
        for name in members:
            self.stage.set_member(TENANT, name, "active")

    @contextmanager
    def versions_followed(self) -> Iterator[None]:
        self.stage.set_account_version(TENANT, self.world.account.version)
        store = self.world.store
        save = store.save_billing_account

        async def saved(*args: object, **options: object) -> object:
            account = await save(*args, **options)  # type: ignore[arg-type]
            self.stage.set_account_version(TENANT, account.version)
            return account

        store.save_billing_account = saved  # type: ignore[assignment,method-assign]
        try:
            yield
        finally:
            store.save_billing_account = save  # type: ignore[method-assign]

    async def reconcile(self, number: float) -> TenantResult:
        self.world.at_day(number)
        with self.versions_followed():
            return (await self.world.reconciler().reconcile_tenant(TENANT)).result

    async def visit(self, number: float) -> None:
        await self.reconcile(number)
        self.relay.run(day(number) + timedelta(minutes=1))

    def results(self, step: NoticeStep) -> list[str]:
        return [
            labels["result"]
            for name, _, labels in self.world.metrics.recorded
            if name == "billing_notices_total" and labels["step"] == step.value
        ]

    @property
    def sent(self) -> list[tuple[NoticeStep, int]]:
        return [(intent.step, intent.round) for _, intent, _ in self.relay.sent]


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", NOTICE_OUTBOX_CONTRACT, ids=lambda item: item.__name__)
@pytest.mark.parametrize("adapter", ["memory", "dynamodb"])
async def test_the_outbox_contract(
    scenario: Callable[[NoticeStage], Awaitable[None]], adapter: str
) -> None:
    if adapter == "memory":
        await scenario(InMemoryNoticeOutbox())
        return
    world = DynamoWorld(IngestionDynamoClient(), "LimnopulseDomain", "LimnopulseAudit")
    await scenario(DynamoNoticeStage(world.store()))


def test_a_stored_notice_round_trips_and_must_match_its_identity() -> None:
    item = intent_to_item(stop_intent())

    assert intent_from_item(item) == stop_intent()
    with pytest.raises(ValueError):
        intent_from_item({**item, "billing_round": 2})
    with pytest.raises(ValueError):
        intent_to_item(stop_intent().model_copy(update={"cancelled_at": day(27)}))


@pytest.mark.asyncio
async def test_each_step_of_a_debt_reaches_every_member_once() -> None:
    scene = Scene(live(), members=("ana", "bia"))
    await scene.visit(2)
    scene.world.show(live(FAILED))
    for half_day in range(62, 160):
        await scene.visit(half_day / 2)

    steps = [STEP.PAYMENT_FAILED, STEP.RESTRICTED, STEP.STOP_DUE, STEP.STOPPED]
    assert scene.sent == [(step, 1) for step in steps for _ in range(2)]
    facts = scene.world.account.facts
    assert facts.stop_kind is StopKind.SUSPENDED
    assert facts.stopped_at is not None and facts.notice_at is not None
    assert facts.stopped_at >= facts.notice_at + timedelta(days=3)


@pytest.mark.asyncio
async def test_no_stop_without_a_notice_that_a_member_received() -> None:
    scene = Scene()
    scene.relay.down_until = day(1000)
    for half_day in range(20, 200):
        await scene.visit(half_day / 2)
        assert scene.world.account.facts.notice_at is None
        assert scene.world.account.facts.stopped_at is None

    assert scene.sent == []
    assert scene.results(STEP.STOP_DUE).count("undelivered") > 10


async def stopped_after(scene: Scene, phase: float) -> tuple[float, int, int]:
    passes = 0
    after_due = 0
    for number in range(400):
        at = 25 + phase + number / 2
        await scene.visit(at)
        for minutes in range(30, 721, 30):
            scene.relay.run(day(at) + timedelta(minutes=minutes))
        passes += 1
        after_due += at >= 28
        stopped_at = scene.world.account.facts.stopped_at
        if stopped_at is not None:
            return (stopped_at - day(28)) / timedelta(days=1), passes, after_due
    raise AssertionError("the service never stopped")


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", [0, 0.25, 0.49])
async def test_the_stop_follows_the_due_date_by_two_passes(phase: float) -> None:
    late, passes, after_due = await stopped_after(Scene(), phase)

    assert (passes, after_due) == (8, 2)
    assert late == pytest.approx(phase + 0.5)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", [0, 0.25, 0.49])
async def test_an_outage_of_one_day_delays_the_stop_by_two_more_passes(phase: float) -> None:
    scene = Scene()
    scene.relay.down_until = day(25 + phase + 1)

    late, passes, after_due = await stopped_after(scene, phase)

    assert (passes, after_due) == (10, 4)
    assert late == pytest.approx(phase + 1.5)
    assert [found for found in scene.sent if found[0] is STEP.STOP_DUE] == [(STEP.STOP_DUE, 3)]


@pytest.mark.asyncio
async def test_a_notice_is_recorded_only_with_an_acceptance_and_with_its_instant() -> None:
    scene = Scene()
    await scene.reconcile(25)
    await scene.reconcile(25.5)
    assert scene.world.account.facts.notice_at is None
    assert scene.results(STEP.STOP_DUE) == ["written", "waiting"]

    scene.relay.run(day(26))
    await scene.reconcile(26.5)

    assert scene.world.account.facts.notice_at == day(26)
    assert scene.world.account.updated_at == day(26.5)
    assert ("billing.notice_recorded", "restricted", "restricted") in scene.world.audits()


@pytest.mark.asyncio
async def test_the_clock_of_the_relay_never_makes_a_notice_older_than_its_intent() -> None:
    scene = Scene()
    await scene.reconcile(25)
    (stored,) = scene.stage.intents.values()
    scene.stage.expand(stored.intent, ("ana",))
    scene.stage.set_delivery(stored.intent, "ana", "accepted", day(24.9))

    await scene.reconcile(25.5)

    assert scene.world.account.facts.notice_at == day(25)


@pytest.mark.asyncio
async def test_a_payment_cancels_the_open_notice_and_nothing_is_recorded() -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(live(FAILED))
    await scene.reconcile(31)
    scene.world.show(paid_on(32))
    await scene.reconcile(33)
    scene.relay.run(day(33))

    assert scene.sent == []
    assert scene.results(STEP.PAYMENT_FAILED) == ["written", "cancelled"]
    assert scene.world.account.facts.unpaid_at is None


@pytest.mark.asyncio
async def test_an_acceptance_of_an_older_debt_does_not_count_for_a_new_one() -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(live(FAILED))
    await scene.visit(31)
    await scene.visit(49)
    scene.world.show(paid_on(50))
    await scene.reconcile(50.5)
    again = invoice(2, failed=True, period_end=90, due=60)
    scene.world.show(subscription(*paid_on(50).invoices, again))
    await scene.visit(61)
    await scene.reconcile(79)

    assert scene.world.account.facts.notice_at is None
    assert scene.sent.count((STEP.PAYMENT_FAILED, 1)) == 2
    assert scene.results(STEP.STOP_DUE) == ["written", "cancelled", "written"]


@pytest.mark.asyncio
async def test_a_notice_past_its_limit_is_not_sent_when_the_next_step_opens() -> None:
    scene = Scene()
    await scene.reconcile(24.9)
    await scene.reconcile(25)
    scene.relay.run(day(25))

    assert scene.sent == [(STEP.STOP_DUE, 1)]
    assert [stored.intent.cancelled_at for stored in scene.stage.intents.values()] == [None, None]
    assert scene.results(STEP.RESTRICTED) == ["written"]


def of_another_cause(stored: StoredIntent) -> StoredIntent:
    intent = stored.intent.model_copy(update={"caused_at": day(27)})
    return StoredIntent(intent, expanded=False)


@pytest.mark.asyncio
async def test_the_open_notice_of_another_cause_is_cancelled_while_a_new_one_is_due() -> None:
    scene = Scene()
    await scene.reconcile(25)
    (stored,) = scene.stage.intents.values()
    old = of_another_cause(stored)
    scene.stage.intents = {old.intent.outbox_id: old}

    await scene.reconcile(25.5)

    assert scene.stage.intents[old.intent.outbox_id].intent.cancelled_at == day(25.5)
    assert scene.stage.intents[stored.intent.outbox_id].intent.cancelled_at is None


@pytest.mark.asyncio
async def test_each_step_of_a_trial_is_sent_once() -> None:
    scene = Scene()
    for half_day in range(20, 80):
        await scene.visit(half_day / 2)

    steps = [STEP.TRIAL_ENDING, STEP.RESTRICTED, STEP.STOP_DUE, STEP.STOPPED]
    assert scene.sent == [(step, 1) for step in steps]


@pytest.mark.asyncio
async def test_a_tenant_without_an_active_member_is_reported_and_never_stops() -> None:
    scene = Scene(members=())
    scene.stage.set_member(TENANT, "ana", "inactive")
    for number in range(20, 60):
        await scene.visit(number)

    assert scene.stage.intents == {}
    assert set(scene.results(STEP.STOP_DUE)) == {"no_member"}
    assert scene.world.account.facts.stopped_at is None

    scene.stage.set_member(TENANT, "ana", "active")
    for number in range(60, 65):
        await scene.visit(number)
    assert scene.world.account.facts.stopped_at == day(64)


@pytest.mark.asyncio
async def test_a_member_who_left_before_the_fan_out_opens_a_new_round() -> None:
    scene = Scene()
    await scene.reconcile(25)
    scene.stage.set_member(TENANT, "ana", "inactive")
    scene.relay.run(day(25.1))
    scene.stage.set_member(TENANT, "bia", "active")
    await scene.visit(25.5)

    assert scene.sent == [(STEP.STOP_DUE, 2)]


@pytest.mark.asyncio
async def test_a_notice_that_was_never_sent_in_time_opens_a_new_round_with_a_new_date() -> None:
    scene = Scene()
    await scene.reconcile(25)
    await scene.reconcile(28)

    first, second = (stored.intent for stored in scene.stage.intents.values())
    assert (first.effective_at, second.effective_at) == (day(28), day(31))
    scene.relay.run(day(28))
    assert scene.sent == [(STEP.STOP_DUE, 2)]


@pytest.mark.asyncio
async def test_audit_mode_writes_and_records_no_notice(caplog: pytest.LogCaptureFixture) -> None:
    scene = Scene(audit=True)
    with caplog.at_level(logging.INFO, logger="limnopulse.billing"):
        for number in range(10, 60):
            await scene.visit(number)

    assert scene.stage.writes == 0
    assert scene.sent == []
    assert scene.world.account.facts.notice_at is None
    assert scene.world.account.facts.stopped_at is None
    steps = (STEP.TRIAL_ENDING, STEP.RESTRICTED, STEP.STOP_DUE)
    assert all(set(scene.results(step)) == {"audited"} for step in steps)
    lines = [line for line in caplog.messages if line.startswith("billing notice not sent")]
    assert lines[0] == (
        "billing notice not sent in audit mode: "
        f"tenant_id={TENANT} step=trial_ending effective_at={day(14).isoformat()}"
    )
    assert not any("ana" in line.split() or "@" in line for line in lines)


@pytest.mark.asyncio
@pytest.mark.parametrize("facts_are_current", [True, False])
async def test_a_return_to_audit_mode_withdraws_what_was_not_sent(facts_are_current: bool) -> None:
    scene = Scene()
    await scene.reconcile(25)
    audited = AuditedNotices(scene.stage, scene.world.metrics)

    at: datetime = day(25.1)
    accepted = await audited.announce(
        scene.world.account, at, facts_are_current=facts_are_current
    )
    scene.relay.run(day(25.2))

    assert accepted is None
    assert scene.sent == []
    assert scene.results(STEP.STOP_DUE)[:2] == ["written", "cancelled"]


@pytest.mark.asyncio
async def test_a_notice_that_audit_mode_withdrew_does_not_count_later() -> None:
    scene = Scene()
    await scene.visit(25)
    audited = AuditedNotices(scene.stage, scene.world.metrics)
    await audited.announce(scene.world.account, day(25.1), facts_are_current=True)

    await scene.reconcile(25.5)

    assert scene.world.account.facts.notice_at is None
    assert [stored.intent.round for stored in scene.stage.intents.values()] == [1, 2]


@pytest.mark.asyncio
async def test_a_customer_without_a_provider_gets_no_notice_from_stored_facts() -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(live(FAILED))
    await scene.reconcile(31)
    scene.world.source = None
    before = dict(scene.stage.intents)

    for half_day in range(63, 130):
        await scene.reconcile(half_day / 2)

    assert scene.stage.intents == before
    assert scene.world.account.facts.notice_at is None


@pytest.mark.asyncio
async def test_stale_facts_neither_write_nor_record_an_accepted_notice() -> None:
    scene = Scene()
    await scene.visit(25)
    intents, writes = dict(scene.stage.intents), scene.stage.writes
    recorded = list(scene.world.metrics.recorded)

    found = await RelayedNotices(scene.stage, scene.world.metrics).announce(
        scene.world.account, day(25.5), facts_are_current=False
    )

    assert found is None
    assert (scene.stage.intents, scene.stage.writes) == (intents, writes)
    assert scene.world.metrics.recorded == recorded


@pytest.mark.asyncio
async def test_stale_facts_cancel_only_the_open_notice_they_no_longer_announce() -> None:
    scene = Scene()
    await scene.reconcile(25)
    (stored,) = scene.stage.intents.values()
    old = of_another_cause(stored)
    scene.stage.intents[old.intent.outbox_id] = old
    recorded = len(scene.world.metrics.recorded)

    found = await RelayedNotices(scene.stage, scene.world.metrics).announce(
        scene.world.account, day(25.5), facts_are_current=False
    )

    cancelled = old.intent.model_copy(update={"cancelled_at": day(25.5)})
    assert found is None
    assert scene.stage.intents == {
        stored.intent.outbox_id: stored,
        old.intent.outbox_id: StoredIntent(cancelled, expanded=False),
    }
    assert [labels["result"] for _, _, labels in scene.world.metrics.recorded[recorded:]] == [
        "cancelled"
    ]


@pytest.mark.asyncio
async def test_a_plan_assigned_without_a_provider_cancels_the_open_notice() -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(live(FAILED))
    await scene.reconcile(31)
    held = scene.world.account
    assigned = assign_plan(held, "business@1", day(31.5))
    scene.world.store.add_account(assigned.model_copy(update={"version": held.version + 1}))
    scene.world.source = None

    await scene.reconcile(32)
    scene.relay.run(day(32))

    assert scene.sent == []
    assert scene.results(STEP.PAYMENT_FAILED) == ["written", "cancelled"]


class FailingSource:
    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        raise TimeoutError


class OlderSource:
    def __init__(self, scene: Scene) -> None:
        self.scene = scene

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        found = await self.scene.world.provider.retrieve_evidence(provider_customer_id)
        reconciled_at = self.scene.world.account.reconciled_at
        assert reconciled_at is not None
        return found.model_copy(update={"retrieved_at": reconciled_at - timedelta(minutes=1)})


async def the_provider_fails(scene: Scene) -> None:
    scene.world.source = FailingSource()
    with pytest.raises(EvidenceUnavailable):
        await scene.reconcile(31.1)


async def the_evidence_is_too_old(scene: Scene) -> None:
    scene.world.probe.after = lambda: scene.world.advance(minutes=6)
    with pytest.raises(EvidenceExpired):
        await scene.reconcile(31.1)


async def the_evidence_is_superseded(scene: Scene) -> None:
    scene.world.source = OlderSource(scene)
    assert await scene.reconcile(31 + 1 / 1440) is TenantResult.SUPERSEDED


async def the_subscription_is_missing(scene: Scene) -> None:
    scene.world.show()
    assert await scene.reconcile(31.1) is TenantResult.SUBSCRIPTION_MISSING


async def the_snapshot_cannot_be_read(scene: Scene) -> None:
    async def unreadable(*args: object, **options: object) -> None:
        raise ValueError("the stored snapshot does not parse")

    scene.world.store.get_entitlement_snapshot = unreadable  # type: ignore[method-assign]
    with pytest.raises(ValueError, match="does not parse"):
        await scene.reconcile(31.1)


ENDS_WITHOUT_A_NOTICE = (
    the_provider_fails,
    the_evidence_is_too_old,
    the_evidence_is_superseded,
    the_subscription_is_missing,
    the_snapshot_cannot_be_read,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ENDS_WITHOUT_A_NOTICE, ids=lambda item: item.__name__)
@pytest.mark.parametrize("audit", [True, False], ids=["audit", "enforce"])
async def test_an_attempt_that_ends_early_withdraws_only_in_audit_mode(
    end: Callable[[Scene], Awaitable[None]], audit: bool
) -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(live(FAILED))
    await scene.reconcile(31)
    if audit:
        scene.world.notices = AuditedNotices(scene.stage, scene.world.metrics)
    before = dict(scene.stage.intents)

    await end(scene)
    withdrawn = scene.stage.intents != before
    scene.relay.run(scene.world.now + timedelta(minutes=1))

    assert withdrawn is audit
    assert scene.sent == ([] if audit else [(STEP.PAYMENT_FAILED, 1)])


@pytest.mark.asyncio
async def test_an_older_reconciliation_does_not_cancel_the_notice_of_a_newer_debt() -> None:
    scene = Scene(live())
    await scene.visit(2)
    scene.world.show(paid_on(30.5))
    list_intents = scene.stage.list_intents
    arrived, release = asyncio.Event(), asyncio.Event()

    async def held_once(tenant_id: str) -> tuple[StoredIntent, ...]:
        if not arrived.is_set():
            arrived.set()
            await release.wait()
        return await list_intents(tenant_id)

    scene.stage.list_intents = held_once  # type: ignore[method-assign]
    scene.world.at_day(59)
    with scene.versions_followed():
        older = asyncio.create_task(scene.world.reconciler().reconcile_tenant(TENANT))
        await arrived.wait()
        again = invoice(2, failed=True, period_end=90, due=60)
        scene.world.show(subscription(*paid_on(30.5).invoices, again))
        scene.world.at_day(61)
        await scene.world.reconciler().reconcile_tenant(TENANT)
        release.set()
        await older
    scene.relay.run(day(61.1))

    assert [stored.intent.cancelled_at for stored in scene.stage.intents.values()] == [None]
    assert scene.sent == [(STEP.PAYMENT_FAILED, 1)]
