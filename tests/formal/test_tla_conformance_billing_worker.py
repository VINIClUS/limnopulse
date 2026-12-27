import asyncio
import copy
from collections import Counter
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any

import pytest
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis import strategies as st

from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.billing import (
    LAUNCH_PERIODS,
    BillingAccount,
    ProviderEventStatus,
    ProviderEvidence,
    SubscriptionEnd,
)
from limnopulse_core.domain.billing_audit import BillingAuditEvent
from limnopulse_workers.services import billing_reconciler
from limnopulse_workers.services.billing_messages import MessageAction
from tests.formal.test_tla_conformance_billing import (
    ADVANCES,
    CHARGE_STATES,
    PERIOD_CONSTANTS,
    SPEC,
    Differential,
    Held,
)
from tests.formal.test_tla_conformance_credentials import spec_text
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.billing_notice_stages import IssuingNotices
from tests.support.billing_worker_world import (
    BillingWorkerWorld,
    billing_event,
    queue_message,
)
from tests.support.tla_expression import TlaModule

WORKERS = (0, 1)
MAX_STEPS = 400
CONSTANTS = {
    **config_constants(SPEC),
    **{name: str(getattr(LAUNCH_PERIODS, field).days) for field, name in PERIOD_CONSTANTS.items()},
    "PeriodTicks": "10",
}
MODULE = TlaModule(spec_text(SPEC), CONSTANTS)
CRASHES = {"x": 0, "y": 1}
SURPRISES = {
    "t": "wait:1",
    "p": "pay:0",
    "f": "fail:0",
    "s": "start:0",
    "r": "renew:overdue",
    "e": "end:customer",
}


@dataclass(frozen=True)
class Message:
    number: int
    change: int
    body: str


@dataclass(frozen=True)
class Faults:
    received_counts_as_done: bool = False
    no_version_check: bool = False


@dataclass
class Turn:
    operation: str
    ready: asyncio.Future[None]


class Stepped:
    def __init__(self, system: "System", worker: int, target: object) -> None:
        self._system = system
        self._worker = worker
        self._target = target

    def __getattr__(self, name: str) -> Callable[..., Awaitable[Any]]:
        operation = getattr(self._target, name)

        async def call(*args: Any, **options: Any) -> Any:
            await self._system.turn(self._worker, name)
            if name == "save_billing_account":
                return await self._system.save(self._worker, operation, *args, **options)
            result = await operation(*args, **options)
            if name == "retrieve_evidence":
                await self._system.turn(self._worker, "use_evidence")
            if (
                name == "get_event_receipt"
                and self._system.faults.received_counts_as_done
                and result is not None
            ):
                return result.model_copy(
                    update={"status": ProviderEventStatus.PROCESSED, "reconciliation_version": 1}
                )
            return result

        return call


@dataclass
class ModelSource:
    system: "System"
    worker: int

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        return self.system.retrieve(self.worker)


class System:
    def __init__(self, faults: Faults = Faults()) -> None:
        self.faults = faults
        self.differential = Differential(MODULE, CONSTANTS)
        self.model = self.differential.start()
        notices = IssuingNotices()
        self.base = BillingWorkerWorld(notices=notices)
        notices.clock = self.base.clock
        self.reached: Counter[str] = Counter()
        self.queue: list[Message] = []
        self.received: Counter[int] = Counter()
        self.changes = 0
        self.applied = 0
        self.violation: AssertionError | None = None
        self.seen: dict[int, tuple[Held, int]] = {}
        self.valid: set[int] = set()
        self.parked: dict[int, Turn] = {}
        self.tasks: dict[int, asyncio.Task[None]] = {}
        self.views = [self.view(worker) for worker in WORKERS]

    def view(self, worker: int) -> BillingWorkerWorld:
        view = copy.copy(self.base)
        view.store = Stepped(self, worker, self.base.store)
        view.source = Stepped(self, worker, ModelSource(self, worker))
        view.notices = Stepped(self, worker, self.base.notices)
        return view

    async def turn(self, worker: int, operation: str) -> None:
        ready = asyncio.get_running_loop().create_future()
        self.parked[worker] = Turn(operation, ready)
        await ready

    def retrieve(self, worker: int) -> ProviderEvidence:
        held = self.differential.retrieve(self.model).held
        assert held is not None
        self.seen[worker] = (held, self.changes)
        self.valid.add(worker)
        return held.evidence

    async def save(
        self,
        worker: int,
        operation: Callable[..., Awaitable[BillingAccount]],
        account: BillingAccount,
        *args: Any,
        expected_version: int,
        audit: BillingAuditEvent | None,
    ) -> BillingAccount:
        store = self.base.store
        if self.faults.no_version_check:
            expected_version = store.accounts[account.tenant_id].version
            del store.snapshots[account.tenant_id]
        try:
            saved = await operation(account, *args, expected_version=expected_version, audit=audit)
        except ConflictError:
            self.reached["conflict"] += 1
            raise
        try:
            self.committed(worker, saved, audit)
        except AssertionError as violation:
            self.violation = self.violation or violation
        return saved

    def committed(
        self, worker: int, saved: BillingAccount, audit: BillingAuditEvent | None
    ) -> None:
        module, model = self.differential.module, self.model
        if audit is not None and audit.action == "billing.notice_recorded":
            assert module.value("NoticeDue", model.account, model.now), "early notice"
            account = {**model.account, "noticeAt": model.now}
            self.reached["notice"] += 1
        else:
            held, change = self.seen[worker]
            assert worker in self.valid, "lost version"
            assert held.observed == model.now, "old evidence"
            folded = module.value("Pass", model.account, held.provider, held.observed, model.now)
            assert isinstance(folded, dict)
            account = folded
            self.applied = max(self.applied, change)
            if account["stoppedAt"] != model.account["stoppedAt"]:
                self.reached[f"stop {account['stopKind']}"] += 1
        self.valid.clear()
        self.model = replace(model, account=account, billing=saved)
        self.differential.compare(self.model, ["the write differs from the spec"])

    def change(self, event: str) -> None:
        kind, _, argument = event.partition(":")
        if kind == "wait":
            for _ in range(int(argument)):
                self.model = self.differential.apply(self.model, "tick")
            self.base.advance(days=int(argument))
            self.time_out_the_saves()
            return
        changed = self.differential.apply(self.model, event)
        if changed is self.model:
            return
        self.model = changed
        self.changes += 1
        body = billing_event(self.changes, created=self.base.now).to_json()
        self.queue.append(Message(self.changes, self.changes, body))

    def time_out_the_saves(self) -> None:
        for turn in self.parked.values():
            if turn.operation == "use_evidence":
                self.reached["evidence expired"] += 1
            if turn.operation == "save_billing_account" and not turn.ready.done():
                turn.ready.set_exception(TimeoutError())
                self.reached["save timeout"] += 1

    async def consume(self, worker: int, message: Message) -> None:
        self.received[message.number] += 1
        received = self.received[message.number]
        decision = (
            await self.views[worker]
            .processor()
            .process(queue_message(message.body, receive_count=received, number=message.number))
        )
        if decision.action is not MessageAction.DELETE:
            self.reached["retry"] += 1
            return
        await self.turn(worker, "delete")
        assert self.applied >= message.change, "event deleted before its change was applied"
        if message in self.queue:
            self.queue.remove(message)
        receipt = self.base.store.receipts[(BILLING_PROVIDER_KEY, f"evt_{message.number}")]
        assert receipt.status is ProviderEventStatus.PROCESSED, "event deleted before its receipt"
        if received > 1:
            self.reached["redelivered"] += 1

    async def sweep(self, worker: int) -> None:
        await self.views[worker].billing_pass().run()

    def work(self, worker: int, job: str) -> Coroutine[Any, Any, None] | None:
        if job == "pass":
            return self.sweep(worker)
        if not self.queue:
            return None
        return self.consume(worker, self.queue[int(job) % len(self.queue)])

    async def begin(self, worker: int, job: str) -> None:
        work = self.work(worker, job)
        if work is not None:
            self.tasks[worker] = asyncio.create_task(work)
            await self.settle(worker)

    async def settle(self, worker: int) -> None:
        task = self.tasks[worker]
        for _ in range(MAX_STEPS):
            if self.violation is not None:
                raise self.violation
            if task.done():
                del self.tasks[worker]
                self.parked.pop(worker, None)
                await task
                return
            turn = self.parked.get(worker)
            if turn is not None and not turn.ready.done():
                return
            await asyncio.sleep(0)
        raise AssertionError("the worker neither waits nor ends")

    async def step(self, worker: int) -> None:
        if worker not in self.tasks:
            return
        self.parked.pop(worker).ready.set_result(None)
        await self.settle(worker)

    async def crash(self, worker: int) -> None:
        task = self.tasks.pop(worker, None)
        if task is None:
            return
        self.reached[f"crash before {self.parked.pop(worker).operation}"] += 1
        self.valid.discard(worker)
        task.cancel()
        await asyncio.wait([task])
        assert task.cancelled()

    async def finish(self) -> None:
        for _ in range(MAX_STEPS):
            if not self.tasks:
                return
            for worker in WORKERS:
                await self.step(worker)
        raise AssertionError("the workers do not end")

    async def race(self, first: str, second: str, schedule: str) -> None:
        await self.begin(0, first)
        await self.begin(1, second)
        for letter in schedule:
            if letter in CRASHES:
                await self.crash(CRASHES[letter])
            elif letter in SURPRISES:
                self.change(SURPRISES[letter])
                for worker in tuple(self.tasks):
                    await self.settle(worker)
            else:
                await self.step(int(letter))
        await self.finish()

    async def apply(self, event: str) -> None:
        kind, _, argument = event.partition(":")
        if kind == "pass":
            await self.begin(0, "pass")
            await self.finish()
        elif kind == "event":
            await self.begin(0, argument)
            await self.finish()
        elif kind == "lose":
            if self.queue:
                self.queue.pop(int(argument) % len(self.queue))
                self.reached["lost"] += 1
        elif kind == "crash":
            job, _, steps = argument.partition(":")
            await self.begin(0, job)
            for _ in range(int(steps)):
                await self.step(0)
            await self.crash(0)
        elif kind == "race":
            await self.race(*argument.split(":"))
        else:
            self.change(event)

    async def run(self, history: tuple[str, ...]) -> None:
        for event in history:
            await self.apply(event)
        await self.recover()

    async def recover(self) -> None:
        await self.apply("pass")
        assert self.applied == self.changes, "the pass left a change of the provider"
        module, model = self.differential.module, self.model
        if module.value("Covered", model.account, model.provider):
            assert module.value("Status", model.account, model.now) == "active"
        while self.queue:
            before = len(self.queue)
            await self.apply("event:0")
            assert len(self.queue) == before - 1
        assert self.model.billing == self.base.account


OWING = ("confirm", "event:0", "wait:10", "renew:overdue")
SUSPENDED = (*OWING, "pass", "wait:18", "pass", "wait:3", "pass")
PREFIXES: tuple[tuple[str, ...], ...] = (
    (),
    ("confirm",),
    OWING,
    (*OWING, "pass", "wait:18"),
    (*OWING, "pass", "wait:18", "pass", "wait:3"),
    SUSPENDED,
    (*OWING, "pass", "end:customer", "wait:7"),
    ("confirm", "pass", "end:customer", "wait:10"),
    ("wait:14", "wait:7", "wait:4"),
)
JOBS = st.sampled_from(["pass", "0", "1", "2"])
MIXED = st.lists(
    st.sampled_from([*("0", "1", "01", "000", "111", "00000", "11111") * 2, *CRASHES, *SURPRISES]),
    min_size=2,
    max_size=10,
).map("".join)
DELAYED = st.builds(lambda steps, rest: "0" * steps + "t" + rest, st.integers(2, 8), MIXED)
SCHEDULES = MIXED | DELAYED
RACES = st.builds("race:{}:{}:{}".format, JOBS, JOBS, SCHEDULES)
CRASHED = st.builds("crash:{}:{}".format, JOBS, st.integers(0, 12))
PLAIN = st.sampled_from(
    [
        *("wait:1", "wait:3", "wait:7", "wait:7"),
        *("pass", "event:0", "event:1", "event:2", "lose:0", "lose:1"),
        "confirm",
        *(f"{kind}:{state}" for kind in ("renew", "second") for state in CHARGE_STATES),
        *(f"{kind}:{index}" for kind in (*ADVANCES, "pay", "void") for index in (0, 1)),
        *(f"end:{reason.value}" for reason in SubscriptionEnd),
    ]
)
HISTORIES = st.tuples(
    st.sampled_from(PREFIXES), st.lists(PLAIN | PLAIN | RACES | CRASHED, max_size=12)
).map(lambda parts: (*parts[0], *parts[1]))


def run(history: tuple[str, ...], faults: Faults = Faults()) -> System:
    system = System(faults)
    asyncio.run(system.run(history))
    return system


def explore(examples: int, faults: Faults = Faults()) -> Counter[str]:
    reached: Counter[str] = Counter()

    @settings(
        max_examples=examples,
        deadline=None,
        database=None,
        derandomize=True,
        report_multiple_bugs=False,
        phases=[Phase.generate],
        suppress_health_check=list(HealthCheck),
    )
    @given(HISTORIES)
    def check(history: tuple[str, ...]) -> None:
        reached.update(run(history, faults).reached)

    check()
    return reached


def test_every_write_of_the_worker_is_a_step_of_the_spec() -> None:
    reached = explore(1000)

    floors = {
        "conflict": 50,
        "lost": 50,
        "redelivered": 20,
        "notice": 50,
        "save timeout": 20,
        "evidence expired": 20,
        "stop suspended": 50,
        "stop canceled": 20,
        "crash before save_billing_account": 10,
        "crash before settle_event_receipt": 5,
    }
    for situation, floor in floors.items():
        assert reached[situation] >= floor, reached


CRASH_SCENES = {
    "a first payment": (("confirm",), None),
    "a debt": (OWING, None),
    "a notice": ((*OWING, "pass", "wait:18"), "notice"),
    "a stop": ((*OWING, "pass", "wait:18", "pass", "wait:3"), "stop suspended"),
    "a payment after the stop": ((*SUSPENDED, "pay:0"), None),
}


@pytest.mark.parametrize("scene", CRASH_SCENES)
@pytest.mark.parametrize("job", ["pass", "0"])
def test_a_crash_before_every_step_is_repaired(scene: str, job: str) -> None:
    history, situation = CRASH_SCENES[scene]
    expected = run(history)
    crashed: set[str] = set()
    for steps in range(MAX_STEPS):
        system = run((*history, f"crash:{job}:{steps}"))
        assert system.base.account.facts == expected.base.account.facts, steps
        if situation is not None:
            assert system.reached[situation] == expected.reached[situation]
        points = {name for name in system.reached if name.startswith("crash")}
        if not points:
            break
        crashed |= points
    else:
        raise AssertionError("the worker never ends")

    steps_of_both = {"get_billing_account", "retrieve_evidence", "save_billing_account"}
    own = {"record_event_receipt", "settle_event_receipt", "delete"} if job == "0" else set()
    assert {f"crash before {name}" for name in steps_of_both | own} <= crashed


def test_two_workers_on_one_event_apply_it_once() -> None:
    system = run((*OWING, "race:0:0:" + "01" * 12))

    assert system.reached["conflict"] >= 1
    assert system.base.account.facts.unpaid_at == system.base.now


def test_an_event_that_arrives_late_does_not_bring_back_an_older_state() -> None:
    system = run((*OWING, "pay:0", "event:1", "event:0"))

    assert system.base.account.facts.unpaid_at is None


@pytest.mark.parametrize(
    ("faults", "reason"),
    [
        (Faults(received_counts_as_done=True), "event deleted before"),
        (Faults(no_version_check=True), "lost version"),
    ],
)
def test_a_planted_fault_of_the_worker_is_noticed(faults: Faults, reason: str) -> None:
    with pytest.raises(AssertionError, match=reason):
        explore(1000, faults)


def test_old_evidence_that_is_written_is_noticed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(billing_reconciler, "EVIDENCE_MAX_AGE", timedelta(days=90))

    with pytest.raises(AssertionError, match="old evidence"):
        explore(1000)


async def _step_to(system: System, worker: int, operation: str) -> None:
    for _ in range(MAX_STEPS):
        if system.parked[worker].operation == operation:
            return
        await system.step(worker)
    raise AssertionError(f"the worker never reaches {operation}")


async def _conflict_with_a_pass(system: System) -> None:
    for event in (*OWING, "event:0"):
        await system.apply(event)
    system.queue.clear()
    await system.begin(0, "pass")
    await _step_to(system, 0, "use_evidence")
    system.change("pay:0")
    await system.begin(1, str(len(system.queue) - 1))
    await _step_to(system, 1, "use_evidence")
    await _step_to(system, 0, "save_billing_account")
    await system.step(0)
    await system.finish()
    await system.recover()


def test_a_conflicting_consumer_keeps_its_event() -> None:
    system = System()

    asyncio.run(_conflict_with_a_pass(system))

    assert system.reached["conflict"] >= 1
    assert system.base.account.facts.unpaid_at is None
