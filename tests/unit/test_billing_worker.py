import asyncio
import json
import logging
import os
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import boto3
import pytest
from pydantic import ValidationError

from limnopulse_core.core.errors import WorkQueueError
from limnopulse_core.domain.billing import InvoiceState, ProviderEvidence
from limnopulse_core.domain.work_queue import WorkQueueMessage
from limnopulse_core.repositories.billing import TenantPage
from limnopulse_workers import billing as entrypoint
from limnopulse_workers import billing_liveness
from limnopulse_workers.aws_iot_provisioning_liveness import EXIT_UNHEALTHY, LivenessStamp
from limnopulse_workers.billing_loop import BillingLoopConfig, BillingWorkerLoop, EventLane
from limnopulse_workers.billing_metrics import BILLING_METRICS, StructuredLogBillingMetrics
from limnopulse_workers.services.billing_messages import (
    BillingEventProcessor,
    MessageDecision,
    RetrySchedule,
    delete,
    park,
)
from limnopulse_workers.services.billing_outcomes import EventCategory, PassResult
from limnopulse_workers.services.billing_pass import BillingPass
from limnopulse_workers.services.billing_reconciler import (
    EVIDENCE_MAX_AGE,
    EVIDENCE_TIMEOUT_SECONDS,
    SAVE_ALLOWANCE,
    SAVE_TIMEOUT_SECONDS,
)
from limnopulse_workers.settings import WorkerSettings
from tests.support.billing_notice_stages import InMemoryNoticeOutbox
from tests.support.billing_strategies import (
    DAY_ZERO,
    TENANT,
    invoice,
    subscription,
    trial_account,
)
from tests.support.billing_worker_world import BillingWorkerWorld, billing_event, queue_message
from tests.support.stripe_world import StripeWorld

ROOT = Path(__file__).resolve().parents[2]
RETRY = RetrySchedule(base=30, cap=900, random=lambda: 1.0)
BILLING_FIELDS = {
    "dynamodb_audit_table",
    "stripe_secret_key",
    "stripe_mode",
    "billing_price_catalog",
    "billing_metrics_namespace",
    "billing_max_messages",
    "billing_wait_seconds",
    "billing_visibility_seconds",
    "billing_processing_deadline_seconds",
    "billing_retry_base_seconds",
    "billing_retry_cap_seconds",
    "billing_drain_seconds",
    "billing_pass_interval_seconds",
    "billing_pass_budget_seconds",
    "billing_tenant_deadline_seconds",
}


class Queue:
    def __init__(self, *bodies: str, max_receives: int = 8) -> None:
        self.waiting = [(f"m-{number}", body) for number, body in enumerate(bodies)]
        self.counts: dict[str, int] = {}
        self.max_receives = max_receives
        self.dead: list[str] = []
        self.deleted: list[str] = []
        self.hidden: list[tuple[str, int]] = []
        self.heartbeats = 0
        self.failures: list[Exception] = []

    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[WorkQueueMessage]:
        await asyncio.sleep(0)
        if self.failures:
            raise self.failures.pop()
        batch = []
        for name, body in self.waiting[:max_messages]:
            self.counts[name] = self.counts.get(name, 0) + 1
            if self.counts[name] > self.max_receives:
                self.waiting.remove((name, body))
                self.dead.append(body)
                continue
            batch.append(
                WorkQueueMessage(
                    message_id=name,
                    receipt_handle=name,
                    body=body,
                    receive_count=self.counts[name],
                    sent_at=DAY_ZERO,
                )
            )
        return batch

    async def delete(self, message: WorkQueueMessage) -> None:
        self.waiting.remove((message.message_id, message.body))
        self.deleted.append(message.body)

    async def change_visibility(self, message: WorkQueueMessage, seconds: int) -> None:
        self.hidden.append((message.body, seconds))

    async def heartbeat(self, message: WorkQueueMessage, seconds: int) -> None:
        self.heartbeats += 1


class Scripted:
    def __init__(self, decide: Callable[[WorkQueueMessage], Awaitable[MessageDecision]]) -> None:
        self.retry = RETRY
        self.process = decide
        self.abandoned = 0

    def abandon(self, receive_count: int) -> MessageDecision:
        self.abandoned += 1
        return self.retry.retry(EventCategory.UNEXPECTED, receive_count)


async def processed(_: WorkQueueMessage) -> MessageDecision:
    return delete(EventCategory.PROCESSED)


async def completed() -> PassResult:
    return PassResult.COMPLETED


def config(**overrides: Any) -> BillingLoopConfig:
    return BillingLoopConfig(**{"wait_seconds": 0, "drain_seconds": 0.05, **overrides})


def loop(
    queue: Queue | None = None,
    decide: Callable[[WorkQueueMessage], Awaitable[MessageDecision]] = processed,
    run_pass: Callable[[], Awaitable[PassResult]] = completed,
    **options: Any,
) -> BillingWorkerLoop:
    settings = options.pop("config", config())
    return BillingWorkerLoop(
        lane=None if queue is None else EventLane(queue, Scripted(decide)),
        run_pass=run_pass,
        config=settings,
        idle_wait_seconds=0.001,
        **options,
    )


async def run_until(worker: BillingWorkerLoop, done: Callable[[], bool]) -> None:
    stop = asyncio.Event()
    task = asyncio.ensure_future(worker.run(stop))
    deadline = time.monotonic() + 5
    while not done() and not task.done() and time.monotonic() < deadline:
        await asyncio.sleep(0.001)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert done()


@pytest.mark.asyncio
async def test_each_message_of_a_batch_is_settled_on_its_own() -> None:
    queue = Queue("good", "poison", "raises", "slow")

    async def decide(message: WorkQueueMessage) -> MessageDecision:
        if message.body == "raises":
            raise RuntimeError("boom")
        if message.body == "slow":
            await asyncio.sleep(10)
        if message.body == "poison":
            return park(EventCategory.INVALID)
        return delete(EventCategory.PROCESSED)

    worker = loop(queue, decide, config=config(processing_deadline_seconds=0.02))
    await run_until(worker, lambda: len(queue.hidden) >= 3)

    assert queue.deleted == ["good"]
    assert sorted(queue.hidden[:3]) == [("poison", 60), ("raises", 30), ("slow", 30)]


@pytest.mark.asyncio
async def test_a_poison_message_reaches_the_dead_letter_queue() -> None:
    queue = Queue("not json")
    processor = BillingWorkerWorld().processor()
    worker = loop(queue, processor.process)

    await run_until(worker, lambda: queue.dead == ["not json"])

    assert queue.hidden == [("not json", 60)] * 8


@pytest.mark.asyncio
async def test_a_failed_receive_or_delete_does_not_end_the_loop() -> None:
    queue = Queue("again")
    queue.failures = [WorkQueueError("receive failed", retryable=True)]
    remove, failures = queue.delete, [WorkQueueError("delete failed", retryable=False)]

    async def fail_once(message: WorkQueueMessage) -> None:
        if failures:
            raise failures.pop()
        await remove(message)

    queue.delete = fail_once  # type: ignore[method-assign]
    worker = loop(queue)

    await run_until(worker, lambda: queue.deleted == ["again"])

    assert worker.final_action_failures == 1


@pytest.mark.asyncio
async def test_messages_received_during_a_stop_are_released() -> None:
    queue, stop = Queue("late"), asyncio.Event()
    receive = queue.receive

    async def stop_then_receive(**options: int) -> list[WorkQueueMessage]:
        stop.set()
        await asyncio.sleep(0)
        return await receive(**options)

    queue.receive = stop_then_receive  # type: ignore[method-assign, assignment]

    await asyncio.wait_for(loop(queue).run(stop), 5)

    assert (queue.hidden, queue.deleted) == ([("late", 0)], [])


@pytest.mark.asyncio
async def test_a_stop_cuts_a_pass_and_drains_a_message() -> None:
    entered = asyncio.Event()

    async def endless() -> PassResult:
        entered.set()
        await asyncio.sleep(60)
        return PassResult.COMPLETED

    stop = asyncio.Event()
    running = asyncio.ensure_future(loop(run_pass=endless).run(stop))
    await entered.wait()
    stop.set()
    await asyncio.wait_for(running, 1)

    queue, started = Queue("stuck"), asyncio.Event()

    async def stuck(_: WorkQueueMessage) -> MessageDecision:
        started.set()
        await asyncio.sleep(60)
        raise AssertionError("unreachable")

    stop = asyncio.Event()
    running = asyncio.ensure_future(loop(queue, stuck).run(stop))
    await started.wait()
    stop.set()
    await asyncio.wait_for(running, 1)
    assert (queue.deleted, queue.hidden) == ([], [])


@pytest.mark.asyncio
async def test_a_long_message_keeps_its_visibility() -> None:
    queue = Queue("long")

    async def decide(_: WorkQueueMessage) -> MessageDecision:
        await asyncio.sleep(0.6)
        return delete(EventCategory.PROCESSED)

    await run_until(
        loop(queue, decide, config=config(visibility_seconds=1)), lambda: queue.deleted == ["long"]
    )

    assert queue.heartbeats == 1


@pytest.mark.asyncio
async def test_a_partial_pass_continues_at_once_and_a_complete_one_waits() -> None:
    clock, runs, marks = [0.0], [], []

    def tick() -> float:
        clock[0] += 1.0
        return clock[0]

    async def run_pass() -> PassResult:
        runs.append(clock[0])
        if len(runs) == 3:
            raise RuntimeError("the store is gone")
        return PassResult.PARTIAL if len(runs) == 1 else PassResult.COMPLETED

    worker = loop(
        run_pass=run_pass,
        monotonic=tick,
        liveness=lambda: marks.append(1),
        config=config(pass_interval_seconds=50.0),
    )
    await run_until(worker, lambda: len(runs) >= 4)

    assert runs[1] - runs[0] < 5
    assert runs[2] - runs[1] >= 50
    assert runs[3] - runs[2] >= 50
    assert len(marks) > len(runs)


@pytest.mark.parametrize(
    "overrides",
    [
        {"max_messages": 0},
        {"wait_seconds": 21},
        {"visibility_seconds": 0},
        {"drain_seconds": 0},
        {"pass_interval_seconds": 0},
        {"catch_up_seconds": 0},
    ],
)
def test_a_wrong_loop_configuration_is_refused(overrides: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        config(**overrides)


def settings(**overrides: Any) -> entrypoint.BillingWorkerSettings:
    return entrypoint.BillingWorkerSettings(_env_file=None, **overrides)


def client(service: str, **_: Any) -> Any:
    return boto3.client(
        service, region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y"
    )


def test_only_the_billing_settings_name_the_provider_and_the_audit_table() -> None:
    added = set(entrypoint.BillingWorkerSettings.model_fields) - set(WorkerSettings.model_fields)

    assert added == BILLING_FIELDS


@pytest.mark.parametrize(
    ("queue_url", "with_provider", "consumes"),
    [
        ("", False, False),
        ("http://sqs/q", False, False),
        ("", True, False),
        ("http://q", True, True),
    ],
)
def test_events_are_consumed_only_with_a_queue_and_a_provider(
    queue_url: str, with_provider: bool, consumes: bool
) -> None:
    requested: list[str] = []

    def factory(service: str, **options: Any) -> Any:
        requested.append(service)
        return client(service, **options)

    worker = entrypoint.build_worker(
        settings(billing_events_queue_url=queue_url),
        provider=BillingWorkerWorld().provider if with_provider else None,
        client_factory=factory,
    )

    assert (worker.lane is not None) is consumes
    assert requested == (["dynamodb", "sqs"] if consumes else ["dynamodb"])


def test_the_stall_threshold_covers_a_turn_and_a_tenant() -> None:
    current = settings()
    threshold = entrypoint.stall_after_seconds(current)

    assert threshold > current.billing_wait_seconds + current.billing_processing_deadline_seconds
    assert threshold > 6 * current.billing_tenant_deadline_seconds


@pytest.fixture
def isolated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> pytest.MonkeyPatch:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(billing_liveness, "liveness_path", lambda: tmp_path / "stamp")
    for name in entrypoint.BillingWorkerSettings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)
    return monkeypatch


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("value", "writes"), [(None, 0), ("", 0), ("  ", 0), ("audit", 0), ("enforce", 1)]
)
async def test_only_enforce_writes_a_billing_notice(
    value: str | None, writes: int, isolated: pytest.MonkeyPatch
) -> None:
    if value is not None:
        isolated.setenv("BILLING_ENFORCEMENT", value)
    world = BillingWorkerWorld(account=trial_account(customer=None))
    outbox = InMemoryNoticeOutbox()
    outbox.set_member(TENANT, "ana", "active")
    isolated.setattr(entrypoint, "DynamoBillingRepository", lambda *_, **__: world.store)
    isolated.setattr(entrypoint, "DynamoBillingNoticeOutbox", lambda *_, **__: outbox)
    worker = entrypoint.build_worker(
        settings(), provider=None, client_factory=client, clock=world.clock
    )
    world.at_day(12)
    outbox.set_account_version(TENANT, world.account.version)

    assert await worker._run_pass() is PassResult.COMPLETED
    assert outbox.writes == writes


def test_main_refuses_unknown_arguments_and_invalid_settings(
    isolated: pytest.MonkeyPatch,
) -> None:
    assert entrypoint.main(["--now"]) == entrypoint.EXIT_CONFIG
    isolated.setenv("BILLING_RETRY_BASE_SECONDS", "900")
    isolated.setenv("BILLING_RETRY_CAP_SECONDS", "10")
    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG


def test_the_refusal_to_start_names_the_invalid_setting_and_not_its_value(
    isolated: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    isolated.setenv("BILLING_ENFORCEMENT", "Zq9-never-echoed")

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG

    assert "1 invalid settings: BILLING_ENFORCEMENT" in caplog.text
    assert "Zq9-never-echoed" not in caplog.text


def test_main_refuses_production_without_its_own_credentials(
    isolated: pytest.MonkeyPatch,
) -> None:
    isolated.setenv("APP_ENV", "prod")
    isolated.setenv("ENVIRONMENT_NAME", "cloud")
    isolated.delenv("AWS_ACCESS_KEY_ID", raising=False)

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG


def test_the_worker_starts_and_stays_healthy_without_any_configuration(
    isolated: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    built: list[BillingWorkerLoop] = []
    build = entrypoint.build_worker

    def build_and_stop(*args: Any, **options: Any) -> BillingWorkerLoop:
        worker = build(*args, **options, client_factory=client)
        built.append(worker)

        async def one_pass() -> PassResult:
            assert billing_liveness.healthcheck(tmp_path / "stamp") == 0
            asyncio.get_running_loop().call_soon(signal_stop)
            return PassResult.COMPLETED

        worker._run_pass = one_pass
        return worker

    def signal_stop() -> None:
        os.kill(os.getpid(), signal.SIGTERM)

    isolated.setattr(entrypoint, "build_worker", build_and_stop)

    assert entrypoint.main([]) == entrypoint.EXIT_STOPPED
    assert built[0].lane is None


def test_the_healthcheck_reads_the_stamp_of_the_billing_worker(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "stamp"
    assert billing_liveness.healthcheck(path) == EXIT_UNHEALTHY
    assert "billing worker unhealthy: no liveness stamp" in capsys.readouterr().out
    LivenessStamp(path, stall_after_seconds=60).mark()

    assert billing_liveness.healthcheck(path) == 0
    assert billing_liveness.LIVENESS_FILE_NAME == "limnopulse-billing.liveness"


def test_the_healthcheck_runs_without_the_imports_of_the_worker(tmp_path: Path) -> None:
    probe = (
        "import sys, runpy, tempfile;"
        f"tempfile.tempdir = {str(tmp_path)!r};"
        "sys.argv = ['x', 'healthcheck'];"
        "\ntry:\n    runpy.run_module('limnopulse_workers.billing', run_name='__main__')"
        "\nexcept SystemExit as stop:\n    print(stop.code, 'boto3' in sys.modules)"
    )
    found = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, cwd=ROOT, check=True
    )

    assert found.stdout.splitlines()[-1] == f"{EXIT_UNHEALTHY} False"


def test_a_metric_outside_the_closed_table_is_refused() -> None:
    metrics = StructuredLogBillingMetrics()
    for name, labels in BILLING_METRICS.items():
        metrics.record(name, 1, **{label: min(values) for label, values in labels.items()})

    with pytest.raises(KeyError):
        metrics.record("billing_tenants_total")
    with pytest.raises(ValueError):
        metrics.record("billing_events_total")
    with pytest.raises(ValueError):
        metrics.record("billing_events_total", category="tenant-1")


@pytest.mark.asyncio
async def test_the_loop_settles_an_event_and_runs_the_pass() -> None:
    paid = subscription(invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1))
    world = BillingWorkerWorld(paid)
    world.at_day(2)
    queue = Queue(billing_event().to_json(), billing_event().to_json())
    worker = loop(queue, world.processor().process, world.billing_pass().run)

    await run_until(worker, lambda: len(queue.deleted) == 2)

    assert world.account.plan_version_id == "farm@1"
    assert world.metrics.labelled("billing_passes_total", "result") == ["completed"]
    assert len(world.store.audits) == 1 + 5


def test_a_save_and_its_repeats_end_within_the_allowance_of_the_evidence() -> None:
    configs: list[Any] = []

    def factory(service: str, **options: Any) -> object:
        configs.append(options["config"])
        return object()

    entrypoint.build_worker(
        entrypoint.BillingWorkerSettings(), provider=None, client_factory=factory
    )
    (config,) = configs
    attempts = config.retries["total_max_attempts"]
    longest_backoff = sum(2**number for number in range(attempts - 1))
    call = attempts * (config.connect_timeout + config.read_timeout) + longest_backoff

    assert timedelta(seconds=SAVE_TIMEOUT_SECONDS + call) <= SAVE_ALLOWANCE


@pytest.mark.parametrize(
    ("app_env", "mode", "livemode"), [("local", "test", False), ("prod", "live", True)]
)
def test_a_complete_configuration_turns_the_provider_and_the_events_on(
    app_env: str,
    mode: str,
    livemode: bool,
    isolated: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    price = {
        "price_id": "price_1",
        "plan_version_id": "farm@1",
        "interval": "month",
        "currency": "BRL",
    }
    isolated.setenv("BILLING_EVENTS_QUEUE_URL", "http://sqs.example.test/q")
    isolated.setenv("APP_ENV", app_env)
    isolated.setenv("ENVIRONMENT_NAME", "cloud")
    isolated.setenv("AWS_ACCESS_KEY_ID", "local")
    isolated.setenv("AWS_SECRET_ACCESS_KEY", "local")
    isolated.setenv("STRIPE_MODE", mode)
    isolated.setenv("STRIPE_SECRET_KEY", f"sk_{mode}_worker")
    isolated.setenv("BILLING_PRICE_CATALOG", json.dumps([price]))
    seen: list[tuple[bool, bool]] = []
    build = entrypoint.build_worker

    def build_and_stop(*args: Any, **options: Any) -> BillingWorkerLoop:
        worker = build(*args, **options, client_factory=client)
        seen.append((worker.lane is not None, options["livemode"]))

        async def one_pass() -> PassResult:
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.sleep(0.1)
            return PassResult.COMPLETED

        worker._run_pass = one_pass  # type: ignore[method-assign]
        return worker

    isolated.setattr(entrypoint, "build_worker", build_and_stop)
    caplog.set_level(logging.INFO, logger="limnopulse.billing")

    assert entrypoint.main([]) == entrypoint.EXIT_STOPPED
    assert seen == [(True, livemode)]
    assert "provider=on events=on" in caplog.text
    assert f"sk_{mode}_worker" not in caplog.text


@pytest.mark.asyncio
async def test_a_stop_lets_a_short_message_finish() -> None:
    queue, started, stop = Queue("short"), asyncio.Event(), asyncio.Event()

    async def short(_: WorkQueueMessage) -> MessageDecision:
        started.set()
        await asyncio.sleep(0.05)
        return delete(EventCategory.PROCESSED)

    running = asyncio.ensure_future(loop(queue, short, config=config(drain_seconds=2.0)).run(stop))
    await started.wait()
    stop.set()
    await asyncio.wait_for(running, 3)

    assert queue.deleted == ["short"]


@pytest.mark.parametrize(("event_seconds", "handled"), [(0.0, 12), (25.0, 3)])
@pytest.mark.asyncio
async def test_a_partial_pass_lets_the_events_catch_up(event_seconds: float, handled: int) -> None:
    clock, before_each_pass = [0.0], []
    queue = Queue(*(f"event-{number}" for number in range(12)))

    async def slice_of_a_pass() -> PassResult:
        before_each_pass.append(len(queue.deleted))
        clock[0] += 300.0
        return PassResult.PARTIAL

    async def event(_: WorkQueueMessage) -> MessageDecision:
        clock[0] += event_seconds
        return delete(EventCategory.PROCESSED)

    worker = loop(
        queue,
        event,
        run_pass=slice_of_a_pass,
        monotonic=lambda: clock[0],
        config=config(max_messages=1),
    )
    await run_until(worker, lambda: len(before_each_pass) >= 3)

    assert before_each_pass[:2] == [0, handled]


@pytest.mark.asyncio
async def test_an_event_that_hits_the_deadline_is_counted() -> None:
    world = BillingWorkerWorld()

    class Hanging:
        async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
            await asyncio.sleep(60)
            raise AssertionError("unreachable")

    world.source = Hanging()
    queue = Queue(billing_event().to_json())
    worker = BillingWorkerLoop(
        lane=EventLane(queue, world.processor()),
        run_pass=completed,
        config=config(processing_deadline_seconds=0.05, drain_seconds=2.0),
    )

    await run_until(worker, lambda: len(queue.hidden) >= 1)

    counted = world.metrics.labelled("billing_events_total", "category")
    retried = [seconds for _, seconds in queue.hidden if seconds > 0]
    assert retried
    assert counted == ["unexpected"] * len(retried)


@pytest.mark.asyncio
async def test_an_event_that_keeps_hitting_the_deadline_backs_off() -> None:
    world = BillingWorkerWorld()

    class Hanging:
        async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
            await asyncio.sleep(60)
            raise AssertionError("unreachable")

    world.source = Hanging()
    queue = Queue(billing_event().to_json())
    queue.counts["m-0"] = 2
    worker = BillingWorkerLoop(
        lane=EventLane(queue, world.processor()),
        run_pass=completed,
        config=config(processing_deadline_seconds=0.05, drain_seconds=2.0),
    )

    await run_until(worker, lambda: len(queue.hidden) >= 1)

    assert queue.hidden[0][1] == 120


@pytest.mark.parametrize(
    "name", ["billing_processing_deadline_seconds", "billing_tenant_deadline_seconds"]
)
def test_a_deadline_ends_before_its_evidence_is_too_old(name: str) -> None:
    longest = int((EVIDENCE_MAX_AGE - SAVE_ALLOWANCE).total_seconds())

    assert getattr(settings(**{name: longest}), name) == 240
    with pytest.raises(ValidationError):
        settings(**{name: longest + 1})


@pytest.mark.parametrize(
    "name", ["billing_processing_deadline_seconds", "billing_tenant_deadline_seconds"]
)
def test_a_deadline_leaves_room_for_a_retrieval_that_times_out(name: str) -> None:
    assert getattr(settings(**{name: 75}), name) == 75
    with pytest.raises(ValidationError):
        settings(**{name: 74})
    with pytest.raises(ValidationError):
        settings(**{name: int(EVIDENCE_TIMEOUT_SECONDS)})


@pytest.mark.asyncio
async def test_the_default_pass_stays_within_the_read_allocation_of_the_provider() -> None:
    world = StripeWorld()
    customer = await world.provider.create_customer("tenant-1", idempotency_key="customer")
    await world.seed_paid_subscription(customer)
    world.stub.calls.clear()
    await world.provider.retrieve_evidence(customer)
    reads = [
        call
        for call in world.stub.calls
        if call.method == "get" and not call.path.endswith("/lines")
    ]
    interval = settings().billing_pass_interval_seconds

    assert interval == BillingLoopConfig().pass_interval_seconds == 43_200
    assert len(reads) * timedelta(days=30) / timedelta(seconds=interval) <= 500


@pytest.mark.asyncio
async def test_the_event_lane_is_composed_from_the_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = BillingWorkerWorld()
    monkeypatch.setattr(entrypoint, "DynamoBillingRepository", lambda *_, **__: world.store)
    built: dict[str, Any] = {}
    real_pass = BillingPass

    def recording_pass(**options: Any) -> Any:
        built.update(options)
        return real_pass(**options)

    monkeypatch.setattr("limnopulse_workers.billing.BillingPass", recording_pass)
    worker = entrypoint.build_worker(
        settings(
            billing_events_queue_url="http://q",
            billing_retry_base_seconds=7,
            billing_retry_cap_seconds=70,
            billing_visibility_seconds=150,
            billing_processing_deadline_seconds=100,
            billing_drain_seconds=20,
            billing_pass_interval_seconds=600,
            billing_pass_budget_seconds=200,
            billing_tenant_deadline_seconds=80,
        ),
        provider=world.provider,
        client_factory=client,
        clock=world.clock,
    )
    world.at_day(15)

    assert worker.lane is not None
    assert isinstance(worker.lane.processor, BillingEventProcessor)
    retry = worker.lane.processor.retry
    assert (retry.base, retry.cap) == (7, 70)
    assert worker.config.visibility_seconds == 150
    assert worker.config.processing_deadline_seconds == 100
    assert worker.config.drain_seconds == 20
    assert worker.config.pass_interval_seconds == 600
    assert (built["budget_seconds"], built["tenant_deadline_seconds"]) == (200, 80)
    await worker.lane.processor.process(queue_message(billing_event().to_json()))
    (audit,) = world.store.audits.values()
    assert audit.source == "billing_worker.event"


def test_a_loop_that_stops_marking_is_cancelled_by_the_watchdog(
    isolated: pytest.MonkeyPatch,
) -> None:
    cancelled: list[bool] = []
    build = entrypoint.build_worker

    def build_stalled(*args: Any, **options: Any) -> BillingWorkerLoop:
        worker = build(*args, **options, client_factory=client)

        async def hang(stop: asyncio.Event) -> None:
            try:
                await asyncio.wait_for(stop.wait(), 2)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

        isolated.setattr(worker, "run", hang)
        return worker

    isolated.setattr(entrypoint, "build_worker", build_stalled)
    isolated.setattr(entrypoint, "stall_after_seconds", lambda _: 0.05)
    isolated.setattr(entrypoint, "_WATCHDOG_CHECK_SECONDS", 0.01)
    isolated.setattr(entrypoint, "_force_exit", lambda _: None)

    assert entrypoint.main([]) == entrypoint.EXIT_FAILURE
    assert cancelled == [True]


def test_a_worker_that_cannot_start_leaves_no_old_stamp(
    isolated: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    stamp = tmp_path / "stamp"
    stamp.write_text("old", encoding="utf-8")
    isolated.setenv("BILLING_MAX_MESSAGES", "0")

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG
    assert not stamp.exists()


@pytest.mark.asyncio
async def test_a_stop_during_the_catch_up_receives_nothing_more() -> None:
    queue, stop = Queue("first", "second"), asyncio.Event()
    receive, receives = queue.receive, []

    async def count(**options: int) -> list[WorkQueueMessage]:
        receives.append(1)
        return await receive(**options)

    async def partial() -> PassResult:
        return PassResult.PARTIAL

    async def stopping(_: WorkQueueMessage) -> MessageDecision:
        stop.set()
        await asyncio.sleep(0.01)
        return delete(EventCategory.PROCESSED)

    queue.receive = count  # type: ignore[method-assign, assignment]
    worker = loop(
        queue, stopping, run_pass=partial, config=config(max_messages=1, drain_seconds=2.0)
    )

    await asyncio.wait_for(worker.run(stop), 5)

    assert (queue.deleted, len(receives)) == (["first"], 1)


@pytest.mark.parametrize(("interval", "resumed_after"), [(43_200.0, 3_600.0), (600.0, 600.0)])
@pytest.mark.asyncio
async def test_a_failed_listing_resumes_from_its_cursor_before_the_next_round(
    interval: float, resumed_after: float
) -> None:
    clock, step = [0.0], 10.0
    started: list[float] = []
    visited: list[str] = []
    world = BillingWorkerWorld(account=trial_account(None), with_provider=False)
    for name in ("tenant-2", "tenant-3"):
        world.store.add_account(trial_account(None).model_copy(update={"tenant_id": name}))
    listed, failures = world.store.list_billed_tenants, [RuntimeError("the listing failed")]

    async def listing(*, cursor: str | None, limit: int) -> TenantPage:
        if cursor is not None and failures:
            raise failures.pop()
        page = await listed(cursor=cursor, limit=limit)
        visited.extend(page.tenant_ids)
        return page

    world.store.list_billed_tenants = listing  # type: ignore[method-assign]
    billing_pass = world.billing_pass(page_size=2)

    def tick() -> float:
        clock[0] += step
        return clock[0]

    async def run_pass() -> PassResult:
        started.append(clock[0])
        return await billing_pass.run()

    worker = loop(run_pass=run_pass, monotonic=tick, config=config(pass_interval_seconds=interval))
    worker._idle_wait_seconds = 0.0
    await run_until(worker, lambda: len(world.metrics.values("billing_passes_total")) >= 3)

    names = [TENANT, "tenant-2", "tenant-3"]
    assert visited[:6] == names * 2
    assert world.metrics.labelled("billing_passes_total", "result")[:3] == [
        "failed",
        "completed",
        "completed",
    ]
    assert started[1] - started[0] == pytest.approx(resumed_after, abs=3 * step)
    assert started[2] - started[1] == pytest.approx(interval, abs=3 * step)
