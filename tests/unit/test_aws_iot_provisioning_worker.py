import asyncio
import json
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from limnopulse_core.core.errors import WorkQueueError
from limnopulse_core.domain.work_queue import WorkQueueMessage
from limnopulse_core.repositories.device_credentials import (
    ProvisioningConflict,
    ProvisioningConflictReason,
)
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_workers import aws_iot_provisioning as entrypoint
from limnopulse_workers import aws_iot_provisioning_liveness as liveness
from limnopulse_workers.aws_iot_provisioning_loop import (
    ProvisioningLane,
    ProvisioningLoopConfig,
    ProvisioningWorkerLoop,
)
from limnopulse_workers.services.provisioning_messages import (
    CommandMessageProcessor,
    ConnectionEventProcessor,
    MessageAction,
    MessageCategory,
    MessageDecision,
    RetrySchedule,
)
from limnopulse_workers.settings import WorkerSettings
from tests.support.device_identity_fakes import unavailable
from tests.support.device_provisioning_contract_kits import (
    OTHER_TENANT,
    enroll_command,
)
from tests.support.provisioning_world import ProvisioningWorld

ROOT = Path(__file__).resolve().parents[2]
SENT = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
RETRY = RetrySchedule(base=30, cap=900, park_seconds=60, random=lambda: 1.0)


def message(body: str, *, receive_count: int = 1, number: int = 1) -> WorkQueueMessage:
    return WorkQueueMessage(
        message_id=f"m-{number}",
        receipt_handle=f"r-{number}-{receive_count}",
        body=body,
        receive_count=receive_count,
        sent_at=SENT,
    )


def transaction_conflict() -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": "None"}, {"Code": "TransactionConflict"}],
        },
        "TransactWriteItems",
    )


async def command_world() -> tuple[ProvisioningWorld, CommandMessageProcessor, str]:
    world = ProvisioningWorld()
    await world.seed()
    record = await world.enroll()
    return world, CommandMessageProcessor(world.flows, retry=RETRY), record.command_json


@pytest.mark.asyncio
async def test_a_valid_command_is_processed_and_deleted() -> None:
    world, processor, body = await command_world()

    decision = await processor.process(message(body))

    assert decision == MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)
    assert (await world.credential(1)).status.value == "issued"


@pytest.mark.parametrize(
    "body",
    ["", "not json", "{}", json.dumps({"schema": "provisioning-command@1"}), "x" * 5000],
)
@pytest.mark.asyncio
async def test_an_unparseable_command_is_parked_for_the_dlq(body: str) -> None:
    world, processor, _ = await command_world()

    decision = await processor.process(message(body))

    assert decision == MessageDecision(MessageAction.PARK, 60, MessageCategory.INVALID)
    assert world.provider.calls == []


@pytest.mark.asyncio
async def test_a_command_without_its_stored_record_is_parked() -> None:
    world, processor, _ = await command_world()
    unknown = enroll_command(5, credential_number=5, key=3).to_json()

    decision = await processor.process(message(unknown))

    assert decision == MessageDecision(MessageAction.PARK, 60, MessageCategory.UNKNOWN)
    assert world.provider.calls == []


@pytest.mark.asyncio
async def test_a_message_that_differs_from_the_stored_command_is_parked() -> None:
    world, processor, body = await command_world()
    forged = json.loads(body)
    forged["tenant_id"] = OTHER_TENANT

    decision = await processor.process(message(json.dumps(forged)))

    assert decision == MessageDecision(MessageAction.PARK, 60, MessageCategory.UNKNOWN)
    assert world.provider.calls == []
    assert (await world.credential(1)).tenant_id == "tenant-a"


@pytest.mark.asyncio
async def test_a_settled_command_is_deleted_without_provider_calls() -> None:
    world, processor, body = await command_world()
    assert (await processor.process(message(body))).action is MessageAction.DELETE
    world.provider.calls.clear()

    decision = await processor.process(message(body, receive_count=2))

    assert decision == MessageDecision(MessageAction.DELETE, None, MessageCategory.IGNORED)
    assert world.provider.calls == []


@pytest.mark.asyncio
async def test_a_retryable_provider_failure_backs_off() -> None:
    world, processor, body = await command_world()
    world.provider.fail_next("create_certificate", unavailable())

    decision = await processor.process(message(body, receive_count=3))

    assert decision == MessageDecision(
        MessageAction.RETRY, 120, MessageCategory.PROVIDER_UNAVAILABLE
    )


@pytest.mark.parametrize(
    ("failure", "category"),
    [
        (transaction_conflict(), MessageCategory.STORE_UNAVAILABLE),
        (
            ClientError({"Error": {"Code": "ThrottlingException"}}, "GetItem"),
            MessageCategory.STORE_UNAVAILABLE,
        ),
        (
            ProvisioningConflict(ProvisioningConflictReason.CREDENTIAL_STATUS),
            MessageCategory.CONFLICT,
        ),
        (RuntimeError("boom"), MessageCategory.UNEXPECTED),
    ],
)
@pytest.mark.asyncio
async def test_store_conflicts_and_surprises_back_off(failure: Exception, category: Any) -> None:
    world, processor, body = await command_world()
    world.store.fail_next("get_provisioning_command", failure)

    decision = await processor.process(message(body))

    assert decision == MessageDecision(MessageAction.RETRY, 30, category)


@pytest.mark.asyncio
async def test_a_transaction_conflict_during_a_transition_backs_off() -> None:
    world, processor, body = await command_world()
    world.store.fail_next("apply_credential_transition", transaction_conflict())

    decision = await processor.process(message(body))

    assert decision.action is MessageAction.RETRY
    assert decision.category is MessageCategory.STORE_UNAVAILABLE
    assert (await processor.process(message(body, receive_count=2))).action is MessageAction.DELETE
    assert world.provider.provider_calls().count("create_certificate") == 2


@pytest.mark.asyncio
async def test_connection_events_activate_and_bad_ones_are_parked() -> None:
    world, commands, body = await command_world()
    await commands.process(message(body))
    events = ConnectionEventProcessor(world.flows, retry=RETRY)
    issued = await world.credential(1)
    assert issued.certificate_fingerprint is not None
    event = world.event(issued.certificate_fingerprint).model_dump_json(by_alias=True)

    assert (await events.process(message("{}"))).action is MessageAction.PARK
    assert (await events.process(message("y" * 5000))).action is MessageAction.PARK
    mismatch = world.event("e" * 64).model_dump_json(by_alias=True)
    assert await events.process(message(mismatch)) == MessageDecision(
        MessageAction.DELETE, None, MessageCategory.IGNORED
    )
    assert await events.process(message(event)) == MessageDecision(
        MessageAction.DELETE, None, MessageCategory.COMPLETED
    )
    assert (await world.credential(1)).status.value == "enabled"
    assert await events.process(message(event)) == MessageDecision(
        MessageAction.DELETE, None, MessageCategory.IGNORED
    )


class FakeQueue:
    def __init__(self, bodies: list[str], *, max_receive_count: int = 8) -> None:
        self.max_receive_count = max_receive_count
        self.messages: dict[str, dict[str, Any]] = {
            f"m-{index}": {"body": body, "count": 0} for index, body in enumerate(bodies)
        }
        self.dlq: list[str] = []
        self.deleted: list[str] = []
        self.visibility: list[tuple[str, int]] = []
        self.heartbeats: list[tuple[str, int]] = []
        self.receives = 0

    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[WorkQueueMessage]:
        self.receives += 1
        await asyncio.sleep(0)
        batch: list[WorkQueueMessage] = []
        for message_id, entry in list(self.messages.items()):
            if len(batch) >= max_messages:
                break
            if entry["count"] >= self.max_receive_count:
                self.dlq.append(entry["body"])
                del self.messages[message_id]
                continue
            entry["count"] += 1
            batch.append(
                WorkQueueMessage(
                    message_id=message_id,
                    receipt_handle=f"{message_id}-{entry['count']}",
                    body=entry["body"],
                    receive_count=entry["count"],
                    sent_at=SENT,
                )
            )
        return batch

    async def delete(self, message: WorkQueueMessage) -> None:
        self.deleted.append(message.body)
        self.messages.pop(message.message_id, None)

    async def change_visibility(self, message: WorkQueueMessage, seconds: int) -> None:
        self.visibility.append((message.message_id, seconds))

    async def heartbeat(self, message: WorkQueueMessage, seconds: int) -> None:
        self.heartbeats.append((message.message_id, seconds))


class ScriptedProcessor:
    def __init__(self, decide: Callable[[WorkQueueMessage], Any]) -> None:
        self.retry = RETRY
        self.decide = decide
        self.seen: list[tuple[str, int]] = []

    async def process(self, message: WorkQueueMessage) -> MessageDecision:
        self.seen.append((message.body, message.receive_count))
        result = self.decide(message)
        if asyncio.iscoroutine(result):
            result = await result
        assert isinstance(result, MessageDecision)
        return result


def loop_config(**overrides: Any) -> ProvisioningLoopConfig:
    values: dict[str, Any] = {
        "max_messages": 4,
        "wait_seconds": 0,
        "visibility_seconds": 30,
        "processing_deadline_seconds": 5.0,
        "drain_seconds": 1.0,
        "reconcile_interval_seconds": 3600.0,
        "reconcile_deadline_seconds": 5.0,
    }
    values.update(overrides)
    return ProvisioningLoopConfig(**values)


async def run_until(
    worker: ProvisioningWorkerLoop, done: Callable[[], bool], *, limit: float = 5.0
) -> None:
    stop = asyncio.Event()
    task = asyncio.ensure_future(worker.run(stop))
    deadline = time.monotonic() + limit
    while not done() and time.monotonic() < deadline:
        await asyncio.sleep(0.001)
    stop.set()
    await asyncio.wait_for(task, limit)
    assert done()


async def no_reconcile() -> None:
    return None


@pytest.mark.asyncio
async def test_the_loop_deletes_processed_messages_from_both_lanes() -> None:
    commands, events = FakeQueue(["c1", "c2"]), FakeQueue(["e1"])
    done = MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)
    worker = ProvisioningWorkerLoop(
        lanes=[
            ProvisioningLane("commands", commands, ScriptedProcessor(lambda _: done)),
            ProvisioningLane("events", events, ScriptedProcessor(lambda _: done)),
        ],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await run_until(worker, lambda: not commands.messages and not events.messages)

    assert sorted(commands.deleted) == ["c1", "c2"]
    assert events.deleted == ["e1"]


@pytest.mark.asyncio
async def test_a_failed_final_action_is_counted_and_the_message_comes_back() -> None:
    queue = FakeQueue(["fragile"])
    original_delete = queue.delete
    failures = [WorkQueueError("delete failed", retryable=False)]

    async def delete(message: WorkQueueMessage) -> None:
        if failures:
            raise failures.pop()
        await original_delete(message)

    queue.delete = delete  # type: ignore[method-assign]
    done = MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)
    processor = ScriptedProcessor(lambda _: done)
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, processor)],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await run_until(worker, lambda: queue.deleted == ["fragile"])

    assert worker.final_action_failures == 1
    assert queue.receives >= 2
    assert [receive_count for _, receive_count in processor.seen] == [1, 2]


@pytest.mark.asyncio
async def test_a_retried_message_is_redelivered_and_then_deleted() -> None:
    queue = FakeQueue(["flaky"])

    def decide(message: WorkQueueMessage) -> MessageDecision:
        if message.receive_count < 3:
            return RETRY.retry(MessageCategory.PROVIDER_UNAVAILABLE, message.receive_count)
        return MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)

    processor = ScriptedProcessor(decide)
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, processor)],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await run_until(worker, lambda: queue.deleted == ["flaky"])

    assert processor.seen == [("flaky", 1), ("flaky", 2), ("flaky", 3)]
    assert queue.visibility == [("m-0", 30), ("m-0", 60)]
    assert queue.dlq == []


@pytest.mark.asyncio
async def test_a_poison_message_reaches_the_dlq_after_max_receives() -> None:
    queue = FakeQueue(["poison"], max_receive_count=8)
    processor = ScriptedProcessor(lambda _: RETRY.park(MessageCategory.INVALID))
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, processor)],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await run_until(worker, lambda: queue.dlq == ["poison"])

    assert len(processor.seen) == 8
    assert queue.visibility == [("m-0", 60)] * 8
    assert queue.deleted == []


@pytest.mark.asyncio
async def test_a_processor_that_raises_or_overruns_backs_off() -> None:
    queue = FakeQueue(["raises", "slow"])

    async def decide(message: WorkQueueMessage) -> MessageDecision:
        if message.body == "raises":
            raise RuntimeError("boom")
        await asyncio.sleep(10)
        raise AssertionError("unreachable")

    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, ScriptedProcessor(decide))],
        reconcile=no_reconcile,
        config=loop_config(processing_deadline_seconds=0.05),
    )

    await run_until(worker, lambda: len(queue.visibility) >= 2)

    assert sorted(queue.visibility[:2]) == [("m-0", 30), ("m-1", 30)]


@pytest.mark.asyncio
async def test_the_heartbeat_extends_a_long_message() -> None:
    queue = FakeQueue(["long"])

    async def decide(_: WorkQueueMessage) -> MessageDecision:
        await asyncio.sleep(0.05)
        return MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)

    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, ScriptedProcessor(decide))],
        reconcile=no_reconcile,
        config=loop_config(),
        heartbeat_every_seconds=0.01,
    )

    await run_until(worker, lambda: queue.deleted == ["long"])

    assert queue.heartbeats
    assert all(seconds == 30 for _, seconds in queue.heartbeats)


@pytest.mark.asyncio
async def test_the_reconcile_pass_runs_on_schedule_and_marks_liveness() -> None:
    queue = FakeQueue([])
    passes: list[float] = []
    marks: list[float] = []
    clock = [0.0]

    def tick() -> float:
        clock[0] += 10.0
        return clock[0]

    async def reconcile() -> None:
        passes.append(clock[0])

    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, ScriptedProcessor(lambda _: None))],
        reconcile=reconcile,
        config=loop_config(reconcile_interval_seconds=250.0),
        liveness=lambda: marks.append(clock[0]),
        monotonic=tick,
    )

    await run_until(worker, lambda: len(passes) >= 3)

    assert passes[0] <= 20.0
    assert all(later - earlier >= 250.0 for earlier, later in zip(passes, passes[1:], strict=False))
    assert len(marks) > len(passes)


@pytest.mark.asyncio
async def test_a_failing_or_stuck_reconcile_never_stops_the_loop() -> None:
    queue = FakeQueue(["after"])
    calls: list[int] = []

    async def reconcile() -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("provider down")
        await asyncio.sleep(10)

    done = MessageDecision(MessageAction.DELETE, None, MessageCategory.COMPLETED)
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, ScriptedProcessor(lambda _: done))],
        reconcile=reconcile,
        config=loop_config(reconcile_interval_seconds=0.0, reconcile_deadline_seconds=0.01),
    )

    await run_until(worker, lambda: queue.deleted == ["after"] and len(calls) >= 2)


@pytest.mark.asyncio
async def test_messages_received_during_a_stop_are_released() -> None:
    stop = asyncio.Event()

    class StoppingQueue(FakeQueue):
        async def receive(self, **kwargs: Any) -> list[WorkQueueMessage]:
            batch = await super().receive(**kwargs)
            stop.set()
            return batch

    queue = StoppingQueue(["late"])
    processor = ScriptedProcessor(lambda _: None)
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("commands", queue, processor)],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await asyncio.wait_for(worker.run(stop), 5)

    assert queue.visibility == [("m-0", 0)]
    assert processor.seen == []


def settings(**overrides: Any) -> entrypoint.ProvisioningWorkerSettings:
    values: dict[str, Any] = {
        "provisioning_commands_queue_url": "http://sqs/commands",
        "device_connection_events_queue_url": "http://sqs/events",
        "aws_iot_device_policy_name": "lp-cloud-device",
        "aws_account_id": "123456789012",
        "environment_name": "cloud",
    }
    values.update(overrides)
    return entrypoint.ProvisioningWorkerSettings(_env_file=None, **values)


def test_only_the_provisioning_settings_name_the_audit_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DYNAMODB_AUDIT_TABLE", raising=False)
    assert "dynamodb_audit_table" not in WorkerSettings.model_fields
    assert set(entrypoint.ProvisioningWorkerSettings.model_fields) - set(
        WorkerSettings.model_fields
    ) == {"dynamodb_audit_table"}
    assert settings().dynamodb_audit_table == "LimnopulseAudit"
    monkeypatch.setenv("DYNAMODB_AUDIT_TABLE", "AuditElsewhere")
    assert settings().dynamodb_audit_table == "AuditElsewhere"


def test_build_worker_composes_both_lanes_with_its_own_clients() -> None:
    requested: list[str] = []

    def factory(service: str, **kwargs: Any) -> Any:
        requested.append(service)
        import boto3

        return boto3.client(
            service, region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y"
        )

    worker = entrypoint.build_worker(settings(), client_factory=factory)

    assert sorted(requested) == ["dynamodb", "iot", "sqs"]
    assert [lane.name for lane in worker.lanes] == [
        "provisioning_commands",
        "device_connection_events",
    ]


@pytest.mark.parametrize(
    "missing",
    [
        "provisioning_commands_queue_url",
        "device_connection_events_queue_url",
        "aws_iot_device_policy_name",
        "aws_account_id",
    ],
)
def test_build_worker_refuses_incomplete_settings(missing: str) -> None:
    with pytest.raises(ValueError):
        entrypoint.build_worker(settings(**{missing: ""}), client_factory=lambda *_, **__: None)


def test_the_stall_threshold_covers_a_whole_turn() -> None:
    current = settings()
    threshold = entrypoint.stall_after_seconds(current)

    assert threshold >= (
        current.aws_iot_provisioning_wait_seconds
        + current.aws_iot_provisioning_processing_deadline_seconds
        + current.aws_iot_reconcile_deadline_seconds
    )


def test_main_refuses_unknown_arguments_and_missing_configuration(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(liveness, "liveness_path", lambda: tmp_path / "stamp")
    for name in (
        "PROVISIONING_COMMANDS_QUEUE_URL",
        "DEVICE_CONNECTION_EVENTS_QUEUE_URL",
        "AWS_IOT_DEVICE_POLICY_NAME",
        "AWS_ACCOUNT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)

    assert entrypoint.main(["--now"]) == entrypoint.EXIT_CONFIG
    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG
    monkeypatch.setenv("AWS_IOT_PROVISIONING_WAIT_SECONDS", "99")
    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG


def test_main_refuses_production_without_its_own_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(liveness, "liveness_path", lambda: tmp_path / "stamp")
    monkeypatch.chdir(tmp_path)
    for name, value in {
        "APP_ENV": "prod",
        "ENVIRONMENT_NAME": "cloud",
        "PROVISIONING_COMMANDS_QUEUE_URL": "http://sqs/commands",
        "DEVICE_CONNECTION_EVENTS_QUEUE_URL": "http://sqs/events",
        "AWS_IOT_DEVICE_POLICY_NAME": "lp-cloud-device",
        "AWS_ACCOUNT_ID": "123456789012",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG


def test_healthcheck_reads_the_stamp(tmp_path: Path) -> None:
    path = tmp_path / "stamp"
    assert liveness.healthcheck(path) == liveness.EXIT_UNHEALTHY
    stamp = liveness.LivenessStamp(path, stall_after_seconds=60, wall_clock=lambda: 1000.0)
    stamp.mark()

    assert liveness.healthcheck(path, wall_clock=lambda: 1059.0) == liveness.EXIT_HEALTHY
    assert liveness.healthcheck(path, wall_clock=lambda: 1061.0) == liveness.EXIT_UNHEALTHY
    path.write_text("{", encoding="utf-8")
    assert liveness.healthcheck(path) == liveness.EXIT_UNHEALTHY


def test_the_watchdog_cancels_then_forces_exit_after_a_stall(tmp_path: Path) -> None:
    clock = [0.0]
    stamp = liveness.LivenessStamp(
        tmp_path / "stamp", stall_after_seconds=1.0, monotonic=lambda: clock[0]
    )
    stalls: list[int] = []
    exits: list[int] = []
    watchdog = liveness.LivenessWatchdog(
        stamp,
        on_stall=lambda: stalls.append(1),
        exit_grace_seconds=0.0,
        check_every_seconds=0.001,
        force_exit=exits.append,
    )
    clock[0] = 5.0
    watchdog.start()
    watchdog.join(2.0)

    assert stalls == [1]
    assert exits == [1]
    assert watchdog.stalled


def test_the_healthcheck_fast_path_runs_without_the_worker_imports(tmp_path: Path) -> None:
    code = (
        "import sys, runpy, tempfile;"
        f"tempfile.tempdir = {str(tmp_path)!r};"
        "sys.argv = ['x', 'healthcheck'];"
        "runpy.run_module('limnopulse_workers.aws_iot_provisioning', run_name='__main__')"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={
            "PYTHONPATH": str(ROOT / "packages/workers/src") + ":" + str(ROOT / "packages/core/src")
        },
        check=False,
    )

    assert result.returncode == liveness.EXIT_UNHEALTHY
    assert "no liveness stamp" in result.stdout
    probe = (
        "import sys, runpy, tempfile;"
        f"tempfile.tempdir = {str(tmp_path)!r};"
        "sys.argv = ['x', 'healthcheck'];"
        "\ntry:\n    runpy.run_module("
        "'limnopulse_workers.aws_iot_provisioning', run_name='__main__')"
        "\nexcept SystemExit:\n    print(sorted("
        "m for m in ('boto3', 'pydantic') if m in sys.modules))"
    )
    imported = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={
            "PYTHONPATH": str(ROOT / "packages/workers/src") + ":" + str(ROOT / "packages/core/src")
        },
        check=False,
    )
    assert imported.stdout.strip().endswith("[]")


@pytest.mark.asyncio
async def test_the_composed_worker_settles_an_enrollment_end_to_end() -> None:
    world, processor, body = await command_world()
    queue = FakeQueue([body])
    worker = ProvisioningWorkerLoop(
        lanes=[ProvisioningLane("provisioning_commands", queue, processor)],
        reconcile=no_reconcile,
        config=loop_config(),
    )

    await run_until(worker, lambda: queue.deleted == [body])

    record = await world.store.get_provisioning_command("di_" + "2" * 32, "cmd_" + f"{1:032x}")
    assert record is not None and record.status is ProvisioningCommandStatus.SUCCEEDED


@pytest.mark.parametrize(
    ("environment", "named"),
    [
        ({"BILLING_ENFORCEMENT": "Zq9-never-echoed"}, "BILLING_ENFORCEMENT"),
        (
            {
                "TELEMETRY_INGEST_RETRY_BASE_SECONDS": "600",
                "TELEMETRY_INGEST_RETRY_CAP_SECONDS": "300",
            },
            (
                "TELEMETRY_INGEST_RETRY_BASE_SECONDS must not exceed "
                "TELEMETRY_INGEST_RETRY_CAP_SECONDS"
            ),
        ),
    ],
    ids=["one-setting", "combined-settings"],
)
def test_the_refusal_to_start_names_the_invalid_setting_and_not_its_value(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
    environment: dict[str, str],
    named: str,
) -> None:
    monkeypatch.setattr(liveness, "liveness_path", lambda: tmp_path / "stamp")
    monkeypatch.chdir(tmp_path)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG

    assert named in caplog.text
    assert "Zq9-never-echoed" not in caplog.text
    assert capsys.readouterr().out == ""
