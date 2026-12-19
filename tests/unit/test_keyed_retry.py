import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timedelta

import pytest

from limnopulse_core.core.errors import DeadLetterUnavailable
from limnopulse_core.domain.ingestion import (
    DeadLetter,
    IngressFailureCategory,
    IngressRecord,
    IngressRecordAction,
)
from limnopulse_workers.services.ingest_processor import RecordDecision, RetryPolicy
from limnopulse_workers.services.keyed_retry import (
    INVALID_RECORD_KEY,
    KeyedRetryQueue,
    PendingRecord,
    record_key,
)
from tests.support.ingestion_contract_kits import INTEGRATION, RECEIVED
from tests.support.ingestion_fakes import RecordingTelemetryMetrics

pytestmark = pytest.mark.asyncio

MAX_ATTEMPTS = 3
SENTINEL = "SENTINEL-keyed-retry-must-not-leak"
Category = IngressFailureCategory


class Clock:
    def __init__(self) -> None:
        self.now = RECEIVED

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class Sink:
    def __init__(self) -> None:
        self.letters: list[DeadLetter] = []
        self.failure: BaseException | None = None

    async def put_dead_letter(self, letter: DeadLetter) -> None:
        if self.failure is not None:
            raise self.failure
        self.letters.append(letter)


class RaisingMetrics(RecordingTelemetryMetrics):
    def increment(self, name: str, value: int = 1, **labels: str) -> None:
        raise RuntimeError(SENTINEL)


Decide = Callable[[IngressRecord], RecordDecision | BaseException]


class ScriptedProcessor:
    def __init__(self, decide: Decide, *, hang: bool = False) -> None:
        self.decide = decide
        self.hang = hang
        self.retry = RetryPolicy(base=5, cap=5, max_attempts=MAX_ATTEMPTS, random=lambda: 1.0)
        self.seen: list[IngressRecord] = []

    async def process(self, record: IngressRecord) -> RecordDecision:
        self.seen.append(record)
        if self.hang:
            await asyncio.sleep(30)
        outcome = self.decide(record)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def bodies(self) -> list[str]:
        return [record.body for record in self.seen]

    def attempts(self) -> list[int]:
        return [record.attempt for record in self.seen]


class Rig:
    def __init__(self, decide: Decide, *, hang: bool = False, deadline: float = 5.0) -> None:
        self.clock = Clock()
        self.sink = Sink()
        self.metrics = RecordingTelemetryMetrics()
        self.processor = ScriptedProcessor(decide, hang=hang)
        self.queue = KeyedRetryQueue(
            processor=self.processor,
            dead_letters=self.sink,
            metrics=self.metrics,
            clock=self.clock,
            deadline_seconds=deadline,
        )

    def counted(self, name: str, **labels: str) -> int:
        return sum(
            record["value"]
            for record in self.metrics.records
            if record["metric"] == name and record["labels"] == labels
        )


def done(category: Category = Category.PROCESSED) -> RecordDecision:
    return RecordDecision(IngressRecordAction.DONE, None, category)


def policy_decision_for(category: Category) -> Decide:
    policy = RetryPolicy(base=5, cap=5, max_attempts=MAX_ATTEMPTS, random=lambda: 1.0)
    return lambda record: policy.decision(category, record.attempt)


def pending(body: str, *, attempt: int = 1, due_in: float = 0.0) -> PendingRecord:
    return PendingRecord(
        body=body,
        attempt=attempt,
        received_at=RECEIVED,
        due_at=RECEIVED + timedelta(seconds=due_in),
    )


async def test_a_first_record_of_an_idle_key_is_processed_at_once() -> None:
    rig = Rig(lambda record: done())

    step = await rig.queue.on_record((), "a")

    assert step.pending == () and step.timer_at is None
    assert rig.processor.bodies() == ["a"] and rig.processor.attempts() == [1]
    assert rig.processor.seen[0].received_at == RECEIVED
    assert rig.counted("ingress_messages_total", outcome="processed", category="processed") == 1


async def test_a_record_arriving_behind_pending_ones_is_queued_and_not_processed() -> None:
    rig = Rig(lambda record: done())
    head = pending("head", attempt=2, due_in=40)

    step = await rig.queue.on_record((head,), "late")

    assert rig.processor.seen == []
    assert [item.body for item in step.pending] == ["head", "late"]
    assert step.pending[0] == head
    assert step.pending[1].attempt == 1 and step.pending[1].received_at == RECEIVED
    assert step.timer_at == head.due_at


async def test_a_retry_keeps_the_head_with_the_next_attempt_and_returns_a_timer() -> None:
    rig = Rig(policy_decision_for(Category.STORE_UNAVAILABLE))

    step = await rig.queue.on_record((), "a")

    (kept,) = step.pending
    assert (kept.body, kept.attempt) == ("a", 2)
    assert kept.received_at == RECEIVED
    assert kept.due_at == step.timer_at == RECEIVED + timedelta(seconds=5)
    assert rig.counted("ingress_messages_total", outcome="retry", category="store_unavailable") == 1


async def test_a_retried_head_blocks_the_records_behind_it() -> None:
    rig = Rig(policy_decision_for(Category.DEFERRED))
    first = await rig.queue.on_record((), "a")

    second = await rig.queue.on_record(first.pending, "b")
    third = await rig.queue.on_record(second.pending, "c")

    assert rig.processor.bodies() == ["a"]
    assert [item.body for item in third.pending] == ["a", "b", "c"]
    assert third.timer_at == first.timer_at


async def test_the_timer_retries_the_head_then_drains_the_queue_in_arrival_order() -> None:
    def decide(record: IngressRecord) -> RecordDecision:
        if record.body == "a" and record.attempt == 1:
            return policy_decision_for(Category.DEFERRED)(record)
        return done()

    rig = Rig(decide)
    step = await rig.queue.on_record((), "a")
    step = await rig.queue.on_record(step.pending, "b")
    step = await rig.queue.on_record(step.pending, "c")
    rig.clock.advance(5)

    step = await rig.queue.on_timer(step.pending)

    assert step.pending == () and step.timer_at is None
    assert rig.processor.bodies() == ["a", "a", "b", "c"]
    assert rig.processor.attempts() == [1, 2, 1, 1]


async def test_a_timer_before_the_due_time_is_a_no_op_returning_the_same_timer() -> None:
    rig = Rig(lambda record: done())
    queued = (pending("a", attempt=2, due_in=10), pending("b"))
    rig.clock.advance(9.5)

    step = await rig.queue.on_timer(queued)

    assert step.pending == queued
    assert step.timer_at == queued[0].due_at
    assert rig.processor.seen == []


async def test_a_timer_at_exactly_the_due_time_processes_the_head() -> None:
    rig = Rig(lambda record: done())
    rig.clock.advance(10)

    step = await rig.queue.on_timer((pending("a", attempt=2, due_in=10),))

    assert step.pending == () and rig.processor.attempts() == [2]


async def test_a_timer_without_pending_records_does_nothing() -> None:
    rig = Rig(lambda record: done())

    step = await rig.queue.on_timer(())

    assert step.pending == () and step.timer_at is None
    assert rig.processor.seen == []


async def test_budget_exhaustion_dead_letters_through_the_sink_and_moves_on() -> None:
    def decide(record: IngressRecord) -> RecordDecision:
        if record.body == "poison":
            return policy_decision_for(Category.WRITE_RETRYABLE)(record)
        return done()

    rig = Rig(decide)
    step = await rig.queue.on_record((), "poison")
    step = await rig.queue.on_record(step.pending, "next")
    for _ in range(MAX_ATTEMPTS - 2):
        rig.clock.advance(5)
        step = await rig.queue.on_timer(step.pending)
        assert step.pending[0].body == "poison"
    rig.clock.advance(5)

    step = await rig.queue.on_timer(step.pending)

    assert step.pending == () and step.timer_at is None
    (letter,) = rig.sink.letters
    assert (letter.body, letter.category, letter.attempt) == (
        "poison",
        Category.WRITE_RETRYABLE,
        MAX_ATTEMPTS,
    )
    assert letter.dead_lettered_at == rig.clock.now
    assert rig.processor.bodies()[-1] == "next"
    assert rig.counted("ingress_dead_lettered_total", category="write_retryable") == 1
    assert (
        rig.counted("ingress_messages_total", outcome="permanent", category="write_retryable") == 1
    )
    assert rig.counted("ingress_messages_total", outcome="processed", category="processed") == 1


@pytest.mark.parametrize(
    "category",
    [
        Category.ENVELOPE_INVALID,
        Category.FENCED_UNVERIFIED,
        Category.WRITE_PERMANENT,
        Category.CONTRACT_VIOLATION,
    ],
)
async def test_a_permanent_category_dead_letters_on_the_first_attempt(
    category: Category,
) -> None:
    rig = Rig(policy_decision_for(category))

    step = await rig.queue.on_record((), "bad")

    assert step.pending == ()
    (letter,) = rig.sink.letters
    assert (letter.category, letter.attempt) == (category, 1)
    assert rig.counted("ingress_dead_lettered_total", category=category.value) == 1


@pytest.mark.parametrize(
    ("category", "outcome"),
    [
        (Category.FENCED, "fenced"),
        (Category.REJECTED, "dropped"),
        (Category.DUPLICATE, "processed"),
    ],
)
async def test_a_terminal_non_failure_is_counted_and_never_dead_lettered(
    category: Category, outcome: str
) -> None:
    rig = Rig(policy_decision_for(category))

    step = await rig.queue.on_record((), "x")

    assert step.pending == () and rig.sink.letters == []
    assert rig.counted("ingress_messages_total", outcome=outcome, category=category.value) == 1


async def test_a_rate_limited_record_never_consumes_an_attempt_nor_dead_letters() -> None:
    rig = Rig(
        lambda record: RecordDecision(
            IngressRecordAction.RETRY, 7, Category.DEFERRED, counts_attempt=False
        )
    )
    step = await rig.queue.on_record((), "a")

    for _ in range(MAX_ATTEMPTS * 4):
        rig.clock.advance(7)
        step = await rig.queue.on_timer(step.pending)

    (kept,) = step.pending
    assert kept.attempt == 1
    assert rig.sink.letters == []
    assert set(rig.processor.attempts()) == {1}
    assert kept.due_at == rig.clock.now + timedelta(seconds=7)


async def test_a_retry_without_a_delay_is_due_in_one_second() -> None:
    rig = Rig(lambda record: RecordDecision(IngressRecordAction.RETRY, None, Category.DEFERRED))

    step = await rig.queue.on_record((), "a")

    assert step.timer_at == RECEIVED + timedelta(seconds=1)


async def test_an_exception_becomes_an_unexpected_retry_without_leaking_its_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    rig = Rig(lambda record: RuntimeError(SENTINEL))

    step = await rig.queue.on_record((), "a")

    (kept,) = step.pending
    assert kept.attempt == 2
    assert step.timer_at == RECEIVED + timedelta(seconds=5)
    assert rig.counted("ingress_messages_total", outcome="retry", category="unexpected") == 1
    assert any("category=unexpected" in line for line in caplog.messages)
    assert "RuntimeError" in caplog.text
    assert SENTINEL not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)


async def test_an_exception_at_the_attempt_budget_dead_letters_as_unexpected() -> None:
    rig = Rig(lambda record: RuntimeError("bug"))

    step = await rig.queue.on_timer((pending("a", attempt=MAX_ATTEMPTS),))

    assert step.pending == ()
    (letter,) = rig.sink.letters
    assert (letter.category, letter.attempt) == (Category.UNEXPECTED, MAX_ATTEMPTS)


async def test_a_processing_deadline_overrun_becomes_an_unexpected_retry() -> None:
    rig = Rig(lambda record: done(), hang=True, deadline=0.05)

    step = await rig.queue.on_record((), "a")

    (kept,) = step.pending
    assert kept.attempt == 2
    assert rig.counted("ingress_messages_total", outcome="retry", category="unexpected") == 1


async def test_a_dead_letter_sink_failure_holds_the_head_without_spending_an_attempt(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rig = Rig(policy_decision_for(Category.ENVELOPE_INVALID))
    rig.sink.failure = OSError(SENTINEL)
    queued = (pending("bad"), pending("after"))

    with caplog.at_level(logging.WARNING):
        step = await rig.queue.on_timer(queued)

    assert [item.body for item in step.pending] == ["bad", "after"]
    assert (step.pending[0].attempt, step.pending[0].holds) == (1, 1)
    assert step.timer_at == rig.clock.now + timedelta(seconds=5)
    assert rig.processor.bodies() == ["bad"]
    assert rig.counted("ingress_dead_lettered_total", category="envelope_invalid") == 0
    assert rig.counted("ingress_dead_letter_write_failures_total", category="envelope_invalid") == 1
    assert rig.counted("ingress_messages_total", outcome="retry", category="envelope_invalid") == 0
    assert SENTINEL not in caplog.text

    rig.sink.failure = None
    rig.clock.advance(5)
    step = await rig.queue.on_timer(step.pending)

    assert step.pending == () and step.timer_at is None
    assert [letter.body for letter in rig.sink.letters] == ["bad", "after"]
    assert rig.processor.bodies() == ["bad", "bad", "after"]


async def test_a_dead_letter_sink_down_for_the_whole_budget_fails_the_job() -> None:
    rig = Rig(policy_decision_for(Category.ENVELOPE_INVALID))
    rig.sink.failure = OSError("s3 down")
    step = await rig.queue.on_record((), "bad")
    for holds in range(1, MAX_ATTEMPTS):
        assert step.pending[0].holds == holds
        rig.clock.advance(5)
        if holds == MAX_ATTEMPTS - 1:
            break
        step = await rig.queue.on_timer(step.pending)

    with pytest.raises(DeadLetterUnavailable):
        await rig.queue.on_timer(step.pending)

    assert rig.sink.letters == []
    assert (
        rig.counted("ingress_dead_letter_write_failures_total", category="envelope_invalid")
        == MAX_ATTEMPTS
    )


async def test_a_failing_metrics_sink_never_changes_the_outcome() -> None:
    rig = Rig(policy_decision_for(Category.ENVELOPE_INVALID))
    rig.queue.metrics = RaisingMetrics()

    step = await rig.queue.on_record((), "bad")

    assert step.pending == ()
    assert len(rig.sink.letters) == 1


@pytest.mark.parametrize("deadline", [0, -1, -0.5])
async def test_the_deadline_must_be_positive(deadline: float) -> None:
    with pytest.raises(ValueError):
        Rig(lambda record: done(), deadline=deadline)


async def test_pending_records_round_trip_through_their_state_encoding() -> None:
    original = pending("{}", attempt=4, due_in=12.5)

    assert PendingRecord.model_validate_json(original.model_dump_json()) == original


@pytest.mark.parametrize("attempt", [0, -1])
async def test_a_pending_record_needs_a_positive_attempt(attempt: int) -> None:
    with pytest.raises(ValueError):
        pending("x", attempt=attempt)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (
            f'{{"schema":"telemetry-ingress@1","device_integration_id":"{INTEGRATION}"}}',
            INTEGRATION,
        ),
        (f'{{"device_integration_id":"{INTEGRATION}","extra":[1,2,{{"a":null}}]}}', INTEGRATION),
        ("not json", INVALID_RECORD_KEY),
        ("", INVALID_RECORD_KEY),
        ("[]", INVALID_RECORD_KEY),
        ("null", INVALID_RECORD_KEY),
        ("{}", INVALID_RECORD_KEY),
        ('{"device_integration_id":null}', INVALID_RECORD_KEY),
        ('{"device_integration_id":""}', INVALID_RECORD_KEY),
        ('{"device_integration_id":7}', INVALID_RECORD_KEY),
        ('{"device_integration_id":["a"]}', INVALID_RECORD_KEY),
        ("\udcff", INVALID_RECORD_KEY),
        ("[" * 100_000, INVALID_RECORD_KEY),
    ],
    ids=[
        "envelope",
        "extra-fields",
        "not-json",
        "empty",
        "array",
        "null",
        "empty-object",
        "null-key",
        "empty-key",
        "numeric-key",
        "list-key",
        "lone-surrogate",
        "deeply-nested",
    ],
)
async def test_record_key_is_the_device_integration_or_the_invalid_bucket(
    body: str, expected: str
) -> None:
    assert record_key(body) == expected
