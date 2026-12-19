import asyncio
import gzip
import hashlib
import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters.s3_telemetry_archive import archive_hour_prefixes, archive_lines
from limnopulse_core.domain.backoff import full_jitter_backoff_seconds
from limnopulse_core.domain.ingestion import (
    INGRESS_FAILURE_TABLE,
    DeadLetter,
    IngressFailureCategory,
    IngressRecord,
    IngressRecordAction,
)
from limnopulse_workers.services.ingest_processor import RecordDecision, RetryPolicy
from limnopulse_workers.services.keyed_retry import (
    INVALID_RECORD_KEY,
    KeyedRetryQueue,
    KeyedStep,
    PendingRecord,
    record_key,
)
from tests.support.ingestion_contract_kits import RECEIVED
from tests.support.ingestion_fakes import RecordingTelemetryMetrics
from tests.support.property_strategies import offset_instants, utc_instants

CATEGORIES = list(IngressFailureCategory)
ANY_TEXT = st.text(alphabet=st.characters(exclude_categories=()), max_size=200)
HOUR = timedelta(hours=1)
WINDOW = (datetime(2000, 1, 1), datetime(2100, 1, 1))


@given(
    category=st.sampled_from(CATEGORIES),
    attempt=st.integers(1, 100),
    floor=st.integers(0, 5_000),
    counts_attempt=st.booleans(),
    max_attempts=st.integers(1, 32),
    base=st.integers(1, 900),
    cap=st.integers(1, 43_200),
    draw=st.floats(0.0, 1.0),
)
def test_a_retry_decision_is_total_and_bounded(
    category: IngressFailureCategory,
    attempt: int,
    floor: int,
    counts_attempt: bool,
    max_attempts: int,
    base: int,
    cap: int,
    draw: float,
) -> None:
    policy = RetryPolicy(base=base, cap=cap, max_attempts=max_attempts, random=lambda: draw)

    decision = policy.decision(category, attempt, floor=floor, counts_attempt=counts_attempt)

    tabled = INGRESS_FAILURE_TABLE[category][1]
    assert decision.category is category
    assert decision.action in IngressRecordAction
    if tabled is not IngressRecordAction.RETRY:
        assert decision.action is tabled
        assert decision.delay_seconds is None
    elif counts_attempt and attempt >= max_attempts:
        assert decision.action is IngressRecordAction.DEAD_LETTER
        assert decision.delay_seconds is None
    else:
        assert decision.action is IngressRecordAction.RETRY
        assert decision.counts_attempt is counts_attempt
        assert decision.delay_seconds is not None
        assert max(floor, 1) <= decision.delay_seconds <= max(floor, cap)
        if not counts_attempt:
            assert decision.delay_seconds == max(floor, 1)


@given(
    category=st.sampled_from(CATEGORIES),
    floor=st.integers(0, 5_000),
    max_attempts=st.integers(1, 32),
)
def test_a_counting_retry_eventually_dead_letters(
    category: IngressFailureCategory, floor: int, max_attempts: int
) -> None:
    policy = RetryPolicy(max_attempts=max_attempts, random=lambda: 0.5)

    actions = [policy.decision(category, attempt, floor=floor).action for attempt in range(1, 40)]

    assert actions[-1] is not IngressRecordAction.RETRY
    if INGRESS_FAILURE_TABLE[category][1] is IngressRecordAction.RETRY:
        assert actions[: max_attempts - 1] == [IngressRecordAction.RETRY] * (max_attempts - 1)
        assert set(actions[max_attempts - 1 :]) == {IngressRecordAction.DEAD_LETTER}


@given(
    attempt=st.integers(-5, 500),
    base=st.integers(1, 900),
    cap=st.integers(1, 43_200),
    draw=st.floats(0.0, 1.0),
)
def test_full_jitter_backoff_stays_within_one_and_the_cap(
    attempt: int, base: int, cap: int, draw: float
) -> None:
    seconds = full_jitter_backoff_seconds(attempt, base=base, cap=cap, random=lambda: draw)

    assert 1 <= seconds <= max(cap, 1)
    assert seconds == full_jitter_backoff_seconds(attempt, base=base, cap=cap, random=lambda: draw)


@given(
    attempt=st.integers(1, 200),
    base=st.integers(1, 900),
    cap=st.integers(1, 43_200),
    draw=st.floats(0.0, 1.0),
)
def test_the_backoff_window_never_shrinks_as_attempts_grow(
    attempt: int, base: int, cap: int, draw: float
) -> None:
    earlier = full_jitter_backoff_seconds(attempt, base=base, cap=cap, random=lambda: draw)
    later = full_jitter_backoff_seconds(attempt + 1, base=base, cap=cap, random=lambda: draw)

    assert earlier <= later
    assert full_jitter_backoff_seconds(attempt, base=base, cap=cap, random=lambda: 1.0) <= cap


@given(ANY_TEXT)
def test_record_key_is_total_deterministic_and_never_empty(body: str) -> None:
    key = record_key(body)

    assert key
    assert key == record_key(body)


@given(key=st.text(min_size=1, max_size=64), extra=st.dictionaries(st.text(max_size=8), st.none()))
def test_record_key_reads_the_device_integration_of_any_json_object(
    key: str, extra: dict[str, None]
) -> None:
    body = json.dumps({**extra, "device_integration_id": key}, ensure_ascii=False)

    assert record_key(body) == key


@given(ANY_TEXT)
def test_record_key_of_a_body_that_is_not_json_is_the_invalid_bucket(body: str) -> None:
    try:
        json.loads(body)
    except ValueError:
        assert record_key(body) == INVALID_RECORD_KEY


@given(
    body=st.text(max_size=100),
    category=st.sampled_from(CATEGORIES),
    attempt=st.integers(1, 50),
    other_attempt=st.integers(1, 50),
    at=utc_instants(),
)
def test_a_dead_letter_key_depends_only_on_its_body(
    body: str, category: IngressFailureCategory, attempt: int, other_attempt: int, at: datetime
) -> None:
    letter = DeadLetter(body=body, category=category, attempt=attempt, dead_lettered_at=at)
    other = DeadLetter(
        body=body,
        category=IngressFailureCategory.DUPLICATE,
        attempt=other_attempt,
        dead_lettered_at=at + HOUR,
    )

    assert letter.key == other.key == hashlib.sha256(body.encode("utf-8")).hexdigest()


@given(first=st.text(max_size=100), second=st.text(max_size=100), at=utc_instants())
def test_dead_letters_of_different_bodies_have_different_keys(
    first: str, second: str, at: datetime
) -> None:
    def letter(body: str) -> DeadLetter:
        return DeadLetter(
            body=body,
            category=IngressFailureCategory.ENVELOPE_INVALID,
            attempt=1,
            dead_lettered_at=at,
        )

    assert (letter(first).key == letter(second).key) == (first == second)


ENVELOPE_LIKE = st.dictionaries(
    st.text(max_size=12), st.text(max_size=200), min_size=1, max_size=4
).map(lambda document: json.dumps(document, ensure_ascii=False))


@given(bodies=st.lists(ENVELOPE_LIKE, max_size=8), compressed=st.booleans(), crlf=st.booleans())
def test_archive_lines_round_trip_for_plain_and_gzip_ndjson(
    bodies: list[str], compressed: bool, crlf: bool
) -> None:
    newline = "\r\n" if crlf else "\n"
    raw = "".join(f"{body}{newline}" for body in bodies).encode("utf-8")
    raw = gzip.compress(raw) if compressed else raw

    assert list(archive_lines(raw)) == bodies


@given(bodies=st.lists(ENVELOPE_LIKE, max_size=8), blanks=st.lists(st.sampled_from(["", "  "])))
def test_archive_lines_skip_blank_lines_only(bodies: list[str], blanks: list[str]) -> None:
    lines = [*bodies, *blanks]
    raw = "\n".join(lines).encode("utf-8")

    assert list(archive_lines(raw)) == bodies


@given(start=offset_instants(*WINDOW), length=st.integers(1, 24 * 60 * 60 * 5))
def test_hour_prefixes_cover_exactly_the_hours_intersecting_the_range(
    start: datetime, length: int
) -> None:
    end = start + timedelta(seconds=length)

    prefixes = list(archive_hour_prefixes("raw/", start=start, end=end))

    first = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    expected = []
    hour = first
    while hour < end.astimezone(UTC):
        expected.append(f"raw/{hour:%Y/%m/%d/%H}/")
        hour += HOUR
    assert prefixes == expected
    assert prefixes == sorted(set(prefixes))
    assert prefixes
    assert first <= start.astimezone(UTC) < first + HOUR
    last = datetime.strptime(prefixes[-1], "raw/%Y/%m/%d/%H/").replace(tzinfo=UTC)
    assert last < end.astimezone(UTC) <= last + HOUR


@given(
    start=utc_instants(*WINDOW), offset=st.integers(0, 3 * 24 * 3600), probe=st.integers(0, 10**6)
)
def test_every_instant_of_the_range_falls_in_a_listed_hour(
    start: datetime, offset: int, probe: int
) -> None:
    end = start + timedelta(seconds=offset + 1)
    instant = start + timedelta(seconds=probe % (offset + 1))

    prefixes = set(archive_hour_prefixes("raw/", start=start, end=end))

    assert f"raw/{instant:%Y/%m/%d/%H}/" in prefixes


def _processor_script(
    scripts: list[list[str]], policy: RetryPolicy
) -> tuple[list[tuple[str, IngressRecordAction]], Any]:
    log: list[tuple[str, IngressRecordAction]] = []
    calls: dict[str, int] = defaultdict(int)

    class Processor:
        retry = policy

        async def process(self, record: IngressRecord) -> RecordDecision:
            index = int(json.loads(record.body)["n"])
            step = calls[record.body]
            calls[record.body] += 1
            script = scripts[index]
            kind = script[step] if step < len(script) else "done"
            if kind == "done":
                decision = RecordDecision(
                    IngressRecordAction.DONE, None, IngressFailureCategory.PROCESSED
                )
            elif kind == "rate":
                decision = RecordDecision(
                    IngressRecordAction.RETRY, 1, IngressFailureCategory.DEFERRED, False
                )
            else:
                decision = policy.decision(IngressFailureCategory(kind), record.attempt)
            if decision.action is not IngressRecordAction.RETRY:
                log.append((record.body, decision.action))
            return decision

    return log, Processor()


KINDS = st.sampled_from(
    ["done", "rate", "deferred", "store_unavailable", "write_retryable", "envelope_invalid"]
)


@given(
    arrivals=st.lists(st.integers(0, 2), min_size=1, max_size=12),
    scripts=st.lists(st.lists(KINDS, max_size=5), min_size=12, max_size=12),
    ticks=st.lists(st.integers(0, 8), min_size=12, max_size=12),
    max_attempts=st.integers(1, 4),
)
def test_the_keyed_queue_conserves_every_body_and_keeps_per_key_order(
    arrivals: list[int], scripts: list[list[str]], ticks: list[int], max_attempts: int
) -> None:
    asyncio.run(_simulate(arrivals, scripts, ticks, max_attempts))


async def _simulate(
    arrivals: list[int], scripts: list[list[str]], ticks: list[int], max_attempts: int
) -> None:
    now = [RECEIVED]
    policy = RetryPolicy(base=2, cap=4, max_attempts=max_attempts, random=lambda: 1.0)
    log, processor = _processor_script(scripts, policy)
    sunk: list[DeadLetter] = []

    class Sink:
        async def put_dead_letter(self, letter: DeadLetter) -> None:
            sunk.append(letter)

    queue = KeyedRetryQueue(
        processor=processor,
        dead_letters=Sink(),
        metrics=RecordingTelemetryMetrics(),
        clock=lambda: now[0],
        deadline_seconds=5.0,
    )
    pending: dict[str, tuple[PendingRecord, ...]] = {}
    timers: dict[str, datetime] = {}
    arrived: dict[str, list[str]] = defaultdict(list)

    async def fire_due() -> None:
        for key in sorted(timers, key=lambda item: timers[item]):
            if key in timers and timers[key] <= now[0]:
                apply(key, await queue.on_timer(pending[key]))

    def apply(key: str, step: KeyedStep) -> None:
        pending[key] = step.pending
        if step.timer_at is None:
            timers.pop(key, None)
        else:
            timers[key] = step.timer_at

    def conserved() -> None:
        terminal = [body for body, _ in log]
        waiting = [item.body for items in pending.values() for item in items]
        everything = [body for bodies in arrived.values() for body in bodies]
        assert sorted(terminal + waiting) == sorted(everything)
        assert len(set(terminal)) == len(terminal)
        assert {letter.body for letter in sunk} == {
            body for body, action in log if action is IngressRecordAction.DEAD_LETTER
        }

    for index, (key_index, tick) in enumerate(zip(arrivals, ticks, strict=False)):
        key = f"di_{key_index}"
        body = json.dumps({"device_integration_id": key, "n": index})
        assert record_key(body) == key
        arrived[key].append(body)
        apply(key, await queue.on_record(pending.get(key, ()), body))
        conserved()
        now[0] += timedelta(seconds=tick)
        await fire_due()
        conserved()
    for _ in range(500):
        if not timers:
            break
        now[0] = max(now[0], min(timers.values()))
        await fire_due()
        conserved()
    assert not timers and not any(pending.values())
    for key, bodies in arrived.items():
        assert [body for body, _ in log if record_key(body) == key] == bodies
