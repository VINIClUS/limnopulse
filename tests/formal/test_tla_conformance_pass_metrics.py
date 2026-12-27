import asyncio
import threading
from dataclasses import dataclass, field
from typing import Any

import pytest
from botocore.exceptions import EndpointConnectionError, ReadTimeoutError
from hypothesis import given, settings
from hypothesis import strategies as st

from limnopulse_workers.billing_cloudwatch import MetricsNamespace, PassMetricsPublisher
from limnopulse_workers.billing_metrics import StructuredLogBillingMetrics
from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.tla_expression import TlaModule, Value

SPEC = FORMAL / "PassMetrics.tla"
AGE = "BillingOldestReconciliationAgeSeconds"
SLOTS = ("First", "Second")
ENDINGS = ("Accepted", "Refused", "ReplyLost")
STEPS = (
    "Fault",
    "PassCompletes",
    "PassFails",
    "Restart",
    *(f"{slot}:{ending}" for slot in SLOTS for ending in ENDINGS),
)
FAILURES = {
    "Refused": EndpointConnectionError(endpoint_url="http://127.0.0.1"),
    "ReplyLost": ReadTimeoutError(endpoint_url="http://127.0.0.1"),
}
OVERLAP = [
    "Fault",
    "PassCompletes",
    "Fault",
    "First:Refused",
    "PassFails",
    "PassCompletes",
    "Second:ReplyLost",
    "Fault",
    "First:Accepted",
    "PassFails",
    "Restart",
]

Seen = tuple[Value, ...]
Sent = tuple[bool, int, bool]


@dataclass
class _Request:
    values: list[dict[str, Any]]
    released: threading.Event = field(default_factory=threading.Event)
    ending: str = "Accepted"

    @property
    def faults(self) -> int:
        return int(sum(item["Value"] for item in self.values if item["MetricName"] != AGE))

    @property
    def seen(self) -> Sent:
        return True, self.faults, any(item["MetricName"] == AGE for item in self.values)


class _CloudWatch:
    def __init__(self) -> None:
        self.arrived: list[_Request] = []

    def put_metric_data(self, *, Namespace: str, MetricData: list[dict[str, Any]]) -> None:
        request = _Request(MetricData)
        self.arrived.append(request)
        assert request.released.wait(10)
        if request.ending in FAILURES:
            raise FAILURES[request.ending]


class _Code:
    def __init__(self) -> None:
        self.client = _CloudWatch()
        self.received = 0
        self._start()

    def _start(self) -> None:
        self.publisher = PassMetricsPublisher(
            self.client, MetricsNamespace.WORKERS, StructuredLogBillingMetrics()
        )
        self.flying: dict[str, tuple[_Request, asyncio.Task[None]]] = {}

    async def _publish(self) -> None:
        known = set(self.publisher.sending)
        arrived = len(self.client.arrived)
        self.publisher.publish()
        (task,) = self.publisher.sending - known
        async with asyncio.timeout(5):
            while len(self.client.arrived) == arrived:
                await asyncio.sleep(0)
        slot = "Second" if "First" in self.flying else "First"
        self.flying[slot] = (self.client.arrived[-1], task)

    async def _end(self, slot: str, ending: str) -> None:
        request, task = self.flying.pop(slot)
        request.ending = ending
        request.released.set()
        await task
        if ending != "Refused":
            self.received += request.faults

    async def step(self, name: str) -> None:
        match name.split(":"):
            case ["Fault"]:
                self.publisher.record(
                    "billing_provider_errors_total", code="object_missing", retryable="false"
                )
            case ["PassCompletes"]:
                self.publisher.record("billing_oldest_reconciliation_age_seconds", 7)
                self.publisher.record("billing_passes_total", result="completed")
                await self._publish()
            case ["PassFails"]:
                self.publisher.record("billing_passes_total", result="failed")
                await self._publish()
            case ["Restart"]:
                await self.close()
                self._start()
            case [slot, ending]:
                await self._end(slot, ending)

    async def close(self) -> None:
        for request, task in self.flying.values():
            request.released.set()
            await task

    def seen(self) -> Seen:
        counts = self.publisher._counts
        pending = counts.final_errors + counts.passes_failed
        calls = [
            self.flying[slot][0].seen if slot in self.flying else (False, 0, False)
            for slot in SLOTS
        ]
        return pending, counts.oldest_age_seconds is not None, self.received, *calls


def _record(value: Value) -> dict[str, Value]:
    assert isinstance(value, dict)
    return value


class _Model:
    def __init__(self, text: str) -> None:
        self.module = TlaModule(text, config_constants(SPEC))
        self.state = self.module.value("Start")

    def enabled(self, name: str) -> bool:
        state = _record(self.state)
        if ":" in name:
            return _record(state[name.split(":")[0].lower()])["flying"] is True
        return not name.startswith("Pass") or self.module.value("HasRoom", state) is True

    def step(self, name: str) -> None:
        value, state = self.module.value, self.state
        match name.split(":"):
            case ["Fault"]:
                self.state = value("Counted", state)
            case ["PassCompletes"]:
                self.state = value("Published", value("RoundDone", state))
            case ["PassFails"]:
                self.state = value("Published", value("Counted", state))
            case ["Restart"]:
                self.state = value("Restarted", state)
            case [slot, ending]:
                call = _record(state)[slot.lower()]
                self.state = value(f"{slot}Ended", value(ending, state, call))

    def seen(self) -> Seen:
        state = _record(self.state)
        calls = [
            (call["flying"], call["faults"], call["age"] != "none")
            for call in (_record(state[slot.lower()]) for slot in SLOTS)
        ]
        return state["pending"], state["age"] != "none", state["received"], *calls


async def _first_difference(text: str, steps: list[str]) -> str | None:
    code, model = _Code(), _Model(text)
    try:
        for index, name in enumerate(steps):
            if not model.enabled(name):
                continue
            await code.step(name)
            model.step(name)
            if code.seen() != model.seen():
                return f"{index} {name}: {code.seen()} is not {model.seen()}"
        return None
    finally:
        await code.close()


@settings(deadline=None)
@given(st.lists(st.sampled_from(STEPS), max_size=20))
def test_the_publisher_follows_the_spec(steps: list[str]) -> None:
    assert asyncio.run(_first_difference(spec_text(SPEC), steps)) is None


def test_two_calls_that_overlap_follow_the_spec() -> None:
    assert asyncio.run(_first_difference(spec_text(SPEC), OVERLAP)) is None


@pytest.mark.parametrize(
    ("original", "planted"),
    [
        ("!.pending = IF ResetGuard THEN 0 ELSE @", "!.pending = @"),
        ("IF CarryGuard THEN call.faults ELSE 0", "0"),
        ("IF KeepGuard THEN pending ELSE 0", "0"),
        ('call.age = "none" THEN age ELSE "old"', 'call.age = "none" THEN "old" ELSE age'),
        ("!.received = @ + call.faults", "!.received = @"),
        ("faults |-> r.pending, age |-> r.age", 'faults |-> r.pending, age |-> "none"'),
        ("IF r.first.flying THEN PublishedSecond(r)", "IF r.first.flying THEN PublishedFirst(r)"),
    ],
)
def test_a_planted_change_of_the_spec_is_noticed(original: str, planted: str) -> None:
    text = spec_text(SPEC)
    assert text.count(original) == 1, original

    changed = text.replace(original, planted)
    assert asyncio.run(_first_difference(changed, OVERLAP)) is not None
