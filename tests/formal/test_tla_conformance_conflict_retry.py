import asyncio

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.adapters import transaction_retry
from limnopulse_core.adapters.dynamodb_v2 import DynamoConditionalConflict
from tests.formal.test_tla_conformance_credentials import FORMAL, spec_text
from tests.formal.test_tla_conformance_provisioning import config_constants
from tests.support.tla_expression import TlaModule, Value

SPEC = FORMAL / "ConflictRetry.tla"
REPLIES = ("Committed", "Conflicted", "Refused", "RefusedAmongConflicts", "ReplyLost")


def _cancelled(*codes: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "TransactionCanceledException", "Message": "cancelled"},
            "CancellationReasons": [{"Code": code} for code in codes],
        },
        "TransactWriteItems",
    )


FAILURES = {
    "Conflicted": _cancelled("None", "TransactionConflict"),
    "Refused": DynamoConditionalConflict((0,)),
    "RefusedAmongConflicts": _cancelled("ConditionalCheckFailed", "TransactionConflict"),
    "ReplyLost": ReadTimeoutError(endpoint_url="http://127.0.0.1"),
}


def _phase(error: Exception | None, reply: str) -> str:
    if error is None:
        return "done"
    if transaction_retry.is_pure_transaction_conflict(error):
        return "conflict"
    return "unknown" if reply == "ReplyLost" else "refused"


def _helper(replies: list[str], jitter: float) -> list[tuple[str, int, int, int]]:
    seen: list[tuple[str, int, int, int]] = []
    calls = applied = 0
    waited = 0.0

    async def write() -> None:
        nonlocal calls, applied
        reply = replies[calls]
        calls += 1
        applied += reply in ("Committed", "ReplyLost")
        if reply in FAILURES:
            raise FAILURES[reply]

    async def sleep(seconds: float) -> None:
        nonlocal waited
        seen.append(("waiting", calls, round(waited * 1000), applied))
        waited += seconds

    error: Exception | None = None
    try:
        asyncio.run(
            transaction_retry.retry_transaction_conflicts(write, sleep=sleep, random=lambda: jitter)
        )
    except Exception as raised:
        error = raised
    seen.append((_phase(error, replies[calls - 1]), calls, round(waited * 1000), applied))
    return seen


def _spec(text: str, replies: list[str]) -> list[tuple[Value, Value, Value, Value]]:
    module = TlaModule(text, config_constants(SPEC))
    state = module.value("Start")
    seen = []
    for reply in replies:
        operator = "Refused" if reply == "RefusedAmongConflicts" else reply
        state = module.value(operator, state)
        assert isinstance(state, dict)
        seen.append((state["phase"], state["attempt"], state["waited"], state["applied"]))
        if state["phase"] != "waiting":
            break
        state = module.value("Waited", state)
    return seen


def _histories() -> list[list[str]]:
    conflicts = transaction_retry.CONFLICT_ATTEMPTS + 1
    return [
        ["Conflicted"] * count + [last] + ["Conflicted"] * (conflicts - count)
        for count in range(conflicts)
        for last in REPLIES
    ]


def _differences(text: str) -> list[list[str]]:
    return [item for item in _histories() if _helper(item, 1.0) != _spec(text, item)]


def test_the_spec_uses_the_constants_of_the_helper() -> None:
    constants = config_constants(SPEC)

    assert {name: int(constants[name]) for name in constants if not name.endswith("Guard")} == {
        "Attempts": transaction_retry.CONFLICT_ATTEMPTS,
        "BaseWait": round(transaction_retry.CONFLICT_BASE_SECONDS * 1000),
        "CapWait": round(transaction_retry.CONFLICT_CAP_SECONDS * 1000),
        "MaxWait": round(transaction_retry.CONFLICT_MAX_WAIT_SECONDS * 1000),
    }


def test_the_retry_follows_the_spec() -> None:
    assert _differences(spec_text(SPEC)) == []


@given(st.sampled_from(_histories()), st.floats(0, 1))
def test_jitter_only_shortens_the_wait_of_the_spec(replies: list[str], jitter: float) -> None:
    helper, spec = _helper(replies, jitter), _spec(spec_text(SPEC), replies)

    assert [(phase, calls, applied) for phase, calls, _, applied in helper] == [
        (phase, calls, applied) for phase, calls, _, applied in spec
    ]
    assert all(
        isinstance(longest, int) and waited <= longest
        for (_, _, waited, _), (_, _, longest, _) in zip(helper, spec, strict=True)
    )


@pytest.mark.parametrize(
    ("original", "planted"),
    [
        ("w.attempt < Attempts", "w.attempt + 1 < Attempts"),
        ("w.attempt < Attempts", "w.attempt < Attempts + 1"),
        ('RefusalGuard THEN "refused"', 'RefusalGuard THEN "waiting"'),
        ('ReplyGuard THEN "unknown"', 'ReplyGuard THEN "waiting"'),
        ("THEN delay + delay ELSE", "THEN delay ELSE"),
        ("ELSE CapWait", "ELSE delay + delay"),
        ("!.waited = @ + w.delay", "!.waited = @"),
        ('"done", !.applied = @ + 1', '"done", !.applied = @'),
    ],
)
def test_a_planted_change_of_the_spec_is_noticed(original: str, planted: str) -> None:
    text = spec_text(SPEC)
    assert text.count(original) == 1, original

    assert _differences(text.replace(original, planted)) != []
