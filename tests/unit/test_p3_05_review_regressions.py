"""P3-05 GREEN review regressions of the SQS work queue, kept apart from the frozen RED tests.

- A cancelled delete or visibility change waits for its in-flight call, so a late heartbeat can
  never land after the worker's final action (P3-08 heartbeat rule).
- A malformed receive response becomes a retryable queue error, not a bare `KeyError`.
"""

import asyncio
import threading
from datetime import UTC, datetime
from typing import Any

import pytest

from limnopulse_core.adapters.sqs_work_queue import SqsWorkQueue
from limnopulse_core.core.errors import WorkQueueError
from limnopulse_core.domain.work_queue import WorkQueueMessage

MESSAGE = WorkQueueMessage(
    message_id="m-1",
    receipt_handle="handle-1",
    body="{}",
    receive_count=1,
    sent_at=datetime(2026, 10, 30, tzinfo=UTC),
)


class BlockingClient:
    """Each call signals `started`, then blocks until `gate` opens, then records completion."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.gate = threading.Event()
        self.finished: list[str] = []

    def _block(self, name: str) -> dict[str, Any]:
        self.started.set()
        assert self.gate.wait(5)
        self.finished.append(name)
        return {}

    def delete_message(self, **_: Any) -> dict[str, Any]:
        return self._block("delete_message")

    def change_message_visibility(self, **_: Any) -> dict[str, Any]:
        return self._block("change_message_visibility")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("operation", "method"),
    [
        ("heartbeat", "change_message_visibility"),
        ("change_visibility", "change_message_visibility"),
        ("delete", "delete_message"),
    ],
)
async def test_a_cancelled_final_action_waits_for_its_in_flight_call(
    operation: str, method: str
) -> None:
    client = BlockingClient()
    queue = SqsWorkQueue(client=client, queue_url="http://sqs.invalid/q")
    invoke = {
        "heartbeat": lambda: queue.heartbeat(MESSAGE, 60),
        "change_visibility": lambda: queue.change_visibility(MESSAGE, 60),
        "delete": lambda: queue.delete(MESSAGE),
    }[operation]
    task = asyncio.ensure_future(invoke())
    assert await asyncio.to_thread(client.started.wait, 5)

    task.cancel()
    threading.Timer(0.05, client.gate.set).start()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert client.finished == [method]  # the call settled before the cancellation returned


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "item",
    [
        {"MessageId": "m", "ReceiptHandle": "h", "Body": "{}"},
        {"MessageId": "m", "ReceiptHandle": "h", "Body": "{}", "Attributes": {}},
        {
            "MessageId": "m",
            "ReceiptHandle": "h",
            "Body": "{}",
            "Attributes": {"ApproximateReceiveCount": "x", "SentTimestamp": "1"},
        },
    ],
    ids=["no_attributes", "empty_attributes", "non_numeric_count"],
)
async def test_a_malformed_receive_response_is_a_retryable_queue_error(item: dict) -> None:
    class Client:
        def receive_message(self, **_: Any) -> dict[str, Any]:
            return {"Messages": [item]}

    queue = SqsWorkQueue(client=Client(), queue_url="http://sqs.invalid/q")

    with pytest.raises(WorkQueueError) as exc_info:
        await queue.receive(max_messages=1, wait_seconds=0, visibility_seconds=30)

    assert exc_info.value.retryable is True
