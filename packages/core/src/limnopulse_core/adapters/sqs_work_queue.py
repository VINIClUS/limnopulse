import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from limnopulse_core.core.errors import WorkQueueError
from limnopulse_core.domain.work_queue import MAX_VISIBILITY_SECONDS, WorkQueueMessage

_SYSTEM_ATTRIBUTES = ["ApproximateReceiveCount", "SentTimestamp"]
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class SqsWorkQueue:
    def __init__(self, *, client: Any, queue_url: str) -> None:
        self._client = client
        self._queue_url = queue_url

    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[WorkQueueMessage]:
        try:
            response = await asyncio.to_thread(
                self._client.receive_message,
                QueueUrl=self._queue_url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=wait_seconds,
                VisibilityTimeout=visibility_seconds,
                MessageSystemAttributeNames=_SYSTEM_ATTRIBUTES,
            )
        except (BotoCoreError, ClientError) as error:
            raise WorkQueueError(_describe("receive", error), retryable=True) from error
        try:
            return [_message(item) for item in response.get("Messages") or []]
        except (KeyError, TypeError, ValueError) as error:
            raise WorkQueueError(
                "SQS receive returned a malformed message", retryable=True
            ) from error

    async def delete(self, message: WorkQueueMessage) -> None:
        try:
            await _run_to_completion(
                self._client.delete_message,
                QueueUrl=self._queue_url,
                ReceiptHandle=message.receipt_handle,
            )
        except WorkQueueError:
            raise
        except Exception as error:
            raise WorkQueueError(_describe("delete", error), retryable=False) from error

    async def change_visibility(self, message: WorkQueueMessage, seconds: int) -> None:
        timeout = min(max(seconds, 0), MAX_VISIBILITY_SECONDS)
        try:
            await _run_to_completion(
                self._client.change_message_visibility,
                QueueUrl=self._queue_url,
                ReceiptHandle=message.receipt_handle,
                VisibilityTimeout=timeout,
            )
        except WorkQueueError:
            raise
        except Exception as error:
            raise WorkQueueError(_describe("change_visibility", error), retryable=False) from error

    async def heartbeat(self, message: WorkQueueMessage, seconds: int) -> None:
        await self.change_visibility(message, seconds)


async def _run_to_completion(call: Callable[..., Any], /, **kwargs: Any) -> Any:
    task = asyncio.ensure_future(asyncio.to_thread(call, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with contextlib.suppress(Exception):
            await task
        raise


def _message(item: dict[str, Any]) -> WorkQueueMessage:
    attributes = item.get("Attributes") or {}
    sent_ms = int(attributes["SentTimestamp"])
    return WorkQueueMessage(
        message_id=item["MessageId"],
        receipt_handle=item["ReceiptHandle"],
        body=item["Body"],
        receive_count=int(attributes["ApproximateReceiveCount"]),
        sent_at=_EPOCH + timedelta(milliseconds=sent_ms),
    )


def _describe(operation: str, error: Exception) -> str:
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "unknown")
        return f"SQS {operation} failed ({code})"
    return f"SQS {operation} failed ({type(error).__name__})"
