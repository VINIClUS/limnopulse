from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from botocore.exceptions import BotoCoreError, ClientError

from limnopulse_api.services.billing_events import BillingEventQueueUnavailable
from limnopulse_core.domain.billing_events import BILLING_EVENT_SCHEMA, BillingEvent

if TYPE_CHECKING:
    from types_boto3_sqs.client import SQSClient


def _failure(error: BotoCoreError | ClientError) -> str:
    if isinstance(error, ClientError):
        return str(error.response.get("Error", {}).get("Code", "unknown"))
    return type(error).__name__


class SqsBillingEventPublisher:
    def __init__(self, *, client: SQSClient, queue_url: str) -> None:
        self.client = client
        self.queue_url = queue_url

    async def publish(self, event: BillingEvent) -> None:
        try:
            await asyncio.to_thread(
                self.client.send_message,
                QueueUrl=self.queue_url,
                MessageBody=event.to_json(),
                MessageAttributes={
                    "schema": {"DataType": "String", "StringValue": BILLING_EVENT_SCHEMA}
                },
            )
        except (BotoCoreError, ClientError) as error:
            raise BillingEventQueueUnavailable(_failure(error)) from None
