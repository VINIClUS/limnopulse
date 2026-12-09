from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from botocore.exceptions import BotoCoreError, ClientError

from limnopulse_api.services.device_credentials import ProvisioningQueueUnavailable
from limnopulse_core.domain.provisioning import PROVISIONING_COMMAND_SCHEMA
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandRecord

if TYPE_CHECKING:
    from types_boto3_sqs.client import SQSClient
    from types_boto3_sqs.type_defs import MessageAttributeValueTypeDef


def _schema_attributes() -> dict[str, MessageAttributeValueTypeDef]:
    return {"schema": {"DataType": "String", "StringValue": PROVISIONING_COMMAND_SCHEMA}}


def _failure(error: BotoCoreError | ClientError) -> str:
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "unknown")
        return f"provisioning command send failed ({code})"
    return f"provisioning command send failed ({type(error).__name__})"


class SqsProvisioningCommandPublisher:
    def __init__(self, *, client: SQSClient, queue_url: str) -> None:
        self.client = client
        self.queue_url = queue_url

    async def publish(self, record: ProvisioningCommandRecord) -> None:
        try:
            await asyncio.to_thread(
                self.client.send_message,
                QueueUrl=self.queue_url,
                MessageBody=record.command_json,
                MessageAttributes=_schema_attributes(),
            )
        except (BotoCoreError, ClientError) as error:
            raise ProvisioningQueueUnavailable(_failure(error)) from error
