import asyncio
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from limnopulse_core.core.errors import IngressRecordTooLarge, IngressStreamError
from limnopulse_core.domain.ingestion import MAX_INGRESS_RECORD_BYTES


class KinesisIngressStream:
    def __init__(self, *, client: Any, stream_name: str) -> None:
        self._client = client
        self._stream_name = stream_name

    async def put(self, body: str, *, partition_key: str) -> str:
        data = body.encode("utf-8")
        if not partition_key or len(data) + len(partition_key.encode("utf-8")) > (
            MAX_INGRESS_RECORD_BYTES
        ):
            raise IngressRecordTooLarge("ingress record exceeds the stream record limit")
        try:
            response = await asyncio.to_thread(
                self._client.put_record,
                StreamName=self._stream_name,
                Data=data,
                PartitionKey=partition_key,
            )
        except (BotoCoreError, ClientError) as error:
            raise IngressStreamError(_describe(error), retryable=True) from error
        sequence = response.get("SequenceNumber")
        if not sequence:
            raise IngressStreamError("put returned no sequence number", retryable=True)
        return str(sequence)


def _describe(error: Exception) -> str:
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "unknown")
        return f"Kinesis put failed ({code})"
    return f"Kinesis put failed ({type(error).__name__})"
