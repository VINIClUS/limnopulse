from datetime import datetime

from pydantic import BaseModel, ConfigDict

PERMANENT_VISIBILITY_SECONDS = 60
MAX_VISIBILITY_SECONDS = 43_200


class WorkQueueMessage(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    message_id: str
    receipt_handle: str
    body: str
    receive_count: int
    sent_at: datetime
