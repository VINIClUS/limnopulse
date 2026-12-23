from pydantic import BaseModel


class NotificationSessionResponse(BaseModel):
    application_identifier: str
    subscriber_id: str
    subscriber_hash: str
