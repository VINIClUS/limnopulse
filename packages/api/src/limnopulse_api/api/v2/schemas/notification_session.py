from pydantic import BaseModel

from limnopulse_api.api.v2.schemas.common import UtcTimestamp


class NotificationSessionResponse(BaseModel):
    application_identifier: str
    token: str
    expires_at: UtcTimestamp
