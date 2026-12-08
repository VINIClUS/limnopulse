from pydantic import BaseModel, ConfigDict


class AuditContext(BaseModel):
    model_config = ConfigDict(frozen=True)

    actor_id: str
    ip: str | None = None
    user_agent: str | None = None
