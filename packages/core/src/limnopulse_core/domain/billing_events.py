import json
import re
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, StrictBool

from limnopulse_core.domain.billing import EVENT_TYPE_PATTERN, Instant, ProviderObjectId
from limnopulse_core.domain.v2_common import format_utc_timestamp

BILLING_EVENT_SCHEMA = "billing-event@1"
MAX_BILLING_EVENT_BYTES = 4096
WIRE_TIMESTAMP_PATTERN = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z"


def _require_wire_timestamp(value: object) -> object:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and re.fullmatch(WIRE_TIMESTAMP_PATTERN, value, re.ASCII):
        return value
    raise ValueError("an instant is a UTC timestamp with microseconds")


class BillingEvent(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    event_id: ProviderObjectId
    event_type: Annotated[str, Field(pattern=EVENT_TYPE_PATTERN, max_length=128)]
    livemode: StrictBool
    created: Annotated[Instant, BeforeValidator(_require_wire_timestamp)]
    customer_id: ProviderObjectId | None
    subscription_id: ProviderObjectId | None

    def to_json(self) -> str:
        payload = {**self.model_dump(mode="json"), "created": format_utc_timestamp(self.created)}
        return json.dumps(payload, separators=(",", ":"), allow_nan=False)


def parse_billing_event(body: str) -> BillingEvent:
    raw = body.encode("utf-8", errors="replace")
    if len(raw) > MAX_BILLING_EVENT_BYTES:
        raise ValueError("a billing event is larger than its limit")
    return BillingEvent.model_validate_json(raw)
