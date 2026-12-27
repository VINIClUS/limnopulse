import asyncio
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from starlette.requests import ClientDisconnect

from limnopulse_api.services.billing import BillingDetail
from limnopulse_api.services.billing_events import (
    BillingEventIntake,
    EventIntakeResult,
    count_event,
)

MAX_EVENT_BYTES = 256 * 1024
READ_SECONDS = 10.0
SIGNATURE_HEADER = "stripe-signature"
ANSWERS = {
    EventIntakeResult.QUEUED: 200,
    EventIntakeResult.IGNORED: 200,
    EventIntakeResult.MODE_MISMATCH: 200,
    EventIntakeResult.BAD_SIGNATURE: 400,
    EventIntakeResult.MALFORMED: 400,
    EventIntakeResult.VERSION_MISMATCH: 400,
    EventIntakeResult.TOO_SLOW: 408,
    EventIntakeResult.TOO_LARGE: 413,
    EventIntakeResult.QUEUE_UNAVAILABLE: 503,
}

router = APIRouter(tags=["webhooks"])


def get_event_intake(request: Request) -> BillingEventIntake:
    intake: BillingEventIntake | None = getattr(request.app.state, "billing_event_intake", None)
    if intake is None:
        raise HTTPException(503, BillingDetail.UNAVAILABLE.value)
    return intake


async def _bounded_body(request: Request) -> bytes | EventIntakeResult:
    declared = request.headers.get("content-length", "")
    if declared.isdecimal() and int(declared[:20]) > MAX_EVENT_BYTES:
        return EventIntakeResult.TOO_LARGE
    body = bytearray()
    try:
        async with asyncio.timeout(READ_SECONDS):
            async for chunk in request.stream():
                if len(body) + len(chunk) > MAX_EVENT_BYTES:
                    return EventIntakeResult.TOO_LARGE
                body.extend(chunk)
    except (TimeoutError, ClientDisconnect):
        return EventIntakeResult.TOO_SLOW
    return bytes(body)


@router.post("/webhooks/stripe", include_in_schema=False)
async def receive_stripe_event(
    request: Request, intake: Annotated[BillingEventIntake, Depends(get_event_intake)]
) -> dict[str, bool]:
    body = await _bounded_body(request)
    if isinstance(body, EventIntakeResult):
        result = body
        count_event(result)
    else:
        result = await intake.accept(body, request.headers.get(SIGNATURE_HEADER, ""))
    status = ANSWERS[result]
    if status != 200:
        raise HTTPException(status, result.value)
    return {"received": True}
