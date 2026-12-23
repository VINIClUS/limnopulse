from fastapi import APIRouter, HTTPException, Response, status

from limnopulse_api.api.dependencies import TenantAccessDep
from limnopulse_api.api.v1.schemas.common import ErrorResponse
from limnopulse_api.api.v2.dependencies import NotificationInboxServiceDep
from limnopulse_api.api.v2.schemas.notification_session import NotificationSessionResponse
from limnopulse_core.core.errors import NotificationInboxUnavailableError

router = APIRouter(
    prefix="/tenants/{tenant_id}/me/notification-session", tags=["notification-session"]
)


@router.post(
    "",
    response_model=NotificationSessionResponse,
    status_code=status.HTTP_200_OK,
    responses={
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        503: {"model": ErrorResponse},
    },
)
async def create_notification_session(
    tenant_id: str,
    response: Response,
    access: TenantAccessDep,
    service: NotificationInboxServiceDep,
) -> NotificationSessionResponse:
    try:
        session = await service.open(tenant_id, access.principal)
    except NotificationInboxUnavailableError:
        raise HTTPException(status_code=503, detail="service unavailable") from None
    if session is None:
        raise HTTPException(status_code=403, detail="tenant access denied")
    response.headers["Cache-Control"] = "no-store"
    return NotificationSessionResponse(
        application_identifier=session.application_identifier,
        subscriber_id=session.subscriber_id,
        subscriber_hash=session.subscriber_hash,
    )
