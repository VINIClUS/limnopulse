from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from pydantic import AfterValidator

from limnopulse_api.api.dependencies import (
    DeviceCredentialServiceDep,
    get_integration_lifecycle_repository,
    require_tenant_role,
)
from limnopulse_api.api.redacted_validation import _RedactedValidationRoute
from limnopulse_api.api.v1.schemas.common import ErrorResponse
from limnopulse_api.api.v2.routers.integrations import DevicePathId
from limnopulse_api.api.v2.schemas.common import V2_ERROR_RESPONSES
from limnopulse_api.api.v2.schemas.integration_lifecycle import (
    V2DeviceIntegrationStatusUpdate,
    V2IntegrationAccountStatusUpdate,
)
from limnopulse_api.api.v2.schemas.integrations import (
    DeviceIntegrationResponse,
    IntegrationAccountResponse,
)
from limnopulse_api.services.device_credentials import ProvisioningQueueUnavailable
from limnopulse_api.services.integration_lifecycle import IntegrationLifecycleService
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.ids import require_canonical_id
from limnopulse_core.domain.integrations import DeviceIntegrationStatus, IntegrationAccountStatus
from limnopulse_core.domain.roles import WRITE_ROLES
from limnopulse_core.repositories.ingestion import IntegrationLifecycleRepository

router = APIRouter(
    prefix="/tenants/{tenant_id}",
    tags=["v2-integration-lifecycle"],
    route_class=_RedactedValidationRoute,
)

IntegrationAccountPathId = Annotated[
    str, Path(), AfterValidator(lambda value: require_canonical_id(value, "ia"))
]
DeviceIntegrationPathId = Annotated[
    str, Path(), AfterValidator(lambda value: require_canonical_id(value, "di"))
]
TenantWriterDep = Annotated[TenantAccess, Depends(require_tenant_role(*tuple(WRITE_ROLES)))]
LifecycleRepositoryDep = Annotated[
    IntegrationLifecycleRepository, Depends(get_integration_lifecycle_repository)
]
_RESPONSES: dict[int | str, dict[str, object]] = {
    403: {"model": ErrorResponse},
    **V2_ERROR_RESPONSES,
}


def _audit_context(request: Request, access: TenantAccess) -> AuditContext:
    return AuditContext(
        actor_id=access.principal.cognito_sub,
        ip=request.client.host if request.client is not None else None,
        user_agent=request.headers.get("user-agent"),
    )


def _http_error(
    exc: NotFoundError | ConflictError | ProvisioningQueueUnavailable,
) -> HTTPException:
    if isinstance(exc, NotFoundError):
        return HTTPException(status_code=404, detail="not found")
    if isinstance(exc, ProvisioningQueueUnavailable):
        return HTTPException(status_code=503, detail="service unavailable")
    return HTTPException(status_code=409, detail=str(exc) or "conflict")


@router.post(
    "/integration-accounts/{integration_account_id}/status",
    response_model=IntegrationAccountResponse,
    responses=_RESPONSES,
)
async def transition_integration_account(
    tenant_id: str,
    integration_account_id: IntegrationAccountPathId,
    payload: V2IntegrationAccountStatusUpdate,
    request: Request,
    repository: LifecycleRepositoryDep,
    access: TenantWriterDep,
) -> IntegrationAccountResponse:
    service = IntegrationLifecycleService(repository)
    try:
        account = await service.transition_integration_account(
            tenant_id,
            integration_account_id,
            IntegrationAccountStatus(payload.status),
            expected_version=payload.expected_version,
            audit=_audit_context(request, access),
        )
    except (NotFoundError, ConflictError) as exc:
        raise _http_error(exc) from exc
    return IntegrationAccountResponse.from_domain(account)


@router.post(
    "/devices/{device_id}/integrations/{device_integration_id}/status",
    response_model=DeviceIntegrationResponse,
    responses=_RESPONSES,
)
async def transition_device_integration(
    tenant_id: str,
    device_id: DevicePathId,
    device_integration_id: DeviceIntegrationPathId,
    payload: V2DeviceIntegrationStatusUpdate,
    request: Request,
    repository: LifecycleRepositoryDep,
    access: TenantWriterDep,
    credentials: DeviceCredentialServiceDep,
) -> DeviceIntegrationResponse:
    service = IntegrationLifecycleService(repository, credentials=credentials)
    try:
        integration = await service.transition_device_integration(
            tenant_id,
            device_id,
            device_integration_id,
            DeviceIntegrationStatus(payload.status),
            expected_version=payload.expected_version,
            audit=_audit_context(request, access),
        )
    except (NotFoundError, ConflictError, ProvisioningQueueUnavailable) as exc:
        raise _http_error(exc) from exc
    return DeviceIntegrationResponse.from_domain(integration)
