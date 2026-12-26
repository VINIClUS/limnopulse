from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.exceptions import RequestValidationError

from limnopulse_api.api.dependencies import require_tenant_role
from limnopulse_api.api.v1.schemas.common import ErrorResponse
from limnopulse_api.api.v2.dependencies import (
    CalibrationRepositoryDep,
    DeviceComponentRepositoryDep,
)
from limnopulse_api.api.v2.routers.devices import V2JsonSafeRoute
from limnopulse_api.api.v2.schemas.calibrations import (
    V2CalibrationCreateRequest,
    V2CalibrationListResponse,
    V2CalibrationResponse,
)
from limnopulse_api.api.v2.schemas.common import V2_ERROR_RESPONSES, IdempotencyKeyHeader
from limnopulse_api.api.v2.schemas.components import V2ComponentPathId
from limnopulse_api.api.v2.telemetry_dependencies import ClockDep
from limnopulse_api.services.calibrations import CalibrationRequestInvalid, CalibrationService
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.roles import READ_ROLES, WRITE_ROLES

DEFAULT_HISTORY_LIMIT = 50
MAX_HISTORY_LIMIT = 200

router = APIRouter(
    prefix="/tenants/{tenant_id}/components/{component_id}/calibrations",
    tags=["v2-calibrations"],
    route_class=V2JsonSafeRoute,
)
ReadAccess = Annotated[TenantAccess, Depends(require_tenant_role(*READ_ROLES))]
WriteAccess = Annotated[TenantAccess, Depends(require_tenant_role(*WRITE_ROLES))]
HistoryLimit = Annotated[int, Query(ge=1, le=MAX_HISTORY_LIMIT)]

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


@router.get("", response_model=V2CalibrationListResponse, responses=_RESPONSES)
async def list_component_calibrations(
    tenant_id: str,
    component_id: V2ComponentPathId,
    _access: ReadAccess,
    repository: CalibrationRepositoryDep,
    components: DeviceComponentRepositoryDep,
    limit: HistoryLimit = DEFAULT_HISTORY_LIMIT,
) -> V2CalibrationListResponse:
    try:
        history = await CalibrationService(repository, components).list(
            tenant_id, component_id, limit=limit
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    return V2CalibrationListResponse.from_history(history)


@router.post(
    "",
    response_model=V2CalibrationResponse,
    status_code=status.HTTP_201_CREATED,
    responses=_RESPONSES,
)
async def create_component_calibration(
    tenant_id: str,
    component_id: V2ComponentPathId,
    payload: V2CalibrationCreateRequest,
    idempotency_key: IdempotencyKeyHeader,
    request: Request,
    access: WriteAccess,
    repository: CalibrationRepositoryDep,
    components: DeviceComponentRepositoryDep,
    clock: ClockDep,
) -> V2CalibrationResponse:
    try:
        outcome = await CalibrationService(repository, components, clock=clock).create(
            tenant_id, component_id, payload, idempotency_key, _audit_context(request, access)
        )
    except CalibrationRequestInvalid as exc:
        raise RequestValidationError(
            [{"type": "value_error", "loc": ("body", exc.field), "msg": str(exc), "input": None}]
        ) from exc
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return V2CalibrationResponse.from_domain(outcome.entity)
