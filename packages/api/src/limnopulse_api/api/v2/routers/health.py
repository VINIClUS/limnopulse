from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from limnopulse_api.api.dependencies import require_tenant_role
from limnopulse_api.api.redacted_validation import _RedactedValidationRoute
from limnopulse_api.api.v1.schemas.common import ErrorResponse
from limnopulse_api.api.v2.dependencies import (
    CalibrationReaderDep,
    DeviceComponentRepositoryDep,
    HealthEvidenceReaderDep,
    IntegrationRepositoryDep,
)
from limnopulse_api.api.v2.routers.integration_lifecycle import IntegrationAccountPathId
from limnopulse_api.api.v2.schemas.common import V2_ERROR_RESPONSES
from limnopulse_api.api.v2.schemas.components import V2ComponentPathId
from limnopulse_api.api.v2.schemas.devices import V2DevicePathId
from limnopulse_api.api.v2.schemas.health import (
    V2ComponentHealthResponse,
    V2ConnectorHealthResponse,
    V2DeviceHealthResponse,
)
from limnopulse_api.api.v2.telemetry_dependencies import ClockDep, LiveObservationReaderDep
from limnopulse_api.services.health import HealthService
from limnopulse_core.core.errors import NotFoundError
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.roles import READ_ROLES

router = APIRouter(
    prefix="/tenants/{tenant_id}", tags=["v2-health"], route_class=_RedactedValidationRoute
)
ReadAccess = Annotated[TenantAccess, Depends(require_tenant_role(*READ_ROLES))]

_RESPONSES: dict[int | str, dict[str, object]] = {
    403: {"model": ErrorResponse},
    **{code: V2_ERROR_RESPONSES[code] for code in (404, 503)},
}


def get_health_service(
    _access: ReadAccess,
    components: DeviceComponentRepositoryDep,
    integrations: IntegrationRepositoryDep,
    evidence: HealthEvidenceReaderDep,
    calibrations: CalibrationReaderDep,
    observations: LiveObservationReaderDep,
    clock: ClockDep,
) -> HealthService:
    return HealthService(
        components=components,
        integrations=integrations,
        evidence=evidence,
        calibrations=calibrations,
        observations=observations,
        clock=clock,
    )


HealthServiceDep = Annotated[HealthService, Depends(get_health_service)]


@router.get(
    "/components/{component_id}/health",
    response_model=V2ComponentHealthResponse,
    responses=_RESPONSES,
)
async def get_component_health(
    tenant_id: str, component_id: V2ComponentPathId, service: HealthServiceDep
) -> V2ComponentHealthResponse:
    try:
        report = await service.component_health(tenant_id, component_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    return V2ComponentHealthResponse.from_report(report)


@router.get(
    "/devices/{device_id}/health", response_model=V2DeviceHealthResponse, responses=_RESPONSES
)
async def get_device_health(
    tenant_id: str, device_id: V2DevicePathId, service: HealthServiceDep
) -> V2DeviceHealthResponse:
    try:
        report = await service.device_health(tenant_id, device_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    return V2DeviceHealthResponse.from_report(report)


@router.get(
    "/integration-accounts/{integration_account_id}/health",
    response_model=V2ConnectorHealthResponse,
    responses=_RESPONSES,
)
async def get_integration_account_health(
    tenant_id: str,
    integration_account_id: IntegrationAccountPathId,
    service: HealthServiceDep,
) -> V2ConnectorHealthResponse:
    try:
        assessment = await service.connector_health(tenant_id, integration_account_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    return V2ConnectorHealthResponse.from_domain(assessment)
