from collections.abc import Awaitable
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import AfterValidator

from limnopulse_api.api.dependencies import DeviceCredentialServiceDep, require_tenant_role
from limnopulse_api.api.redacted_validation import _RedactedValidationRoute
from limnopulse_api.api.v1.schemas.common import ErrorResponse
from limnopulse_api.api.v2.schemas.common import V2_ERROR_RESPONSES, IdempotencyKeyHeader
from limnopulse_api.api.v2.schemas.device_credentials import (
    AUDIT_CURSOR_PATTERN,
    DeviceCredentialListResponse,
    DeviceCredentialRequest,
    DeviceCredentialResponse,
    ProviderAuditEventPageResponse,
    ProvisioningCommandResponse,
)
from limnopulse_api.services.device_credentials import (
    CredentialRequestRejected,
    ProviderNotProvisionedByCommand,
    ProvisioningQueueUnavailable,
    user_actor,
)
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.device_credentials import CREDENTIAL_ID_PREFIX
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.ids import require_canonical_id
from limnopulse_core.domain.provisioning import COMMAND_ID_PREFIX
from limnopulse_core.domain.roles import READ_ROLES, WRITE_ROLES
from limnopulse_core.repositories.device_credentials import ProvisioningConflict
from limnopulse_core.repositories.provider_audit import (
    DEFAULT_PROVIDER_AUDIT_PAGE,
    MAX_PROVIDER_AUDIT_PAGE,
)
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandRecord

INTEGRATION_PROVIDER_CONFLICT = "integration_provider"
COMMAND_ROUTE_NAME = "get_provisioning_command"

router = APIRouter(
    prefix="/tenants/{tenant_id}/device-integrations/{device_integration_id}",
    tags=["v2-device-credentials"],
    route_class=_RedactedValidationRoute,
)

DeviceIntegrationPathId = Annotated[
    str, Path(), AfterValidator(lambda value: require_canonical_id(value, "di"))
]
CredentialPathId = Annotated[
    str, Path(), AfterValidator(lambda value: require_canonical_id(value, CREDENTIAL_ID_PREFIX))
]
CommandPathId = Annotated[
    str, Path(), AfterValidator(lambda value: require_canonical_id(value, COMMAND_ID_PREFIX))
]
AuditCursorQuery = Annotated[str | None, Query(pattern=AUDIT_CURSOR_PATTERN)]
AuditLimitQuery = Annotated[int, Query(ge=1, le=MAX_PROVIDER_AUDIT_PAGE)]
TenantReaderDep = Annotated[TenantAccess, Depends(require_tenant_role(*tuple(READ_ROLES)))]
TenantWriterDep = Annotated[TenantAccess, Depends(require_tenant_role(*tuple(WRITE_ROLES)))]
_RESPONSES: dict[int | str, dict[str, object]] = {
    403: {"model": ErrorResponse},
    **V2_ERROR_RESPONSES,
}


async def _run[ResultT](call: Awaitable[ResultT]) -> ResultT:
    try:
        return await call
    except ProvisioningConflict as exc:
        raise HTTPException(status_code=409, detail=exc.reason.value) from exc
    except ProviderNotProvisionedByCommand as exc:
        raise HTTPException(status_code=409, detail=INTEGRATION_PROVIDER_CONFLICT) from exc
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="not found") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail="conflict") from exc
    except CredentialRequestRejected as exc:
        raise HTTPException(status_code=422, detail="invalid request") from exc
    except ProvisioningQueueUnavailable as exc:
        raise HTTPException(status_code=503, detail="service unavailable") from exc


def _accepted(request: Request, record: ProvisioningCommandRecord) -> JSONResponse:
    location = request.url_for(
        COMMAND_ROUTE_NAME,
        tenant_id=record.tenant_id,
        device_integration_id=record.device_integration_id,
        command_id=record.command_id,
    )
    return JSONResponse(
        content=ProvisioningCommandResponse.from_record(record).model_dump(mode="json"),
        status_code=status.HTTP_202_ACCEPTED,
        headers={"Location": location.path},
    )


@router.post(
    "/credentials",
    response_model=ProvisioningCommandResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses=_RESPONSES,
)
async def enroll_device_credential(
    tenant_id: str,
    device_integration_id: DeviceIntegrationPathId,
    payload: DeviceCredentialRequest,
    idempotency_key: IdempotencyKeyHeader,
    request: Request,
    access: TenantWriterDep,
    service: DeviceCredentialServiceDep,
) -> JSONResponse:
    record = await _run(
        service.enroll(
            tenant_id,
            device_integration_id,
            payload.csr_pem,
            idempotency_key=idempotency_key,
            actor=user_actor(access.principal.cognito_sub),
        )
    )
    return _accepted(request, record)


@router.get("/credentials", response_model=DeviceCredentialListResponse, responses=_RESPONSES)
async def list_device_credentials(
    tenant_id: str,
    device_integration_id: DeviceIntegrationPathId,
    _access: TenantReaderDep,
    service: DeviceCredentialServiceDep,
) -> DeviceCredentialListResponse:
    credentials = await _run(service.list_credentials(tenant_id, device_integration_id))
    return DeviceCredentialListResponse(
        items=[DeviceCredentialResponse.from_domain(item) for item in credentials]
    )


@router.post(
    "/credentials/{credential_id}/rotations",
    response_model=ProvisioningCommandResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses=_RESPONSES,
)
async def rotate_device_credential(
    tenant_id: str,
    device_integration_id: DeviceIntegrationPathId,
    credential_id: CredentialPathId,
    payload: DeviceCredentialRequest,
    idempotency_key: IdempotencyKeyHeader,
    request: Request,
    access: TenantWriterDep,
    service: DeviceCredentialServiceDep,
) -> JSONResponse:
    record = await _run(
        service.rotate(
            tenant_id,
            device_integration_id,
            credential_id,
            payload.csr_pem,
            idempotency_key=idempotency_key,
            actor=user_actor(access.principal.cognito_sub),
        )
    )
    return _accepted(request, record)


@router.get(
    "/provisioning-commands/{command_id}",
    name=COMMAND_ROUTE_NAME,
    response_model=ProvisioningCommandResponse,
    responses=_RESPONSES,
)
async def get_provisioning_command(
    tenant_id: str,
    device_integration_id: DeviceIntegrationPathId,
    command_id: CommandPathId,
    _access: TenantReaderDep,
    service: DeviceCredentialServiceDep,
) -> ProvisioningCommandResponse:
    record = await _run(service.get_command(tenant_id, device_integration_id, command_id))
    return ProvisioningCommandResponse.from_record(record)


@router.get("/audit-events", response_model=ProviderAuditEventPageResponse, responses=_RESPONSES)
async def list_provider_audit_events(
    tenant_id: str,
    device_integration_id: DeviceIntegrationPathId,
    _access: TenantWriterDep,
    service: DeviceCredentialServiceDep,
    after: AuditCursorQuery = None,
    limit: AuditLimitQuery = DEFAULT_PROVIDER_AUDIT_PAGE,
) -> ProviderAuditEventPageResponse:
    page = await _run(
        service.list_audit_events(tenant_id, device_integration_id, after=after, limit=limit)
    )
    return ProviderAuditEventPageResponse.from_page(page)
