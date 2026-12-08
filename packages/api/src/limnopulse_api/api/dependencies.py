from collections.abc import Awaitable, Callable
from typing import Annotated, Any

from fastapi import Depends, HTTPException, Request

from limnopulse_api.adapters.dynamodb_v1_pond_device_projection import (
    DynamoV1PondDeviceProjection,
)
from limnopulse_api.auth.providers import build_auth_provider
from limnopulse_api.repositories.alert_events import AlertEventRepository
from limnopulse_api.repositories.alerts import AlertRuleRepository
from limnopulse_api.repositories.domain import DomainRepository
from limnopulse_api.repositories.notification_preferences import (
    NotificationPreferenceRepository,
)
from limnopulse_api.repositories.telegram_bindings import TelegramBindingRepository
from limnopulse_api.repositories.v1_pond_device_projection import V1PondDeviceProjection
from limnopulse_api.services.cognito_identity import CognitoIdentityVerifier
from limnopulse_api.services.device_credentials import (
    DeviceCredentialService,
    ProvisioningCommandPublisher,
)
from limnopulse_api.services.memberships import MembershipService
from limnopulse_api.services.telegram_bindings import TelegramBindingService
from limnopulse_core.auth.models import Principal
from limnopulse_core.core.errors import AuthError
from limnopulse_core.domain.entities import TenantAccess
from limnopulse_core.domain.roles import READ_ROLES, TenantRole
from limnopulse_core.repositories.ingestion import (
    IngestCredentialRepository,
    IntegrationLifecycleRepository,
)
from limnopulse_core.services.device_provisioning import (
    DeviceProvisioningService,
    ProvisioningStore,
)
from limnopulse_core.services.provider_identity_naming import ProviderIdentityNaming


async def get_current_principal(request: Request) -> Principal:
    provider = getattr(request.app.state, "auth_provider", None)
    if provider is None:
        settings = _get_state_dependency(request, "settings")
        cache = getattr(request.app.state, "cache_repository", None)
        provider = build_auth_provider(settings, cache=cache)
        request.app.state.auth_provider = provider
    try:
        return await provider.authenticate(request)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail="authentication required") from exc


PrincipalDep = Annotated[Principal, Depends(get_current_principal)]


def _get_state_dependency(request: Request, attribute_name: str) -> Any:
    try:
        return getattr(request.app.state, attribute_name)
    except AttributeError as exc:
        raise HTTPException(status_code=503, detail="service unavailable") from exc


def get_domain_repository(request: Request) -> DomainRepository:
    repository: DomainRepository = _get_state_dependency(request, "domain_repository")
    return repository


_V1_PROJECTION_STATE = (
    "site_asset_repository",
    "device_component_repository",
    "integration_repository",
    "deployment_repository",
)


def get_v1_pond_device_projection(request: Request) -> V1PondDeviceProjection:
    repositories = [getattr(request.app.state, name, None) for name in _V1_PROJECTION_STATE]
    if any(repository is None for repository in repositories):
        raise HTTPException(status_code=503, detail="service unavailable")
    site_assets = repositories[0]
    table_name = getattr(site_assets, "table_name", None)
    client = getattr(site_assets, "client", None)
    if table_name is None or client is None:
        raise HTTPException(status_code=503, detail="service unavailable")
    return DynamoV1PondDeviceProjection(table_name=table_name, client=client)


def get_ingest_credential_repository(request: Request) -> IngestCredentialRepository:
    repository: IngestCredentialRepository = _get_state_dependency(
        request, "ingest_credential_repository"
    )
    return repository


def get_integration_lifecycle_repository(request: Request) -> IntegrationLifecycleRepository:
    repository: IntegrationLifecycleRepository = _get_state_dependency(
        request, "integration_lifecycle_repository"
    )
    return repository


def get_device_provisioning_store(request: Request) -> ProvisioningStore:
    store: ProvisioningStore = _get_state_dependency(request, "device_provisioning_repository")
    return store


def get_provisioning_command_publisher(request: Request) -> ProvisioningCommandPublisher | None:
    publisher: ProvisioningCommandPublisher | None = getattr(
        request.app.state, "provisioning_command_publisher", None
    )
    return publisher


def get_provider_identity_naming(request: Request) -> ProviderIdentityNaming | None:
    naming: ProviderIdentityNaming | None = getattr(
        request.app.state, "provider_identity_naming", None
    )
    return naming


ProvisioningStoreDep = Annotated[ProvisioningStore, Depends(get_device_provisioning_store)]
ProvisioningCommandPublisherDep = Annotated[
    ProvisioningCommandPublisher | None, Depends(get_provisioning_command_publisher)
]
ProviderIdentityNamingDep = Annotated[
    ProviderIdentityNaming | None, Depends(get_provider_identity_naming)
]


def get_device_credential_service(
    store: ProvisioningStoreDep, publisher: ProvisioningCommandPublisherDep
) -> DeviceCredentialService:
    return DeviceCredentialService(DeviceProvisioningService(store), publisher)


DeviceCredentialServiceDep = Annotated[
    DeviceCredentialService, Depends(get_device_credential_service)
]


def get_membership_service(request: Request) -> MembershipService:
    service: MembershipService = _get_state_dependency(request, "membership_service")
    return service


def get_alert_rule_repository(request: Request) -> AlertRuleRepository:
    repository: AlertRuleRepository = _get_state_dependency(request, "alert_rule_repository")
    return repository


def get_alert_event_repository(request: Request) -> AlertEventRepository:
    repository: AlertEventRepository = _get_state_dependency(request, "alert_event_repository")
    return repository


def get_notification_preference_repository(
    request: Request,
) -> NotificationPreferenceRepository:
    repository: NotificationPreferenceRepository = _get_state_dependency(
        request, "notification_preference_repository"
    )
    return repository


def get_cognito_identity_verifier(request: Request) -> CognitoIdentityVerifier | None:
    return getattr(request.app.state, "cognito_identity_verifier", None)


def get_telegram_binding_repository(request: Request) -> TelegramBindingRepository | None:
    return getattr(request.app.state, "telegram_binding_repository", None)


def get_telegram_binding_service(request: Request) -> TelegramBindingService:
    service: TelegramBindingService = _get_state_dependency(request, "telegram_binding_service")
    return service


DomainRepositoryDep = Annotated[DomainRepository, Depends(get_domain_repository)]
V1PondDeviceProjectionDep = Annotated[
    V1PondDeviceProjection, Depends(get_v1_pond_device_projection)
]
AlertRuleRepositoryDep = Annotated[AlertRuleRepository, Depends(get_alert_rule_repository)]
AlertEventRepositoryDep = Annotated[AlertEventRepository, Depends(get_alert_event_repository)]
NotificationPreferenceRepositoryDep = Annotated[
    NotificationPreferenceRepository,
    Depends(get_notification_preference_repository),
]
CognitoIdentityVerifierDep = Annotated[
    CognitoIdentityVerifier | None,
    Depends(get_cognito_identity_verifier),
]
TelegramBindingRepositoryDep = Annotated[
    TelegramBindingRepository | None,
    Depends(get_telegram_binding_repository),
]
TelegramBindingServiceDep = Annotated[
    TelegramBindingService,
    Depends(get_telegram_binding_service),
]
MembershipServiceDep = Annotated[MembershipService, Depends(get_membership_service)]


async def require_tenant_access(
    tenant_id: str,
    principal: PrincipalDep,
    membership_service: MembershipServiceDep,
) -> TenantAccess:
    membership = await membership_service.get_active_membership(principal.cognito_sub, tenant_id)
    if membership is None:
        raise HTTPException(status_code=403, detail="tenant access denied")
    return TenantAccess(principal=principal, membership=membership)


TenantAccessDep = Annotated[TenantAccess, Depends(require_tenant_access)]


def require_tenant_role(
    *allowed_roles: TenantRole,
) -> Callable[[TenantAccess], Awaitable[TenantAccess]]:
    async def dependency(access: TenantAccessDep) -> TenantAccess:
        if access.membership.role not in allowed_roles:
            raise HTTPException(status_code=403, detail="tenant access denied")
        return access

    return dependency


def require_tenant_read_access() -> Callable[[TenantAccess], Awaitable[TenantAccess]]:
    return require_tenant_role(*tuple(READ_ROLES))
