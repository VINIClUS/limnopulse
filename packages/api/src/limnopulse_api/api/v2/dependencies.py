from typing import Annotated, Any

from fastapi import Depends, HTTPException, Request

from limnopulse_api.services.cognito_identity import VerifiedEmailReader
from limnopulse_api.services.memberships import MembershipService
from limnopulse_api.services.notification_inbox import (
    NotificationInboxService,
    SubscriberDirectory,
)
from limnopulse_core.repositories.calibrations import CalibrationReader, CalibrationRepository
from limnopulse_core.repositories.health_evidence import HealthEvidenceReader
from limnopulse_core.repositories.v2_contracts import (
    ComponentReader,
    DeploymentRepository,
    DeviceComponentRepository,
    DeviceReader,
    IntegrationRepository,
    SiteAssetReader,
    SiteAssetRepository,
)


def _get_state_dependency(request: Request, attribute_name: str) -> Any:
    value = getattr(request.app.state, attribute_name, None)
    if value is None:
        raise HTTPException(status_code=503, detail="service unavailable")
    return value


def get_site_asset_repository(request: Request) -> SiteAssetRepository:
    repository: SiteAssetRepository = _get_state_dependency(request, "site_asset_repository")
    return repository


def get_site_asset_reader(request: Request) -> SiteAssetReader:
    reader: SiteAssetReader = _get_state_dependency(request, "site_asset_repository")
    return reader


def get_device_component_repository(request: Request) -> DeviceComponentRepository:
    repository: DeviceComponentRepository = _get_state_dependency(
        request, "device_component_repository"
    )
    return repository


def get_device_reader(request: Request) -> DeviceReader:
    reader: DeviceReader = _get_state_dependency(request, "device_component_repository")
    return reader


def get_component_reader(request: Request) -> ComponentReader:
    reader: ComponentReader = _get_state_dependency(request, "device_component_repository")
    return reader


def get_calibration_repository(request: Request) -> CalibrationRepository:
    repository: CalibrationRepository = _get_state_dependency(request, "calibration_repository")
    return repository


def get_integration_repository(request: Request) -> IntegrationRepository:
    repository: IntegrationRepository = _get_state_dependency(request, "integration_repository")
    return repository


def get_deployment_repository(request: Request) -> DeploymentRepository:
    repository: DeploymentRepository = _get_state_dependency(request, "deployment_repository")
    return repository


def get_health_evidence_reader(request: Request) -> HealthEvidenceReader:
    reader: HealthEvidenceReader = _get_state_dependency(request, "health_evidence_reader")
    return reader


def get_notification_inbox_service(request: Request) -> NotificationInboxService:
    memberships: MembershipService = _get_state_dependency(request, "membership_service")
    emails: VerifiedEmailReader = _get_state_dependency(request, "cognito_identity_verifier")
    directory: SubscriberDirectory = _get_state_dependency(request, "subscriber_directory")
    return NotificationInboxService(memberships, emails, directory)


NotificationInboxServiceDep = Annotated[
    NotificationInboxService, Depends(get_notification_inbox_service)
]
SiteAssetRepositoryDep = Annotated[SiteAssetRepository, Depends(get_site_asset_repository)]
SiteAssetReaderDep = Annotated[SiteAssetReader, Depends(get_site_asset_reader)]
DeviceComponentRepositoryDep = Annotated[
    DeviceComponentRepository,
    Depends(get_device_component_repository),
]
DeviceReaderDep = Annotated[DeviceReader, Depends(get_device_reader)]
ComponentReaderDep = Annotated[ComponentReader, Depends(get_component_reader)]
CalibrationRepositoryDep = Annotated[CalibrationRepository, Depends(get_calibration_repository)]
IntegrationRepositoryDep = Annotated[IntegrationRepository, Depends(get_integration_repository)]
HealthEvidenceReaderDep = Annotated[HealthEvidenceReader, Depends(get_health_evidence_reader)]
CalibrationReaderDep = Annotated[CalibrationReader, Depends(get_calibration_repository)]
DeploymentRepositoryDep = Annotated[DeploymentRepository, Depends(get_deployment_repository)]
