from typing import Protocol

from limnopulse_core.adapters.dynamodb_v2 import account_scoped_identity_hash
from limnopulse_core.domain.devices_v2 import ComponentStatus, DeviceV2
from limnopulse_core.domain.ids import default_component_id_for_legacy_device
from limnopulse_core.domain.ingestion import (
    AuthenticatedSource,
    IngestObservationBatch,
    IngressAdmission,
    IngressAdmissionDenied,
    IngressDefer,
    IngressDenial,
    IngressEnvelope,
    IngressFence,
    TrustedIngress,
    admitted_device,
    build_trusted_context,
    resolve_component_selectors,
    trusted_integration,
)
from limnopulse_core.domain.integrations import DeviceIntegration, IntegrationAccount
from limnopulse_core.domain.telemetry_v2 import SourceObservation
from limnopulse_core.repositories.ingestion import ConsistentDeviceReader, ExternalIdentityResolver
from limnopulse_core.repositories.v2_contracts import ComponentReader


class IntegrationAccountReader(Protocol):
    """The one `IntegrationRepository` read the mapping needs (consistent in the adapter)."""

    async def get_integration_account(
        self, tenant_id: str, integration_account_id: str
    ) -> IntegrationAccount | None: ...


class TrustedMappingService:
    def __init__(
        self,
        *,
        resolver: ExternalIdentityResolver,
        integrations: IntegrationAccountReader,
        devices: ConsistentDeviceReader,
        components: ComponentReader,
    ) -> None:
        self.resolver = resolver
        self.integrations = integrations
        self.devices = devices
        self.components = components

    async def admit(
        self, source: AuthenticatedSource, batch: IngestObservationBatch
    ) -> IngressAdmission | IngressDenial:
        identity_hash = account_scoped_identity_hash(
            source.provider_key, source.integration_account_id, batch.external_device_id
        )
        integration = await self.resolver.resolve_external_identity(
            source.provider_key, identity_hash
        )
        if integration is None:
            return IngressDenial(reason=IngressAdmissionDenied.IDENTITY_UNRESOLVED)
        if not _owned_by(integration, source):
            return IngressDenial(reason=IngressAdmissionDenied.INTEGRATION_MISMATCH)
        account = await self.integrations.get_integration_account(
            source.tenant_id, source.integration_account_id
        )
        device = await self.devices.get_device(
            integration.tenant_id, integration.device_id, consistent=True
        )
        verdict = admitted_device(source, integration, account, device)
        if isinstance(verdict, IngressAdmissionDenied):
            return IngressDenial(reason=verdict)
        return await self._resolve_components(source, batch, integration, verdict)

    async def fence(
        self, envelope: IngressEnvelope
    ) -> TrustedIngress | IngressFence | IngressDefer:
        integration = await self.resolver.resolve_external_identity(
            envelope.provider_key, envelope.external_identity_hash
        )
        account = await self.integrations.get_integration_account(
            envelope.tenant_id, envelope.integration_account_id
        )
        device = None
        if integration is not None and _matches_envelope(integration, envelope):
            device = await self.devices.get_device(
                integration.tenant_id, integration.device_id, consistent=True
            )
        verdict = trusted_integration(envelope, integration, account, device)
        if isinstance(verdict, IngressFence | IngressDefer):
            return verdict
        return TrustedIngress(
            context=build_trusted_context(envelope, verdict),
            observations=envelope.observations,
        )

    async def _resolve_components(
        self,
        source: AuthenticatedSource,
        batch: IngestObservationBatch,
        integration: DeviceIntegration,
        device: DeviceV2,
    ) -> IngressAdmission | IngressDenial:
        default_component_id = default_component_id_for_legacy_device(
            integration.tenant_id, integration.device_id
        )
        wanted = {item.component_id for item in batch.observations if item.component_id is not None}
        if any(item.component_id is None for item in batch.observations):
            wanted.add(default_component_id)
        active: set[str] = set()
        for component_id in sorted(wanted):
            component = await self.components.get_component(integration.tenant_id, component_id)
            if (
                component is not None
                and component.tenant_id == integration.tenant_id
                and component.device_id == integration.device_id
                and component.status == ComponentStatus.ACTIVE
            ):
                active.add(component_id)
        resolved = resolve_component_selectors(
            batch.observations,
            default_component_id=default_component_id,
            active_component_ids=active,
        )
        if isinstance(resolved, IngressDenial):
            return resolved
        observations = tuple(
            SourceObservation.model_validate(
                {**item.model_dump(mode="json"), "component_id": component_id}
            )
            for item, component_id in zip(batch.observations, resolved, strict=True)
        )
        return IngressAdmission(
            source=source,
            device_integration=integration,
            device=device,
            observations=observations,
        )


def _owned_by(integration: DeviceIntegration, source: AuthenticatedSource) -> bool:
    return (
        integration.tenant_id,
        integration.integration_account_id,
        integration.provider_key,
    ) == (source.tenant_id, source.integration_account_id, source.provider_key)


def _matches_envelope(integration: DeviceIntegration, envelope: IngressEnvelope) -> bool:
    return (
        integration.tenant_id,
        integration.integration_account_id,
        integration.provider_key,
        integration.device_integration_id,
        integration.device_id,
    ) == (
        envelope.tenant_id,
        envelope.integration_account_id,
        envelope.provider_key,
        envelope.device_integration_id,
        envelope.device_id,
    )
