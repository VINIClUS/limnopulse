import json
from collections.abc import Sequence
from typing import Protocol

from limnopulse_core.adapters.dynamodb_v2 import (
    account_scoped_identity_hash,
    external_identity_hash,
)
from limnopulse_core.domain.devices_v2 import ComponentStatus, DeviceV2
from limnopulse_core.domain.ids import default_component_id_for_legacy_device
from limnopulse_core.domain.ingestion import (
    INGRESS_ENVELOPE_SCHEMA,
    AuthenticatedSource,
    CertificateGuard,
    IngestObservationBatch,
    IngestSourceObservation,
    IngressAdmission,
    IngressAdmissionDenied,
    IngressDefer,
    IngressDenial,
    IngressEnvelope,
    IngressFence,
    IngressFenceReason,
    ProviderAdmission,
    ProviderAdmitted,
    ProviderObservationBatch,
    ProviderPayloadRejection,
    ProviderPending,
    ProviderRejected,
    TrustedIngress,
    admitted_device,
    admitted_provider_integration,
    bounded_excerpt,
    build_trusted_context,
    carries_ownership_field,
    health_metric_key,
    resolve_component_selectors,
    transport_for_provider,
    trusted_integration,
)
from limnopulse_core.domain.integrations import DeviceIntegration, IntegrationAccount
from limnopulse_core.domain.provider_ingress import (
    ProviderIngressMessage,
    ProviderStream,
    normalize_principal,
    provider_ingress_id,
)
from limnopulse_core.domain.telemetry_v2 import NormalizationVersions, SourceObservation
from limnopulse_core.repositories.ingestion import (
    ConsistentDeviceReader,
    ExternalIdentityResolver,
    ProviderCredentialReader,
)
from limnopulse_core.repositories.v2_contracts import ComponentReader
from limnopulse_core.services.provider_identity_naming import ProviderIdentityNaming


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
        resolved = await _resolve_component_ids(self.components, integration, batch.observations)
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


def provider_identity_hash(naming: ProviderIdentityNaming, device_integration_id: str) -> str:
    return external_identity_hash(naming.provider_key, naming.identity_name(device_integration_id))


async def _resolve_component_ids(
    components: ComponentReader,
    integration: DeviceIntegration,
    observations: Sequence[IngestSourceObservation],
) -> tuple[str, ...] | IngressDenial:
    default_component_id = default_component_id_for_legacy_device(
        integration.tenant_id, integration.device_id
    )
    wanted = {item.component_id for item in observations if item.component_id is not None}
    if any(item.component_id is None for item in observations):
        wanted.add(default_component_id)
    active: set[str] = set()
    for component_id in sorted(wanted):
        component = await components.get_component(integration.tenant_id, component_id)
        if (
            component is not None
            and component.tenant_id == integration.tenant_id
            and component.device_id == integration.device_id
            and component.status == ComponentStatus.ACTIVE
        ):
            active.add(component_id)
    return resolve_component_selectors(
        observations, default_component_id=default_component_id, active_component_ids=active
    )


class ProviderIngressMapping:
    def __init__(
        self,
        *,
        naming: ProviderIdentityNaming,
        resolver: ExternalIdentityResolver,
        integrations: IntegrationAccountReader,
        devices: ConsistentDeviceReader,
        components: ComponentReader,
        bindings: ProviderCredentialReader,
    ) -> None:
        self.naming = naming
        self.resolver = resolver
        self.integrations = integrations
        self.devices = devices
        self.components = components
        self.bindings = bindings
        source_type = transport_for_provider(naming.provider_key)
        if source_type is None:
            raise ValueError("the identity naming's provider key has no transport")
        self.source_type = source_type

    def ingress_id(self, message: ProviderIngressMessage) -> str:
        return provider_ingress_id(
            self.naming.provider_key, message.device_integration_id, message.payload()
        )

    async def admit(self, message: ProviderIngressMessage) -> ProviderAdmission:
        principal = normalize_principal(message.principal_id)
        verdict = await self._verdict(message, principal)
        if isinstance(verdict, IngressAdmissionDenied):
            return ProviderRejected(reason=verdict)
        if isinstance(verdict, ProviderPending):
            return verdict
        if isinstance(principal, IngressAdmissionDenied):
            return ProviderRejected(reason=principal)
        return await self._admit_payload(message, verdict, principal)

    def _client_id_matches(self, message: ProviderIngressMessage) -> bool:
        try:
            expected = self.naming.identity_name(message.device_integration_id)
        except ValueError:
            return False
        return message.client_id == expected

    async def _verdict(
        self, message: ProviderIngressMessage, principal: str | IngressAdmissionDenied
    ) -> DeviceIntegration | IngressAdmissionDenied | ProviderPending:
        provider_key = self.naming.provider_key
        device_integration_id = message.device_integration_id
        if not self._client_id_matches(message):
            return IngressAdmissionDenied.INTEGRATION_MISMATCH
        credential = (
            None
            if isinstance(principal, IngressAdmissionDenied)
            else await self.bindings.get_bound_credential(provider_key, principal)
        )
        integration = await self.resolver.resolve_external_identity(
            provider_key, provider_identity_hash(self.naming, device_integration_id)
        )
        account = None
        device = None
        if (
            integration is not None
            and integration.device_integration_id == device_integration_id
            and integration.provider_key == provider_key
        ):
            account = await self.integrations.get_integration_account(
                integration.tenant_id, integration.integration_account_id
            )
            device = await self.devices.get_device(
                integration.tenant_id, integration.device_id, consistent=True
            )
        return admitted_provider_integration(
            device_integration_id=device_integration_id,
            provider_key=provider_key,
            client_id_matches=True,
            integration=integration,
            account=account,
            device=device,
            principal=principal,
            credential=credential,
            received_at=message.received_at(),
        )

    async def _admit_payload(
        self, message: ProviderIngressMessage, integration: DeviceIntegration, fingerprint: str
    ) -> ProviderAdmitted | ProviderPayloadRejection:
        payload = message.payload()
        ingress_id = provider_ingress_id(
            self.naming.provider_key, integration.device_integration_id, payload
        )

        def rejected(reason: IngressFenceReason, source: object) -> ProviderPayloadRejection:
            excerpt, truncated = bounded_excerpt(source)
            return ProviderPayloadRejection(
                ingress_id=ingress_id,
                tenant_id=integration.tenant_id,
                integration_account_id=integration.integration_account_id,
                provider_key=integration.provider_key,
                external_identity_hash=integration.external_identity_hash,
                device_integration_id=integration.device_integration_id,
                device_id=integration.device_id,
                source_type=self.source_type,
                received_at=message.received_at(),
                reason=reason,
                excerpt_json=excerpt,
                truncated=truncated,
            )

        try:
            document: object = json.loads(payload.decode("utf-8"))
        except (ValueError, RecursionError):
            return rejected(
                IngressFenceReason.PAYLOAD_INVALID, payload.decode("utf-8", errors="replace")
            )
        if carries_ownership_field(document):
            return rejected(IngressFenceReason.PAYLOAD_OWNERSHIP_FIELD, document)
        try:
            batch = ProviderObservationBatch.model_validate_json(payload)
        except ValueError:
            return rejected(IngressFenceReason.PAYLOAD_INVALID, document)
        resolved = await _resolve_component_ids(self.components, integration, batch.observations)
        if isinstance(resolved, IngressDenial):
            return rejected(IngressFenceReason.PAYLOAD_INVALID, document)
        try:
            observations = tuple(
                SourceObservation.model_validate(
                    {
                        **item.model_dump(mode="json"),
                        "component_id": component_id,
                        "metric_key": health_metric_key(item.metric_key)
                        if message.stream == ProviderStream.HEALTH
                        else item.metric_key,
                    }
                )
                for item, component_id in zip(batch.observations, resolved, strict=True)
            )
        except ValueError:
            return rejected(IngressFenceReason.PAYLOAD_INVALID, document)
        envelope = IngressEnvelope.model_validate(
            {
                "schema": INGRESS_ENVELOPE_SCHEMA,
                "ingress_id": ingress_id,
                "tenant_id": integration.tenant_id,
                "integration_account_id": integration.integration_account_id,
                "provider_key": integration.provider_key,
                "external_identity_hash": integration.external_identity_hash,
                "device_integration_id": integration.device_integration_id,
                "device_id": integration.device_id,
                "source_type": self.source_type,
                "received_at": message.received_at(),
                "mapping_versions": NormalizationVersions(),
                "observations": observations,
            }
        )
        return ProviderAdmitted(
            envelope=envelope,
            trusted=TrustedIngress(
                context=build_trusted_context(envelope, integration),
                observations=envelope.observations,
            ),
            certificate=CertificateGuard(
                provider_key=integration.provider_key,
                certificate_fingerprint=fingerprint,
                device_integration_id=integration.device_integration_id,
            ),
        )
