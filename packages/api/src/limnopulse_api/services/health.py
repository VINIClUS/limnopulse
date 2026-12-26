import asyncio
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from limnopulse_core.core.errors import NotFoundError, TelemetryQueryError
from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import (
    CapabilityAvailability,
    CapabilityDeclaration,
    DeviceComponent,
)
from limnopulse_core.domain.health import (
    CURRENT_HEALTH_POLICY,
    ComponentHealthAssessment,
    ComponentHealthEvidence,
    ConnectorHealthAssessment,
    ConnectorHealthEvidence,
    DeviceHealthAssessment,
    DeviceHealthEvidence,
    EvidenceCompleteness,
    HealthPolicy,
    HealthReasonCode,
    assess_component,
    assess_connector,
    assess_device,
    derive_capability_availability,
)
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.telemetry_v2 import StoredObservation
from limnopulse_core.repositories.calibrations import CalibrationReader
from limnopulse_core.repositories.health_evidence import (
    DeviceDurableEvidence,
    HealthEvidenceReader,
)
from limnopulse_core.repositories.telemetry_v2 import LiveObservationReader, ObservationSelector
from limnopulse_core.repositories.v2_contracts import (
    DeviceComponentRepository,
    IntegrationRepository,
)

DEVICE_CLOCK_MARGIN = timedelta(hours=12)
EXPECTED_CADENCE = timedelta(minutes=5)
ROW_HEADROOM = 2
MAX_WINDOW_ROWS = 10_000
MAX_CONCURRENT_CALIBRATION_READS = 8
_COMPLETENESS_REASONS = {
    HealthReasonCode.EVIDENCE_UNAVAILABLE: EvidenceCompleteness.UNAVAILABLE,
    HealthReasonCode.EVIDENCE_TRUNCATED: EvidenceCompleteness.TRUNCATED,
}
_COMPLETENESS_ORDER = (
    EvidenceCompleteness.COMPLETE,
    EvidenceCompleteness.TRUNCATED,
    EvidenceCompleteness.UNAVAILABLE,
)


@dataclass(frozen=True)
class ObservationEvidence:
    completeness: EvidenceCompleteness
    by_component: Mapping[str, tuple[StoredObservation, ...]]


@dataclass(frozen=True)
class ComponentHealth:
    assessment: ComponentHealthAssessment
    completeness: EvidenceCompleteness


@dataclass(frozen=True)
class CapabilityHealth:
    declaration: CapabilityDeclaration
    availability: CapabilityAvailability


@dataclass(frozen=True)
class ComponentHealthReport:
    component: ComponentHealth
    capabilities: tuple[CapabilityHealth, ...]


@dataclass(frozen=True)
class DeviceHealthReport:
    assessment: DeviceHealthAssessment
    completeness: EvidenceCompleteness
    components: tuple[ComponentHealth, ...]


def window_row_limit(component_count: int, policy: HealthPolicy = CURRENT_HEALTH_POLICY) -> int:
    span = policy.evidence_window + DEVICE_CLOCK_MARGIN
    readings_per_metric = -(-span // EXPECTED_CADENCE) * ROW_HEADROOM
    rows = component_count * len(metric_catalog()) * readings_per_metric
    return max(1, min(MAX_WINDOW_ROWS, rows))


def split_observations(
    latest: Iterable[StoredObservation],
    window: Iterable[StoredObservation],
    component_ids: Iterable[str],
) -> dict[str, tuple[StoredObservation, ...]]:
    unique: dict[str, StoredObservation] = {}
    for item in (*latest, *window):
        unique.setdefault(item.event_id, item)
    found: dict[str, list[StoredObservation]] = {item: [] for item in component_ids}
    for item in unique.values():
        if item.component_id in found:
            found[item.component_id].append(item)
    return {component_id: tuple(items) for component_id, items in found.items()}


def _with_completeness(
    assessment: ComponentHealthAssessment, gathered: EvidenceCompleteness
) -> ComponentHealth:
    reported = (
        _COMPLETENESS_REASONS[reason.code]
        for reason in assessment.reasons
        if reason.code in _COMPLETENESS_REASONS
    )
    return ComponentHealth(assessment=assessment, completeness=next(reported, gathered))


class HealthService:
    def __init__(
        self,
        *,
        components: DeviceComponentRepository,
        integrations: IntegrationRepository,
        evidence: HealthEvidenceReader,
        calibrations: CalibrationReader,
        observations: LiveObservationReader | None,
        clock: Callable[[], datetime],
        policy: HealthPolicy = CURRENT_HEALTH_POLICY,
    ) -> None:
        self.components = components
        self.integrations = integrations
        self.evidence = evidence
        self.calibrations = calibrations
        self.observations = observations
        self.clock = clock
        self.policy = policy

    async def component_health(self, tenant_id: str, component_id: str) -> ComponentHealthReport:
        now = self.clock()
        component = await self.components.get_component(tenant_id, component_id)
        if component is None:
            raise NotFoundError("component not found")
        declarations = await self.components.list_capabilities(tenant_id, component_id)
        _, (health,) = await self._assess_components(
            tenant_id,
            component.device_id,
            [component],
            ObservationSelector("component", component_id),
            now,
        )
        return ComponentHealthReport(
            component=health,
            capabilities=tuple(
                CapabilityHealth(
                    declaration=item,
                    availability=derive_capability_availability(item, health.assessment),
                )
                for item in declarations
            ),
        )

    async def device_health(self, tenant_id: str, device_id: str) -> DeviceHealthReport:
        now = self.clock()
        device = await self.components.get_device(tenant_id, device_id)
        if device is None:
            raise NotFoundError("device not found")
        components = await self.components.list_components(tenant_id, device_id)
        durable, assessed = await self._assess_components(
            tenant_id, device_id, components, ObservationSelector("device", device_id), now
        )
        mark = durable.device
        assessment = assess_device(
            DeviceHealthEvidence(
                device_id=device_id,
                status=device.status,
                last_received_at=None if mark is None else mark.last_received_at,
                components=tuple(item.assessment for item in assessed),
            ),
            evaluated_at=now,
            policy=self.policy,
        )
        return DeviceHealthReport(
            assessment=assessment,
            completeness=max(
                (item.completeness for item in assessed),
                key=_COMPLETENESS_ORDER.index,
                default=EvidenceCompleteness.COMPLETE,
            ),
            components=assessed,
        )

    async def connector_health(
        self, tenant_id: str, integration_account_id: str
    ) -> ConnectorHealthAssessment:
        now = self.clock()
        account = await self.integrations.get_integration_account(tenant_id, integration_account_id)
        if account is None:
            raise NotFoundError("integration account not found")
        marks = await self.evidence.read_connector_health(tenant_id, integration_account_id)
        return assess_connector(
            ConnectorHealthEvidence(
                integration_account_id=integration_account_id,
                account_status=account.status,
                marks=marks,
            ),
            evaluated_at=now,
            policy=self.policy,
        )

    async def _assess_components(
        self,
        tenant_id: str,
        device_id: str,
        components: Sequence[DeviceComponent],
        selector: ObservationSelector,
        now: datetime,
    ) -> tuple[DeviceDurableEvidence, tuple[ComponentHealth, ...]]:
        ids = tuple(item.component_id for item in components)
        durable = await self.evidence.read_device_evidence(tenant_id, device_id, ids)
        calibrations = await self._latest_calibrations(tenant_id, ids)
        observed = await self._observe(tenant_id, selector, ids, now)
        return durable, tuple(
            _with_completeness(
                assess_component(
                    self._component_evidence(component, durable, calibrations, observed),
                    evaluated_at=now,
                    policy=self.policy,
                ),
                observed.completeness,
            )
            for component in components
        )

    def _component_evidence(
        self,
        component: DeviceComponent,
        durable: DeviceDurableEvidence,
        calibrations: Mapping[str, tuple[CalibrationRecord, ...]],
        observed: ObservationEvidence,
    ) -> ComponentHealthEvidence:
        component_id = component.component_id
        mark = durable.components.get(component_id)
        probe = component.probe_profile
        return ComponentHealthEvidence(
            component_id=component_id,
            device_id=component.device_id,
            kind=component.kind,
            status=component.status,
            has_current_deployment=component_id in durable.deployed_component_ids,
            expected_metric_keys=() if probe is None else probe.measurement_metric_keys,
            last_received_at=None if mark is None else mark.last_received_at,
            observations=observed.by_component.get(component_id, ()),
            completeness=observed.completeness,
            calibrations=calibrations[component_id],
        )

    async def _latest_calibrations(
        self, tenant_id: str, component_ids: Sequence[str]
    ) -> dict[str, tuple[CalibrationRecord, ...]]:
        slots = asyncio.Semaphore(MAX_CONCURRENT_CALIBRATION_READS)

        async def read(component_id: str) -> tuple[CalibrationRecord, ...]:
            async with slots:
                return await self.calibrations.latest_calibrations(tenant_id, component_id)

        records = await asyncio.gather(*(read(item) for item in component_ids))
        return dict(zip(component_ids, records, strict=True))

    async def _observe(
        self,
        tenant_id: str,
        selector: ObservationSelector,
        component_ids: Sequence[str],
        now: datetime,
    ) -> ObservationEvidence:
        if not component_ids:
            return ObservationEvidence(EvidenceCompleteness.COMPLETE, {})
        if self.observations is None:
            return ObservationEvidence(EvidenceCompleteness.UNAVAILABLE, {})
        limit = window_row_limit(len(component_ids), self.policy)
        stop = now + DEVICE_CLOCK_MARGIN
        try:
            window, latest = await asyncio.gather(
                self.observations.query_observations(
                    tenant_id=tenant_id,
                    selector=selector,
                    metric_keys=None,
                    quality_states=None,
                    start=now - self.policy.evidence_window,
                    stop=stop,
                    limit=limit,
                ),
                self.observations.query_latest_live_observations(
                    tenant_id=tenant_id,
                    selector=selector,
                    start=now - self.policy.metric_memory,
                    stop=stop,
                ),
            )
        except TelemetryQueryError:
            return ObservationEvidence(EvidenceCompleteness.UNAVAILABLE, {})
        return ObservationEvidence(
            completeness=(
                EvidenceCompleteness.TRUNCATED
                if len(window) >= limit
                else EvidenceCompleteness.COMPLETE
            ),
            by_component=split_observations(latest, window, component_ids),
        )
