from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from limnopulse_core.domain.calibrations import CalibrationRecord
from limnopulse_core.domain.devices_v2 import (
    CapabilityAvailability,
    CapabilityDeclaration,
    CapabilityOperation,
    CapabilityProvenance,
    CapabilitySupport,
    CommandRiskClass,
    ComponentKind,
    ComponentStatus,
)
from limnopulse_core.domain.health import (
    ComponentHealthAssessment,
    ComponentHealthEvidence,
    EvidenceCompleteness,
    HealthAssessment,
    HealthDimension,
    HealthReasonCode,
    assess_component,
)
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.telemetry_v2 import (
    QualityFlag,
    QualityProvenance,
    QualityState,
    SourceType,
    StoredObservation,
    observation_event_id,
)
from limnopulse_workers.domain.telemetry_quality import classify_quality
from scripts.dev.sensor_sim import SimulationConfig, simulate

NOW = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
CADENCE = timedelta(minutes=5)
TENANT = "tnt_" + "1" * 32
DEVICE = "dev_" + "2" * 32
COMPONENT = "cmp_" + "3" * 32
ACCOUNT = "ia_" + "8" * 32
PROBE = "prb_" + "4" * 32
OXYGEN = "water.dissolved_oxygen"
SALINITY = "water.salinity"


def reading(
    age: timedelta,
    *,
    value: float = 6.0,
    metric_key: str = OXYGEN,
    state: QualityState = QualityState.VALID,
    replay: bool = False,
    received_age: timedelta | None = None,
    ingested_at: datetime = NOW,
    component_id: str = COMPONENT,
) -> StoredObservation:
    observed_at = NOW - age
    return StoredObservation(
        event_id=observation_event_id(TENANT, component_id, metric_key, observed_at),
        observed_at=observed_at,
        received_at=observed_at if received_age is None else NOW - received_age,
        ingested_at=ingested_at,
        metric_key=metric_key,
        value=value,
        canonical_unit="mg/L",
        site_id="site_" + "5" * 32,
        asset_id="ast_" + "6" * 32,
        device_id=DEVICE,
        component_id=component_id,
        probe_id=PROBE,
        deployment_id="dep_" + "7" * 32,
        quality_state=state,
        quality_flags=(QualityFlag.REPLAY,) if replay else (),
        quality_provenance=(QualityProvenance.SCHEMA_VALIDATION,),
        sequence=None,
        source_type=SourceType.MQTT,
    )


def with_observed_at(item: StoredObservation, observed_at: datetime) -> StoredObservation:
    event_id = observation_event_id(TENANT, item.component_id, item.metric_key, observed_at)
    return item.model_copy(update={"observed_at": observed_at, "event_id": event_id})


def simulated_readings(config: SimulationConfig) -> list[StoredObservation]:
    found: list[StoredObservation] = []
    for frame in simulate(config):
        for item in frame.readings:
            metric = metric_definition(item.metric_key)
            assert metric is not None
            quality = classify_quality(
                metric,
                float(item.value),
                observed_at=frame.observed_at,
                received_at=frame.received_at,
                replay=False,
            )
            stored = reading(
                NOW - frame.observed_at,
                value=float(item.value),
                metric_key=item.metric_key,
                state=quality.state,
                received_age=NOW - frame.received_at,
            )
            found.append(stored.model_copy(update={"quality_flags": quality.flags}))
    return found


def series(
    values: Sequence[float], *, metric_key: str = OXYGEN, latest: timedelta = timedelta(0)
) -> tuple[StoredObservation, ...]:
    return tuple(
        reading(latest + CADENCE * (len(values) - 1 - index), value=value, metric_key=metric_key)
        for index, value in enumerate(values)
    )


def verdict_series(verdicts: str, *, metric_key: str = OXYGEN) -> tuple[StoredObservation, ...]:
    states = {"g": QualityState.VALID, "b": QualityState.OUT_OF_RANGE}
    return tuple(
        reading(CADENCE * (len(verdicts) - 1 - index), metric_key=metric_key, state=states[verdict])
        for index, verdict in enumerate(verdicts)
    )


def capability(
    operation: CapabilityOperation = CapabilityOperation.READ,
    support: CapabilitySupport = CapabilitySupport.SUPPORTED,
    availability: CapabilityAvailability = CapabilityAvailability.AVAILABLE,
    component_id: str = COMPONENT,
) -> CapabilityDeclaration:
    return CapabilityDeclaration(
        tenant_id=TENANT,
        component_id=component_id,
        capability_id="cap_" + "9" * 32,
        capability_key="measurement.oxygen",
        operation=operation,
        support=support,
        availability=availability,
        provenance=CapabilityProvenance.MODEL_PROFILE,
        risk_class=CommandRiskClass.R1 if operation is CapabilityOperation.COMMAND else None,
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


def component_evidence(
    observations: Sequence[StoredObservation] = (),
    *,
    kind: ComponentKind = ComponentKind.PROBE,
    status: ComponentStatus = ComponentStatus.ACTIVE,
    deployed: bool = True,
    expected: tuple[str, ...] = (),
    last_received_at: datetime | None = None,
    completeness: EvidenceCompleteness = EvidenceCompleteness.COMPLETE,
    calibrations: Sequence[CalibrationRecord] = (),
) -> ComponentHealthEvidence:
    return ComponentHealthEvidence(
        component_id=COMPONENT,
        device_id=DEVICE,
        kind=kind,
        status=status,
        has_current_deployment=deployed,
        expected_metric_keys=expected,
        last_received_at=last_received_at,
        observations=tuple(observations),
        completeness=completeness,
        calibrations=tuple(calibrations),
    )


def assessed(
    observations: Sequence[StoredObservation] = (), **changes: object
) -> ComponentHealthAssessment:
    return assess_component(component_evidence(observations, **changes), evaluated_at=NOW)


def codes(assessment: HealthAssessment) -> set[HealthReasonCode]:
    return {reason.code for reason in assessment.reasons}


def dimension(assessment: HealthAssessment, name: HealthDimension) -> str:
    return {item.dimension: item.status for item in assessment.dimensions}[name]


def calibration(
    digit: str = "a",
    *,
    performed_age: timedelta = timedelta(days=1),
    recorded_after: timedelta = timedelta(0),
    valid_until: datetime | None = None,
    metric_key: str = OXYGEN,
    component_id: str = COMPONENT,
) -> CalibrationRecord:
    return CalibrationRecord(
        calibration_id="cal_" + digit * 32,
        tenant_id=TENANT,
        component_id=component_id,
        device_id=DEVICE,
        probe_profile_id=PROBE,
        metric_key=metric_key,
        performed_at=NOW - performed_age,
        recorded_at=NOW - performed_age + recorded_after,
        valid_until=valid_until,
        performed_by="operator",
        method="two-point",
    )
