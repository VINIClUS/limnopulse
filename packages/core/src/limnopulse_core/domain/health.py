from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from itertools import pairwise
from math import isclose
from types import MappingProxyType
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator

from limnopulse_core.domain.calibrations import (
    DEFAULT_CALIBRATION_VALIDITY,
    CalibrationAssessment,
    CalibrationRecord,
    CalibrationStatus,
    DeclaredMetricKey,
    assess_calibration,
)
from limnopulse_core.domain.devices_v2 import (
    CapabilityAvailability,
    CapabilityDeclaration,
    CapabilityOperation,
    CapabilitySupport,
    ComponentKind,
    ComponentStatus,
    DeviceStatus,
)
from limnopulse_core.domain.ingestion import HEALTH_METRIC_PREFIX, ConnectorHealth
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.telemetry_v2 import (
    ComponentId,
    ObservationEventId,
    QualityFlag,
    QualityState,
    StoredObservation,
    TelemetryDatetime,
    require_telemetry_time,
)
from limnopulse_core.domain.v2_common import DeviceId, SafeId

HEALTH_POLICY_VERSION = "health-policy@1"
MAX_DEGRADATION_SCORE = 100
_CHANGE_TOLERANCE = 1e-9


class HealthState(StrEnum):
    UNKNOWN = "unknown"
    HEALTHY = "healthy"
    WARNING = "warning"
    DEGRADED = "degraded"
    UNRELIABLE = "unreliable"
    FAILED = "failed"


class HealthSeverity(StrEnum):
    INFORMATION = "information"
    WARNING = "warning"
    INCONCLUSIVE = "inconclusive"
    DEGRADED = "degraded"
    UNRELIABLE = "unreliable"
    FAILED = "failed"


class HealthDimension(StrEnum):
    TELEMETRY_FRESHNESS = "telemetry_freshness"
    METRIC_COVERAGE = "metric_coverage"
    VALUE_RANGE = "value_range"
    RATE_OF_CHANGE = "rate_of_change"
    CALIBRATION = "calibration"
    NOISE = "noise"
    PROBE_REDUNDANCY = "probe_redundancy"
    CONNECTIVITY = "connectivity"
    COMPONENTS = "components"
    BATTERY = "battery"
    SIGNAL = "signal"
    FIRMWARE = "firmware"
    REBOOT = "reboot"
    COMMAND_REACHABILITY = "command_reachability"
    MESSAGE_SEQUENCE = "message_sequence"
    INTEGRATION_SYNC = "integration_sync"


class DimensionStatus(StrEnum):
    OK = "ok"
    INCONCLUSIVE = "inconclusive"
    ATTENTION = "attention"
    NOT_EVALUATED = "not_evaluated"


class HealthConditionKey(StrEnum):
    TELEMETRY_STALE = "health.telemetry_stale"
    DEVICE_OFFLINE = "health.device_offline"
    COMPONENT_DEGRADED = "health.component_degraded"
    CALIBRATION_OVERDUE = "health.calibration_overdue"
    SYNC_FAILED = "integration.sync_failed"


class EvidenceCompleteness(StrEnum):
    COMPLETE = "complete"
    TRUNCATED = "truncated"
    UNAVAILABLE = "unavailable"


class HealthReasonCode(StrEnum):
    COMPONENT_REPLACED = "component_replaced"
    COMPONENT_DECOMMISSIONED = "component_decommissioned"
    COMPONENT_NOT_DEPLOYED = "component_not_deployed"
    COMPONENT_NOT_MEASURING = "component_not_measuring"
    EVIDENCE_TRUNCATED = "evidence_truncated"
    EVIDENCE_UNAVAILABLE = "evidence_unavailable"
    NO_READINGS = "no_readings"
    METRIC_NOT_REPORTED = "metric_not_reported"
    FRESHNESS_INCONCLUSIVE = "freshness_inconclusive"
    RANGE_INCONCLUSIVE = "range_inconclusive"
    CHANGE_INCONCLUSIVE = "change_inconclusive"
    TELEMETRY_STALE = "telemetry_stale"
    TELEMETRY_LOST = "telemetry_lost"
    VALUES_OUT_OF_RANGE = "values_out_of_range"
    ISOLATED_JUMP = "isolated_jump"
    REPEATED_JUMPS = "repeated_jumps"
    CALIBRATION_UNKNOWN = "calibration_unknown"
    CALIBRATION_OVERDUE = "calibration_overdue"
    DEVICE_PROVISIONING = "device_provisioning"
    DEVICE_SUSPENDED = "device_suspended"
    DEVICE_DECOMMISSIONED = "device_decommissioned"
    DEVICE_NEVER_REPORTED = "device_never_reported"
    DEVICE_OFFLINE = "device_offline"
    NO_COMPONENT_EVIDENCE = "no_component_evidence"
    COMPONENT_UNKNOWN = "component_unknown"
    COMPONENT_WARNING = "component_warning"
    COMPONENT_DEGRADED = "component_degraded"
    ACCOUNT_PENDING = "account_pending"
    ACCOUNT_REVOKED = "account_revoked"
    ACCOUNT_ERROR = "account_error"
    CONNECTOR_SILENT = "connector_silent"
    NOTHING_ACCEPTED = "nothing_accepted"
    READINGS_REFUSED = "readings_refused"


@dataclass(frozen=True)
class HealthReasonRule:
    severity: HealthSeverity
    degradation_weight: int
    dimension: HealthDimension | None = None
    dimension_status: DimensionStatus = DimensionStatus.OK


@dataclass(frozen=True)
class RateOfChangeLimit:
    metric_key: str
    max_change_per_minute: float


@dataclass(frozen=True)
class HealthPolicy:
    version: str
    freshness_limit: timedelta
    offline_limit: timedelta
    evidence_window: timedelta
    metric_memory: timedelta
    clock_tolerance: timedelta
    enter_run: int
    exit_run: int
    regain_receipts: int
    min_change_interval: timedelta
    clock_step_limit: timedelta
    flush_spacing: timedelta
    calibration_validity: timedelta
    change_limits: tuple[RateOfChangeLimit, ...]
    reason_rules: Mapping[HealthReasonCode, HealthReasonRule]

    def max_change_per_minute(self, metric_key: str) -> float | None:
        for limit in self.change_limits:
            if limit.metric_key == metric_key:
                return limit.max_change_per_minute
        return None


def _inconclusive(dimension: HealthDimension | None = None) -> HealthReasonRule:
    return HealthReasonRule(
        severity=HealthSeverity.INCONCLUSIVE,
        degradation_weight=0,
        dimension=dimension,
        dimension_status=DimensionStatus.INCONCLUSIVE,
    )


def _attention(
    severity: HealthSeverity, degradation_weight: int, dimension: HealthDimension
) -> HealthReasonRule:
    return HealthReasonRule(
        severity=severity,
        degradation_weight=degradation_weight,
        dimension=dimension,
        dimension_status=DimensionStatus.ATTENTION,
    )


_HEALTH_POLICY_1 = HealthPolicy(
    version=HEALTH_POLICY_VERSION,
    freshness_limit=timedelta(minutes=15),
    offline_limit=timedelta(minutes=20),
    evidence_window=timedelta(hours=2),
    metric_memory=timedelta(days=7),
    clock_tolerance=timedelta(minutes=1),
    enter_run=3,
    exit_run=3,
    regain_receipts=2,
    min_change_interval=timedelta(minutes=5),
    clock_step_limit=timedelta(minutes=1),
    flush_spacing=timedelta(seconds=30),
    calibration_validity=DEFAULT_CALIBRATION_VALIDITY,
    change_limits=(
        RateOfChangeLimit("water.temperature", 0.6),
        RateOfChangeLimit("water.ph", 0.2),
        RateOfChangeLimit("water.dissolved_oxygen", 0.6),
    ),
    reason_rules=MappingProxyType(
        {
            HealthReasonCode.COMPONENT_REPLACED: _inconclusive(),
            HealthReasonCode.COMPONENT_DECOMMISSIONED: _inconclusive(),
            HealthReasonCode.COMPONENT_NOT_DEPLOYED: _inconclusive(),
            HealthReasonCode.COMPONENT_NOT_MEASURING: _inconclusive(),
            HealthReasonCode.EVIDENCE_TRUNCATED: _inconclusive(),
            HealthReasonCode.EVIDENCE_UNAVAILABLE: _inconclusive(),
            HealthReasonCode.NO_READINGS: _inconclusive(HealthDimension.TELEMETRY_FRESHNESS),
            HealthReasonCode.METRIC_NOT_REPORTED: _inconclusive(HealthDimension.METRIC_COVERAGE),
            HealthReasonCode.FRESHNESS_INCONCLUSIVE: _inconclusive(
                HealthDimension.TELEMETRY_FRESHNESS
            ),
            HealthReasonCode.RANGE_INCONCLUSIVE: _inconclusive(HealthDimension.VALUE_RANGE),
            HealthReasonCode.CHANGE_INCONCLUSIVE: _inconclusive(HealthDimension.RATE_OF_CHANGE),
            HealthReasonCode.TELEMETRY_STALE: _attention(
                HealthSeverity.DEGRADED, 40, HealthDimension.TELEMETRY_FRESHNESS
            ),
            HealthReasonCode.TELEMETRY_LOST: _attention(
                HealthSeverity.FAILED, 60, HealthDimension.TELEMETRY_FRESHNESS
            ),
            HealthReasonCode.VALUES_OUT_OF_RANGE: _attention(
                HealthSeverity.UNRELIABLE, 60, HealthDimension.VALUE_RANGE
            ),
            HealthReasonCode.ISOLATED_JUMP: HealthReasonRule(
                HealthSeverity.INFORMATION, 0, HealthDimension.RATE_OF_CHANGE
            ),
            HealthReasonCode.REPEATED_JUMPS: _attention(
                HealthSeverity.WARNING, 20, HealthDimension.RATE_OF_CHANGE
            ),
            HealthReasonCode.CALIBRATION_UNKNOWN: HealthReasonRule(
                HealthSeverity.INFORMATION,
                0,
                HealthDimension.CALIBRATION,
                DimensionStatus.INCONCLUSIVE,
            ),
            HealthReasonCode.CALIBRATION_OVERDUE: _attention(
                HealthSeverity.WARNING, 10, HealthDimension.CALIBRATION
            ),
            HealthReasonCode.DEVICE_PROVISIONING: _inconclusive(),
            HealthReasonCode.DEVICE_SUSPENDED: _inconclusive(),
            HealthReasonCode.DEVICE_DECOMMISSIONED: _inconclusive(),
            HealthReasonCode.DEVICE_NEVER_REPORTED: _inconclusive(HealthDimension.CONNECTIVITY),
            HealthReasonCode.DEVICE_OFFLINE: _attention(
                HealthSeverity.FAILED, 100, HealthDimension.CONNECTIVITY
            ),
            HealthReasonCode.NO_COMPONENT_EVIDENCE: _inconclusive(HealthDimension.COMPONENTS),
            HealthReasonCode.COMPONENT_UNKNOWN: _inconclusive(HealthDimension.COMPONENTS),
            HealthReasonCode.COMPONENT_WARNING: _attention(
                HealthSeverity.WARNING, 10, HealthDimension.COMPONENTS
            ),
            HealthReasonCode.COMPONENT_DEGRADED: _attention(
                HealthSeverity.DEGRADED, 40, HealthDimension.COMPONENTS
            ),
            HealthReasonCode.ACCOUNT_PENDING: _inconclusive(),
            HealthReasonCode.ACCOUNT_REVOKED: _inconclusive(),
            HealthReasonCode.ACCOUNT_ERROR: _attention(
                HealthSeverity.FAILED, 100, HealthDimension.INTEGRATION_SYNC
            ),
            HealthReasonCode.CONNECTOR_SILENT: _inconclusive(HealthDimension.CONNECTIVITY),
            HealthReasonCode.NOTHING_ACCEPTED: _attention(
                HealthSeverity.FAILED, 100, HealthDimension.INTEGRATION_SYNC
            ),
            HealthReasonCode.READINGS_REFUSED: _attention(
                HealthSeverity.WARNING, 20, HealthDimension.INTEGRATION_SYNC
            ),
        }
    ),
)
HEALTH_POLICIES: Mapping[str, HealthPolicy] = MappingProxyType(
    {_HEALTH_POLICY_1.version: _HEALTH_POLICY_1}
)
CURRENT_HEALTH_POLICY = HEALTH_POLICIES[HEALTH_POLICY_VERSION]

_SEVERITY_STATES: tuple[tuple[HealthSeverity, HealthState], ...] = (
    (HealthSeverity.INFORMATION, HealthState.HEALTHY),
    (HealthSeverity.WARNING, HealthState.WARNING),
    (HealthSeverity.INCONCLUSIVE, HealthState.UNKNOWN),
    (HealthSeverity.DEGRADED, HealthState.DEGRADED),
    (HealthSeverity.UNRELIABLE, HealthState.UNRELIABLE),
    (HealthSeverity.FAILED, HealthState.FAILED),
)
_SEVERITY_RANK = {severity: rank for rank, (severity, _) in enumerate(_SEVERITY_STATES)}
_DIMENSION_RANK = {
    DimensionStatus.OK: 0,
    DimensionStatus.INCONCLUSIVE: 1,
    DimensionStatus.ATTENTION: 2,
}
_COMPONENT_DIMENSIONS = (
    HealthDimension.TELEMETRY_FRESHNESS,
    HealthDimension.METRIC_COVERAGE,
    HealthDimension.VALUE_RANGE,
    HealthDimension.RATE_OF_CHANGE,
    HealthDimension.CALIBRATION,
    HealthDimension.NOISE,
    HealthDimension.PROBE_REDUNDANCY,
)
_DEVICE_DIMENSIONS = (
    HealthDimension.CONNECTIVITY,
    HealthDimension.COMPONENTS,
    HealthDimension.BATTERY,
    HealthDimension.SIGNAL,
    HealthDimension.FIRMWARE,
    HealthDimension.REBOOT,
    HealthDimension.COMMAND_REACHABILITY,
    HealthDimension.MESSAGE_SEQUENCE,
)
_CONNECTOR_DIMENSIONS = (HealthDimension.CONNECTIVITY, HealthDimension.INTEGRATION_SYNC)
_WINDOW_DIMENSIONS = (
    HealthDimension.TELEMETRY_FRESHNESS,
    HealthDimension.VALUE_RANGE,
    HealthDimension.RATE_OF_CHANGE,
)
_INCOMPLETE_REASONS = {
    EvidenceCompleteness.TRUNCATED: HealthReasonCode.EVIDENCE_TRUNCATED,
    EvidenceCompleteness.UNAVAILABLE: HealthReasonCode.EVIDENCE_UNAVAILABLE,
}
_DEVICE_LIFECYCLE_REASONS = {
    DeviceStatus.PROVISIONING: HealthReasonCode.DEVICE_PROVISIONING,
    DeviceStatus.SUSPENDED: HealthReasonCode.DEVICE_SUSPENDED,
    DeviceStatus.DECOMMISSIONED: HealthReasonCode.DEVICE_DECOMMISSIONED,
}
_ACCOUNT_LIFECYCLE_REASONS = {
    IntegrationAccountStatus.PENDING: HealthReasonCode.ACCOUNT_PENDING,
    IntegrationAccountStatus.REVOKED: HealthReasonCode.ACCOUNT_REVOKED,
}
_COMPONENT_STATE_REASONS = {
    HealthState.UNKNOWN: HealthReasonCode.COMPONENT_UNKNOWN,
    HealthState.WARNING: HealthReasonCode.COMPONENT_WARNING,
    HealthState.DEGRADED: HealthReasonCode.COMPONENT_DEGRADED,
    HealthState.UNRELIABLE: HealthReasonCode.COMPONENT_DEGRADED,
    HealthState.FAILED: HealthReasonCode.COMPONENT_DEGRADED,
}
_OUT_OF_SERVICE_REASONS = frozenset(
    {
        HealthReasonCode.COMPONENT_REPLACED,
        HealthReasonCode.COMPONENT_DECOMMISSIONED,
        HealthReasonCode.COMPONENT_NOT_DEPLOYED,
    }
)
_READABLE_STATES = frozenset({HealthState.HEALTHY, HealthState.WARNING})


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class HealthReason(_Frozen):
    code: HealthReasonCode
    severity: HealthSeverity
    metric_key: DeclaredMetricKey | None = None
    component_id: ComponentId | None = None
    occurrences: int = Field(default=0, ge=0)
    first_at: TelemetryDatetime | None = None
    last_at: TelemetryDatetime | None = None
    event_ids: tuple[ObservationEventId, ...] = ()
    source_reason: str | None = None


class DimensionAssessment(_Frozen):
    dimension: HealthDimension
    status: DimensionStatus


class HealthAssessment(_Frozen):
    policy_version: str
    evaluated_at: TelemetryDatetime
    state: HealthState
    degradation_score: Annotated[int, Field(ge=0, le=MAX_DEGRADATION_SCORE)] | None
    dimensions: tuple[DimensionAssessment, ...]
    reasons: tuple[HealthReason, ...]


class ComponentHealthAssessment(HealthAssessment):
    component_id: ComponentId
    device_id: DeviceId
    evaluated: bool
    calibrations: tuple[CalibrationAssessment, ...]


class DeviceHealthAssessment(HealthAssessment):
    device_id: DeviceId


class ConnectorHealthAssessment(HealthAssessment):
    integration_account_id: SafeId


class ComponentHealthEvidence(_Frozen):
    component_id: ComponentId
    device_id: DeviceId
    kind: ComponentKind
    status: ComponentStatus
    has_current_deployment: StrictBool
    expected_metric_keys: tuple[DeclaredMetricKey, ...]
    last_received_at: TelemetryDatetime | None
    observations: tuple[StoredObservation, ...]
    completeness: EvidenceCompleteness
    calibrations: tuple[CalibrationRecord, ...]

    @model_validator(mode="after")
    def validate_ownership(self) -> "ComponentHealthEvidence":
        owners = {item.component_id for item in self.observations}
        owners |= {item.component_id for item in self.calibrations}
        if owners - {self.component_id}:
            raise ValueError("the evidence belongs to another component")
        return self


class DeviceHealthEvidence(_Frozen):
    device_id: DeviceId
    status: DeviceStatus
    last_received_at: TelemetryDatetime | None
    components: tuple[ComponentHealthAssessment, ...]

    @model_validator(mode="after")
    def validate_ownership(self) -> "DeviceHealthEvidence":
        if any(item.device_id != self.device_id for item in self.components):
            raise ValueError("the component assessments belong to another device")
        return self


class ConnectorHealthEvidence(_Frozen):
    integration_account_id: SafeId
    account_status: IntegrationAccountStatus
    marks: ConnectorHealth | None

    @model_validator(mode="after")
    def validate_ownership(self) -> "ConnectorHealthEvidence":
        if (
            self.marks is not None
            and self.marks.integration_account_id != self.integration_account_id
        ):
            raise ValueError("the marks belong to another integration account")
        return self


class _Finding(StrEnum):
    UNDECIDED = "undecided"
    CLEAR = "clear"
    ENTERED = "entered"


@dataclass(frozen=True)
class _Conclusion:
    state: HealthState
    degradation_score: int | None
    dimensions: tuple[DimensionAssessment, ...]
    reasons: tuple[HealthReason, ...]


class _ReasonFactory:
    def __init__(self, policy: HealthPolicy) -> None:
        self.policy = policy

    def __call__(
        self,
        code: HealthReasonCode,
        *,
        metric_key: str | None = None,
        component_id: str | None = None,
        occurrences: int = 0,
        first_at: datetime | None = None,
        last_at: datetime | None = None,
        event_ids: tuple[str, ...] = (),
        source_reason: str | None = None,
    ) -> HealthReason:
        return HealthReason(
            code=code,
            severity=self.policy.reason_rules[code].severity,
            metric_key=metric_key,
            component_id=component_id,
            occurrences=occurrences,
            first_at=first_at,
            last_at=last_at,
            event_ids=event_ids,
            source_reason=source_reason,
        )

    def readings(
        self, code: HealthReasonCode, metric_key: str, readings: Sequence[StoredObservation]
    ) -> HealthReason:
        return self(
            code,
            metric_key=metric_key,
            occurrences=len(readings),
            first_at=readings[0].received_at,
            last_at=readings[-1].received_at,
            event_ids=tuple(item.event_id for item in readings[-self.policy.enter_run :]),
        )


def _fold(verdicts: Iterable[bool | None], *, enter_run: int, exit_run: int) -> _Finding:
    finding = _Finding.UNDECIDED
    good = bad = 0
    for verdict in verdicts:
        good = good + 1 if verdict is True else 0
        bad = bad + 1 if verdict is False else 0
        if bad >= enter_run:
            finding = _Finding.ENTERED
        elif good >= exit_run:
            finding = _Finding.CLEAR
    return finding


def _reason_order(reason: HealthReason) -> tuple[int, str, str, str, str]:
    return (
        -_SEVERITY_RANK[reason.severity],
        reason.code,
        reason.metric_key or "",
        reason.component_id or "",
        reason.model_dump_json(),
    )


def degradation_score(
    reasons: Iterable[HealthReason], *, policy: HealthPolicy = CURRENT_HEALTH_POLICY
) -> int:
    codes = {reason.code for reason in reasons}
    total = sum(policy.reason_rules[code].degradation_weight for code in codes)
    return min(MAX_DEGRADATION_SCORE, total)


def _conclude(
    dimensions: Mapping[HealthDimension, DimensionStatus],
    order: Sequence[HealthDimension],
    reasons: Iterable[HealthReason],
    policy: HealthPolicy,
) -> _Conclusion:
    unique = set(reasons)
    statuses = dict(dimensions)
    for reason in unique:
        rule = policy.reason_rules[reason.code]
        if rule.dimension is None:
            continue
        current = statuses.get(rule.dimension, DimensionStatus.OK)
        statuses[rule.dimension] = max(
            current, rule.dimension_status, key=_DIMENSION_RANK.__getitem__
        )
    rank = max((_SEVERITY_RANK[reason.severity] for reason in unique), default=0)
    state = _SEVERITY_STATES[rank][1]
    return _Conclusion(
        state=state,
        degradation_score=(
            None if state is HealthState.UNKNOWN else degradation_score(unique, policy=policy)
        ),
        dimensions=tuple(
            DimensionAssessment(
                dimension=dimension,
                status=statuses.get(dimension, DimensionStatus.NOT_EVALUATED),
            )
            for dimension in order
        ),
        reasons=tuple(sorted(unique, key=_reason_order)),
    )


def _known_mark(value: datetime | None, now: datetime, policy: HealthPolicy) -> datetime | None:
    if value is None or value > now + policy.clock_tolerance:
        return None
    return value


def _within(value: datetime | None, now: datetime, limit: timedelta) -> bool:
    return value is not None and now - value <= limit


def _is_measured(metric_key: str) -> bool:
    return not metric_key.startswith(HEALTH_METRIC_PREFIX)


def _copy_order(item: StoredObservation) -> tuple[datetime, datetime, str, float, str]:
    return (item.received_at, item.observed_at, item.metric_key, item.value, item.quality_state)


def _receipt_order(item: StoredObservation) -> tuple[datetime, datetime, str]:
    return (item.received_at, item.observed_at, item.event_id)


@dataclass(frozen=True)
class _Telemetry:
    completeness: EvidenceCompleteness
    last_received_at: datetime | None
    window: Mapping[str, tuple[StoredObservation, ...]]
    stopped: Mapping[str, datetime]


def _read_telemetry(
    evidence: ComponentHealthEvidence, now: datetime, policy: HealthPolicy
) -> _Telemetry:
    supplied = sorted(
        (
            item
            for item in evidence.observations
            if QualityFlag.REPLAY not in item.quality_flags
            and item.received_at <= now + policy.clock_tolerance
        ),
        key=_copy_order,
    )
    unique: dict[str, StoredObservation] = {}
    for item in supplied:
        unique.setdefault(item.event_id, item)
    known = sorted(unique.values(), key=_receipt_order)
    mark = _known_mark(evidence.last_received_at, now, policy)
    completeness = evidence.completeness
    if (
        completeness is EvidenceCompleteness.COMPLETE
        and mark is not None
        and all(item.received_at < mark for item in supplied)
    ):
        completeness = EvidenceCompleteness.TRUNCATED
    if completeness is not EvidenceCompleteness.COMPLETE:
        return _Telemetry(completeness, mark, {}, {})
    metrics: dict[str, list[StoredObservation]] = {}
    for item in known:
        if _is_measured(item.metric_key) and item.received_at > now - policy.metric_memory:
            metrics.setdefault(item.metric_key, []).append(item)
    window: dict[str, tuple[StoredObservation, ...]] = {}
    stopped: dict[str, datetime] = {}
    for key, items in sorted(metrics.items()):
        recent = tuple(item for item in items if item.received_at > now - policy.evidence_window)
        if recent:
            window[key] = recent
        else:
            stopped[key] = items[-1].received_at
    receipts = [items[-1].received_at for items in metrics.values()]
    last_received_at = max((at for at in (mark, *receipts) if at is not None), default=None)
    return _Telemetry(completeness, last_received_at, window, stopped)


def _freshness_reasons(
    metric_key: str,
    readings: Sequence[StoredObservation],
    now: datetime,
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    receipts = sorted({item.received_at for item in readings})
    finding = _fold(
        (later - earlier <= policy.freshness_limit for earlier, later in pairwise(receipts)),
        enter_run=1,
        exit_run=policy.regain_receipts,
    )
    if not _within(receipts[-1], now, policy.freshness_limit) or finding is _Finding.ENTERED:
        code = HealthReasonCode.TELEMETRY_STALE
    elif finding is _Finding.UNDECIDED:
        code = HealthReasonCode.FRESHNESS_INCONCLUSIVE
    else:
        return []
    return [
        reason(
            code,
            metric_key=metric_key,
            occurrences=len(receipts),
            first_at=receipts[0],
            last_at=receipts[-1],
        )
    ]


def _range_verdict(item: StoredObservation) -> bool | None:
    if item.quality_state is QualityState.OUT_OF_RANGE:
        return False
    return True if item.quality_state is QualityState.VALID else None


def _range_reasons(
    metric_key: str,
    readings: Sequence[StoredObservation],
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    verdicts = [_range_verdict(item) for item in readings]
    finding = _fold(verdicts, enter_run=policy.enter_run, exit_run=policy.exit_run)
    if finding is _Finding.CLEAR:
        return []
    if finding is _Finding.UNDECIDED:
        return [reason.readings(HealthReasonCode.RANGE_INCONCLUSIVE, metric_key, readings)]
    rejected = [item for item, verdict in zip(readings, verdicts, strict=True) if verdict is False]
    return [reason.readings(HealthReasonCode.VALUES_OUT_OF_RANGE, metric_key, rejected)]


def _is_gradual(change: float, elapsed: timedelta, limit: float, policy: HealthPolicy) -> bool:
    allowed = limit * (max(elapsed, policy.min_change_interval) / timedelta(minutes=1))
    return change <= allowed or isclose(change, allowed, rel_tol=_CHANGE_TOLERANCE)


def _change_verdict(
    earlier: StoredObservation, later: StoredObservation, limit: float, policy: HealthPolicy
) -> bool | None:
    observed = later.observed_at - earlier.observed_at
    received = later.received_at - earlier.received_at
    flushed = received <= policy.flush_spacing
    step_limit = policy.freshness_limit if flushed else policy.clock_step_limit
    if observed <= timedelta(0) or observed - received > step_limit:
        return None
    change = abs(later.value - earlier.value)
    gradual = _is_gradual(change, observed, limit, policy)
    if received - observed > policy.clock_step_limit and gradual != _is_gradual(
        change, received, limit, policy
    ):
        return None
    return gradual


def _change_reasons(
    metric_key: str,
    readings: Sequence[StoredObservation],
    limit: float,
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    verdicts = [
        _change_verdict(earlier, later, limit, policy) for earlier, later in pairwise(readings)
    ]
    jumps = [item for item, verdict in zip(readings[1:], verdicts, strict=True) if verdict is False]
    finding = _fold(
        (verdict for verdict in verdicts if verdict is not None),
        enter_run=policy.enter_run,
        exit_run=policy.exit_run,
    )
    if finding is _Finding.ENTERED:
        return [reason.readings(HealthReasonCode.REPEATED_JUMPS, metric_key, jumps)]
    reasons: list[HealthReason] = []
    if jumps:
        reasons.append(reason.readings(HealthReasonCode.ISOLATED_JUMP, metric_key, jumps))
    if finding is _Finding.UNDECIDED:
        reasons.append(reason.readings(HealthReasonCode.CHANGE_INCONCLUSIVE, metric_key, readings))
    return reasons


def _window_reasons(
    telemetry: _Telemetry,
    silent: bool,
    now: datetime,
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    reasons: list[HealthReason] = []
    for metric_key, readings in telemetry.window.items():
        if not silent:
            reasons += _freshness_reasons(metric_key, readings, now, policy, reason)
        reasons += _range_reasons(metric_key, readings, policy, reason)
        limit = policy.max_change_per_minute(metric_key)
        if limit is not None:
            reasons += _change_reasons(metric_key, readings, limit, policy, reason)
    reasons += [
        reason(HealthReasonCode.TELEMETRY_STALE, metric_key=key, last_at=last_received_at)
        for key, last_received_at in telemetry.stopped.items()
    ]
    return reasons


def _absence_reasons(
    expected: frozenset[str], telemetry: _Telemetry, silent: bool, reason: _ReasonFactory
) -> list[HealthReason]:
    incomplete = _INCOMPLETE_REASONS.get(telemetry.completeness)
    if incomplete is not None:
        return [reason(incomplete)]
    reported = {*telemetry.window, *telemetry.stopped}
    reasons = [
        reason(HealthReasonCode.METRIC_NOT_REPORTED, metric_key=key) for key in expected - reported
    ]
    if not reported and not silent:
        reasons.append(reason(HealthReasonCode.NO_READINGS))
    return reasons


def _silence_reasons(
    last_received_at: datetime | None,
    now: datetime,
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    if last_received_at is None or _within(last_received_at, now, policy.freshness_limit):
        return []
    reasons = [reason(HealthReasonCode.TELEMETRY_STALE, last_at=last_received_at)]
    if now - last_received_at >= policy.evidence_window:
        reasons.append(reason(HealthReasonCode.TELEMETRY_LOST, last_at=last_received_at))
    return reasons


def _calibration_reasons(
    calibrations: Sequence[CalibrationAssessment], reason: _ReasonFactory
) -> list[HealthReason]:
    codes = {
        CalibrationStatus.UNKNOWN: HealthReasonCode.CALIBRATION_UNKNOWN,
        CalibrationStatus.OVERDUE: HealthReasonCode.CALIBRATION_OVERDUE,
    }
    return [
        reason(codes[item.status], metric_key=item.metric_key)
        for item in calibrations
        if item.status in codes
    ]


def _component_lifecycle_reason(evidence: ComponentHealthEvidence) -> HealthReasonCode | None:
    if evidence.status is ComponentStatus.REPLACED:
        return HealthReasonCode.COMPONENT_REPLACED
    if evidence.status is ComponentStatus.DECOMMISSIONED:
        return HealthReasonCode.COMPONENT_DECOMMISSIONED
    if not evidence.has_current_deployment:
        return HealthReasonCode.COMPONENT_NOT_DEPLOYED
    if evidence.kind is ComponentKind.ACTUATOR:
        return HealthReasonCode.COMPONENT_NOT_MEASURING
    return None


def _component_dimensions(
    telemetry: _Telemetry, expected: frozenset[str], calibrated: bool, policy: HealthPolicy
) -> dict[HealthDimension, DimensionStatus]:
    dimensions = {
        HealthDimension.CALIBRATION: (
            DimensionStatus.OK if calibrated else DimensionStatus.INCONCLUSIVE
        )
    }
    complete = telemetry.completeness is EvidenceCompleteness.COMPLETE
    if expected:
        dimensions[HealthDimension.METRIC_COVERAGE] = (
            DimensionStatus.OK if complete else DimensionStatus.INCONCLUSIVE
        )
    if not telemetry.window:
        return dimensions | dict.fromkeys(_WINDOW_DIMENSIONS, DimensionStatus.INCONCLUSIVE)
    dimensions[HealthDimension.TELEMETRY_FRESHNESS] = DimensionStatus.OK
    dimensions[HealthDimension.VALUE_RANGE] = DimensionStatus.OK
    if any(policy.max_change_per_minute(key) is not None for key in telemetry.window):
        dimensions[HealthDimension.RATE_OF_CHANGE] = DimensionStatus.OK
    return dimensions


def assess_component(
    evidence: ComponentHealthEvidence,
    *,
    evaluated_at: datetime,
    policy: HealthPolicy = CURRENT_HEALTH_POLICY,
) -> ComponentHealthAssessment:
    now = require_telemetry_time(evaluated_at)
    reason = _ReasonFactory(policy)
    telemetry = _read_telemetry(evidence, now, policy)
    expected = frozenset(key for key in evidence.expected_metric_keys if _is_measured(key))
    calibrated = {item.metric_key for item in evidence.calibrations}
    calibrations = tuple(
        assess_calibration(
            evidence.calibrations,
            metric_key=key,
            evaluated_at=now,
            default_validity=policy.calibration_validity,
        )
        for key in sorted({*telemetry.window, *telemetry.stopped, *expected, *calibrated})
        if _is_measured(key)
    )
    lifecycle = _component_lifecycle_reason(evidence)
    if lifecycle is not None:
        conclusion = _conclude({}, _COMPONENT_DIMENSIONS, [reason(lifecycle)], policy)
    else:
        silence = _silence_reasons(telemetry.last_received_at, now, policy, reason)
        silent = bool(silence)
        conclusion = _conclude(
            _component_dimensions(telemetry, expected, bool(calibrations), policy),
            _COMPONENT_DIMENSIONS,
            [
                *silence,
                *_absence_reasons(expected, telemetry, silent, reason),
                *_window_reasons(telemetry, silent, now, policy, reason),
                *_calibration_reasons(calibrations, reason),
            ],
            policy,
        )
    return ComponentHealthAssessment(
        policy_version=policy.version,
        evaluated_at=now,
        state=conclusion.state,
        degradation_score=conclusion.degradation_score,
        dimensions=conclusion.dimensions,
        reasons=conclusion.reasons,
        component_id=evidence.component_id,
        device_id=evidence.device_id,
        evaluated=lifecycle is None,
        calibrations=calibrations,
    )


def assess_device(
    evidence: DeviceHealthEvidence,
    *,
    evaluated_at: datetime,
    policy: HealthPolicy = CURRENT_HEALTH_POLICY,
) -> DeviceHealthAssessment:
    now = require_telemetry_time(evaluated_at)
    if any(
        (item.policy_version, item.evaluated_at) != (policy.version, now)
        for item in evidence.components
    ):
        raise ValueError("the component assessments belong to another evaluation")
    reason = _ReasonFactory(policy)
    lifecycle = _DEVICE_LIFECYCLE_REASONS.get(evidence.status)
    if lifecycle is not None:
        conclusion = _conclude({}, _DEVICE_DIMENSIONS, [reason(lifecycle)], policy)
    else:
        last_received_at = _known_mark(evidence.last_received_at, now, policy)
        components = [item for item in evidence.components if item.evaluated]
        reasons = [
            reason(_COMPONENT_STATE_REASONS[item.state], component_id=item.component_id)
            for item in components
            if item.state in _COMPONENT_STATE_REASONS
        ]
        if last_received_at is None:
            reasons.append(reason(HealthReasonCode.DEVICE_NEVER_REPORTED))
        elif not _within(last_received_at, now, policy.offline_limit):
            reasons.append(reason(HealthReasonCode.DEVICE_OFFLINE, last_at=last_received_at))
        if not components:
            reasons.append(reason(HealthReasonCode.NO_COMPONENT_EVIDENCE))
        conclusion = _conclude(
            {
                HealthDimension.CONNECTIVITY: DimensionStatus.OK,
                HealthDimension.COMPONENTS: DimensionStatus.OK,
            },
            _DEVICE_DIMENSIONS,
            reasons,
            policy,
        )
    return DeviceHealthAssessment(
        policy_version=policy.version,
        evaluated_at=now,
        state=conclusion.state,
        degradation_score=conclusion.degradation_score,
        dimensions=conclusion.dimensions,
        reasons=conclusion.reasons,
        device_id=evidence.device_id,
    )


def _refusal(
    marks: ConnectorHealth | None, now: datetime, policy: HealthPolicy
) -> tuple[datetime, str] | None:
    if marks is None:
        return None
    refusals = [
        (known, source_reason or "")
        for at, source_reason in (
            (marks.last_quarantined_at, marks.last_quarantine_reason),
            (marks.last_fenced_at, marks.last_fence_reason),
        )
        if (known := _known_mark(at, now, policy)) is not None
    ]
    return max(refusals, default=None)


def _sync_reasons(
    marks: ConnectorHealth | None,
    now: datetime,
    policy: HealthPolicy,
    reason: _ReasonFactory,
) -> list[HealthReason]:
    accepted_at = _known_mark(marks.last_accepted_at if marks else None, now, policy)
    refused_at, source_reason = _refusal(marks, now, policy) or (None, None)
    if _within(accepted_at, now, policy.offline_limit):
        if not _within(refused_at, now, policy.evidence_window):
            return []
        code = HealthReasonCode.READINGS_REFUSED
    elif _within(refused_at, now, policy.offline_limit):
        code = HealthReasonCode.NOTHING_ACCEPTED
    else:
        return [reason(HealthReasonCode.CONNECTOR_SILENT, last_at=accepted_at)]
    return [reason(code, last_at=refused_at, source_reason=source_reason or None)]


def assess_connector(
    evidence: ConnectorHealthEvidence,
    *,
    evaluated_at: datetime,
    policy: HealthPolicy = CURRENT_HEALTH_POLICY,
) -> ConnectorHealthAssessment:
    now = require_telemetry_time(evaluated_at)
    reason = _ReasonFactory(policy)
    lifecycle = _ACCOUNT_LIFECYCLE_REASONS.get(evidence.account_status)
    if lifecycle is not None:
        conclusion = _conclude({}, _CONNECTOR_DIMENSIONS, [reason(lifecycle)], policy)
    else:
        reasons = _sync_reasons(evidence.marks, now, policy, reason)
        silent = any(item.code is HealthReasonCode.CONNECTOR_SILENT for item in reasons)
        if evidence.account_status is IntegrationAccountStatus.ERROR:
            reasons.append(reason(HealthReasonCode.ACCOUNT_ERROR))
        conclusion = _conclude(
            {
                HealthDimension.CONNECTIVITY: DimensionStatus.OK,
                HealthDimension.INTEGRATION_SYNC: (
                    DimensionStatus.INCONCLUSIVE if silent else DimensionStatus.OK
                ),
            },
            _CONNECTOR_DIMENSIONS,
            reasons,
            policy,
        )
    return ConnectorHealthAssessment(
        policy_version=policy.version,
        evaluated_at=now,
        state=conclusion.state,
        degradation_score=conclusion.degradation_score,
        dimensions=conclusion.dimensions,
        reasons=conclusion.reasons,
        integration_account_id=evidence.integration_account_id,
    )


def derive_capability_availability(
    declaration: CapabilityDeclaration, component: ComponentHealthAssessment
) -> CapabilityAvailability:
    if declaration.component_id != component.component_id:
        raise ValueError("the capability belongs to another component")
    if (
        declaration.support is CapabilitySupport.UNSUPPORTED
        or declaration.availability is CapabilityAvailability.UNAVAILABLE
        or any(item.code in _OUT_OF_SERVICE_REASONS for item in component.reasons)
    ):
        return CapabilityAvailability.UNAVAILABLE
    if (
        declaration.operation is not CapabilityOperation.READ
        or component.state is HealthState.UNKNOWN
    ):
        return CapabilityAvailability.UNKNOWN
    if component.state not in _READABLE_STATES:
        return CapabilityAvailability.UNAVAILABLE
    if (
        declaration.support is CapabilitySupport.UNKNOWN
        or declaration.availability is CapabilityAvailability.UNKNOWN
    ):
        return CapabilityAvailability.UNKNOWN
    return CapabilityAvailability.AVAILABLE
