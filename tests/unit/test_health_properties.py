from datetime import datetime, timedelta
from itertools import cycle
from random import Random

from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.devices_v2 import (
    CapabilityAvailability,
    CapabilityDeclaration,
    CapabilityOperation,
    CapabilitySupport,
    ComponentKind,
    ComponentStatus,
    DeviceStatus,
)
from limnopulse_core.domain.health import (
    ComponentHealthAssessment,
    ConnectorHealthEvidence,
    DeviceHealthEvidence,
    EvidenceCompleteness,
    HealthReason,
    HealthReasonCode,
    HealthSeverity,
    HealthState,
    assess_component,
    assess_connector,
    assess_device,
    degradation_score,
    derive_capability_availability,
)
from limnopulse_core.domain.ingestion import ConnectorHealth
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.telemetry_v2 import StoredObservation
from scripts.dev.sensor_sim import SimulationConfig
from tests.support.health_evidence import (
    ACCOUNT,
    CADENCE,
    DEVICE,
    NOW,
    OXYGEN,
    SALINITY,
    TENANT,
    assessed,
    calibration,
    capability,
    codes,
    component_evidence,
    reading,
    simulated_readings,
    verdict_series,
)
from tests.support.sensor_sim_strategies import health_windows

METRICS = (OXYGEN, SALINITY, "water.ph", "device.rssi")
WATER_METRICS = ("water.temperature", "water.ph", OXYGEN, SALINITY)
ages = st.integers(0, 150 * 60).map(lambda seconds: timedelta(seconds=seconds))
faulty_windows = health_windows(NOW).map(simulated_readings)
steady_windows = health_windows(NOW, kinds=()).map(simulated_readings)
windows = faulty_windows | steady_windows
marks = st.none() | ages.map(lambda age: NOW - age)
reasons = st.builds(
    HealthReason,
    code=st.sampled_from(HealthReasonCode),
    severity=st.sampled_from(HealthSeverity),
    metric_key=st.none() | st.sampled_from(METRICS),
)
assessments = st.builds(
    lambda found, mark, completeness: assessed(
        found, last_received_at=mark, completeness=completeness
    ),
    windows,
    marks,
    st.sampled_from(EvidenceCompleteness),
)


@given(windows, marks, st.randoms(use_true_random=False), st.data())
def test_reordered_and_duplicated_evidence_gives_the_same_result(
    found: list[StoredObservation], mark: datetime | None, random: Random, data: st.DataObject
) -> None:
    repeated = data.draw(st.lists(st.sampled_from(found), max_size=10)) if found else []
    records = [calibration("a"), calibration("b", performed_age=timedelta(days=100))]
    shuffled = [*found, *repeated]
    random.shuffle(shuffled)

    first = assessed(found, last_received_at=mark, calibrations=records)
    second = assessed(shuffled, last_received_at=mark, calibrations=[*reversed(records), *records])

    assert first == second


@given(windows, marks, st.lists(ages, min_size=1, max_size=20), st.floats(-10, 30))
def test_a_later_copy_with_another_value_never_changes_the_result(
    found: list[StoredObservation], mark: datetime | None, delays: list[timedelta], value: float
) -> None:
    unique = list({item.event_id: item for item in found}.values())
    copies = [
        item.model_copy(
            update={
                "received_at": item.received_at + delay + timedelta(seconds=1),
                "value": value,
            }
        )
        for item, delay in zip(unique, cycle(delays), strict=False)
    ]

    assert assessed([*copies, *unique], last_received_at=mark) == assessed(
        unique, last_received_at=mark
    )


@given(windows, windows, marks)
def test_replayed_evidence_never_changes_the_result(
    found: list[StoredObservation], others: list[StoredObservation], mark: datetime | None
) -> None:
    replayed = [
        item.model_copy(update={"quality_flags": reading(CADENCE, replay=True).quality_flags})
        for item in [*others, *found]
    ]

    assert assessed([*replayed, *found], last_received_at=mark) == assessed(
        found, last_received_at=mark
    )


@given(windows, marks, ages)
def test_the_ingest_time_never_changes_the_result(
    found: list[StoredObservation], mark: datetime | None, lag: timedelta
) -> None:
    later = [item.model_copy(update={"ingested_at": NOW + lag}) for item in found]

    assert assessed(found, last_received_at=mark) == assessed(later, last_received_at=mark)


@given(
    windows,
    marks,
    st.sampled_from([EvidenceCompleteness.TRUNCATED, EvidenceCompleteness.UNAVAILABLE]),
)
def test_incomplete_evidence_is_never_healthy(
    found: list[StoredObservation], mark: datetime | None, completeness: EvidenceCompleteness
) -> None:
    result = assessed(found, last_received_at=mark, completeness=completeness)

    assert result.state is not HealthState.HEALTHY


@given(marks)
def test_no_evidence_is_never_healthy(mark: datetime | None) -> None:
    assert assessed(last_received_at=mark).state is not HealthState.HEALTHY


@given(st.text(alphabet="gb", max_size=24))
def test_the_last_run_of_three_decides_and_no_run_is_never_healthy(verdicts: str) -> None:
    result = assessed(verdict_series(verdicts, metric_key=SALINITY))
    good, bad = verdicts.rfind("ggg"), verdicts.rfind("bbb")

    if good == bad == -1:
        assert result.state is HealthState.UNKNOWN
    elif bad > good:
        assert result.state is HealthState.UNRELIABLE
    else:
        assert result.state is HealthState.HEALTHY


@given(st.sampled_from(["ggg", "bbb"]), st.booleans(), st.integers(1, 40))
def test_alternating_readings_do_not_toggle_the_state(
    start: str, good_first: bool, steps: int
) -> None:
    pattern = "gb" if good_first else "bg"
    verdicts = start + (pattern * 20)[:steps]
    states = [
        assessed(verdict_series(verdicts[:length], metric_key=SALINITY)).state
        for length in range(4, len(verdicts) + 1)
    ]
    changes = sum(earlier is not later for earlier, later in zip(states, states[1:], strict=False))

    assert changes <= 1
    assert changes == 0 or states[-1] is HealthState.UNKNOWN


@given(
    windows,
    marks,
    st.sampled_from(
        [
            {"kind": ComponentKind.ACTUATOR},
            {"status": ComponentStatus.REPLACED},
            {"status": ComponentStatus.DECOMMISSIONED},
            {"deployed": False},
        ]
    ),
)
def test_a_component_outside_the_evaluation_is_always_unknown(
    found: list[StoredObservation], mark: datetime | None, change: dict[str, object]
) -> None:
    result = assessed(found, last_received_at=mark, **change)

    assert (result.state, result.evaluated) == (HealthState.UNKNOWN, False)


@given(
    st.lists(assessments, max_size=4),
    marks,
    st.sampled_from(DeviceStatus),
    st.randoms(use_true_random=False),
)
def test_a_device_is_healthy_only_when_every_evaluated_component_can_read(
    components: list[ComponentHealthAssessment],
    mark: datetime | None,
    status: DeviceStatus,
    random: Random,
) -> None:
    def assess(found: list[ComponentHealthAssessment]) -> object:
        evidence = DeviceHealthEvidence(
            device_id=DEVICE, status=status, last_received_at=mark, components=tuple(found)
        )
        return assess_device(evidence, evaluated_at=NOW)

    shuffled = [*components, *components]
    random.shuffle(shuffled)
    result = assess(components)

    assert result == assess(shuffled)
    if result.state is HealthState.HEALTHY:
        assert status is DeviceStatus.ACTIVE and mark is not None and components
        assert {item.state for item in components} == {HealthState.HEALTHY}


@given(windows, marks)
def test_healthy_means_a_recent_receipt_and_a_complete_result(
    found: list[StoredObservation], mark: datetime | None
) -> None:
    result = assessed(found, last_received_at=mark)

    assert (result.degradation_score is None) == (result.state is HealthState.UNKNOWN)
    if result.state is HealthState.HEALTHY:
        assert max(item.received_at for item in found) >= NOW - timedelta(minutes=15)
        assert codes(result) <= {
            HealthReasonCode.CALIBRATION_UNKNOWN,
            HealthReasonCode.ISOLATED_JUMP,
        }


@given(st.lists(reasons, max_size=10), reasons)
def test_adding_a_finding_never_lowers_the_score(
    found: list[HealthReason], added: HealthReason
) -> None:
    before = degradation_score(found)

    assert 0 <= before <= degradation_score([*found, added]) <= 100
    assert degradation_score([*found, *found]) == before


@given(windows, marks, st.timedeltas(timedelta(0), timedelta(days=2)))
def test_silence_never_heals_a_component(
    found: list[StoredObservation], mark: datetime | None, wait: timedelta
) -> None:
    evidence = component_evidence(found, last_received_at=mark)
    later = assess_component(evidence, evaluated_at=NOW + timedelta(minutes=16) + wait)

    assert later.state is not HealthState.HEALTHY


@given(health_windows(NOW, kinds=(), metrics=WATER_METRICS))
def test_a_simulation_without_faults_is_healthy(config: SimulationConfig) -> None:
    result = assessed(simulated_readings(config))

    assert result.state is HealthState.HEALTHY


connector_marks = st.none() | st.builds(
    ConnectorHealth,
    tenant_id=st.just(TENANT),
    integration_account_id=st.just(ACCOUNT),
    last_received_at=marks,
    last_accepted_at=marks,
    last_quarantined_at=marks,
    last_quarantine_reason=st.none() | st.just("metric_unknown"),
    last_fenced_at=marks,
    last_fence_reason=st.none() | st.just("integration_inactive"),
)


@given(connector_marks, st.sampled_from(IntegrationAccountStatus))
def test_a_connector_is_healthy_exactly_when_active_accepting_and_not_refusing(
    found: ConnectorHealth | None, status: IntegrationAccountStatus
) -> None:
    evidence = ConnectorHealthEvidence(
        integration_account_id=ACCOUNT, account_status=status, marks=found
    )
    result = assess_connector(evidence, evaluated_at=NOW)
    accepted = found is not None and found.last_accepted_at is not None
    refusals = [] if found is None else [found.last_quarantined_at, found.last_fenced_at]

    assert result == assess_connector(evidence, evaluated_at=NOW)
    assert (result.degradation_score is None) == (result.state is HealthState.UNKNOWN)
    assert (result.state is HealthState.HEALTHY) == (
        status is IntegrationAccountStatus.ACTIVE
        and accepted
        and NOW - found.last_accepted_at <= timedelta(minutes=20)
        and all(at is None or NOW - at > timedelta(hours=2) for at in refusals)
    )


@given(
    st.builds(
        capability,
        operation=st.sampled_from(CapabilityOperation),
        support=st.sampled_from(CapabilitySupport),
        availability=st.sampled_from(CapabilityAvailability),
    ),
    assessments,
)
def test_a_capability_is_available_only_when_declared_readable_and_reporting(
    declared: CapabilityDeclaration, component: ComponentHealthAssessment
) -> None:
    result = derive_capability_availability(declared, component)

    assert (result is CapabilityAvailability.AVAILABLE) == (
        declared.operation is CapabilityOperation.READ
        and declared.support is CapabilitySupport.SUPPORTED
        and declared.availability is CapabilityAvailability.AVAILABLE
        and component.state in {HealthState.HEALTHY, HealthState.WARNING}
    )
    if declared.availability is CapabilityAvailability.UNAVAILABLE:
        assert result is CapabilityAvailability.UNAVAILABLE
