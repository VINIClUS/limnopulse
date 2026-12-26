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
    series,
    simulated_readings,
    verdict_series,
    with_observed_at,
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


def change_series(changes: str) -> tuple[StoredObservation, ...]:
    values = [6.0]
    for change in changes:
        values.append(values[-1] if change == "g" else 18.0 - values[-1])
    return series(values)


def changes_state(changes: str) -> HealthState:
    gradual, jumped = changes.rfind("ggg"), changes.rfind("jjj")
    if gradual == jumped:
        return HealthState.UNKNOWN
    return HealthState.WARNING if jumped > gradual else HealthState.HEALTHY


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
    receipts = [item.received_at for item in unique]
    explained = mark if mark is None or not receipts else min(mark, max(receipts))
    copies = [
        item.model_copy(
            update={
                "received_at": item.received_at + delay + timedelta(seconds=1),
                "value": value,
            }
        )
        for item, delay in zip(unique, cycle(delays), strict=False)
    ]

    assert assessed([*copies, *unique], last_received_at=explained) == assessed(
        unique, last_received_at=explained
    )
    received = [item.received_at for item in copies if item.received_at <= NOW]
    latest = max(received, default=None)
    repeated = assessed([*copies, *unique], last_received_at=latest)
    assert HealthReasonCode.EVIDENCE_TRUNCATED not in codes(repeated)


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


@given(
    health_windows(NOW, metrics=(SALINITY, "water.turbidity")),
    st.integers(0, 25),
    st.integers(-3 * 86_400, 3 * 86_400),
)
def test_a_clock_correction_inside_the_window_never_changes_the_verdict(
    config: SimulationConfig, cut: int, seconds: int
) -> None:
    found = simulated_readings(config)
    corrected_from = config.start + config.interval * cut
    offset = timedelta(seconds=seconds, microseconds=1)
    unique = {item.event_id: item for item in reversed(found)}.values()
    shifted = [
        with_observed_at(item, item.observed_at + offset)
        if item.received_at < corrected_from
        else item
        for item in unique
    ]

    before, after = assessed(list(unique)), assessed(shifted)

    assert (after.state, after.dimensions) == (before.state, before.dimensions)
    assert [
        (item.code, item.metric_key, item.first_at, item.last_at) for item in after.reasons
    ] == [(item.code, item.metric_key, item.first_at, item.last_at) for item in before.reasons]


@given(
    st.text(alphabet="gj", min_size=1, max_size=22),
    st.integers(0, 22),
    st.integers(-3 * 86_400, 3 * 86_400),
)
def test_a_clock_correction_only_removes_its_own_pair_from_the_changes(
    changes: str, cut: int, seconds: int
) -> None:
    offset = timedelta(seconds=seconds, microseconds=1)
    readings = change_series(changes)
    corrected = [
        item if index < cut else with_observed_at(item, item.observed_at + offset)
        for index, item in enumerate(readings)
    ]
    detected = offset <= -CADENCE or offset > timedelta(minutes=1)
    spanned = detected and 0 < cut <= len(changes)
    remaining = changes[: cut - 1] + changes[cut:] if spanned else changes

    assert assessed(corrected).state is changes_state(remaining)


@given(
    health_windows(NOW, kinds=(), metrics=WATER_METRICS),
    st.integers(0, 25),
    st.integers(-3 * 86_400, 3 * 86_400),
)
def test_a_clock_correction_never_makes_steady_readings_a_finding(
    config: SimulationConfig, cut: int, seconds: int
) -> None:
    corrected_from = config.start + config.interval * cut
    offset = timedelta(seconds=seconds, microseconds=1)
    corrected = [
        with_observed_at(item, item.observed_at + offset)
        if item.received_at < corrected_from
        else item
        for item in simulated_readings(config)
    ]
    allowed = (
        {HealthState.HEALTHY} if config.steps > 4 else {HealthState.HEALTHY, HealthState.UNKNOWN}
    )

    assert assessed(corrected).state in allowed


@given(windows, marks)
def test_the_first_reading_of_a_reason_is_never_after_the_last(
    found: list[StoredObservation], mark: datetime | None
) -> None:
    result = assessed(found, last_received_at=mark)

    assert all(
        item.first_at <= item.last_at for item in result.reasons if item.first_at is not None
    )


@given(st.text(alphabet="gj", min_size=1, max_size=22))
def test_the_last_run_of_three_changes_decides_the_jumps(changes: str) -> None:
    result = assessed(change_series(changes))
    state = changes_state(changes)

    assert result.state is state
    assert (HealthReasonCode.CHANGE_INCONCLUSIVE in codes(result)) == (state is HealthState.UNKNOWN)
    assert (HealthReasonCode.REPEATED_JUMPS in codes(result)) == (state is HealthState.WARNING)
    assert (HealthReasonCode.ISOLATED_JUMP in codes(result)) == (
        state is not HealthState.WARNING and "j" in changes
    )


@given(
    health_windows(NOW, metrics=WATER_METRICS, min_metrics=3).map(simulated_readings),
    st.lists(st.sampled_from([0, 10, 20, 30]), min_size=3, max_size=3),
    st.sampled_from([0, 5, 10, 20]),
    st.sampled_from([0, 5, 10, 20, 40]),
)
def test_longer_silence_never_lowers_the_score_while_the_readings_stay(
    found: list[StoredObservation], stops: list[int], first: int, second: int
) -> None:
    shorter, longer = (NOW + timedelta(minutes=wait) for wait in sorted((first, second)))
    metric_keys = sorted({item.metric_key for item in found})
    stopped = dict(zip(metric_keys, stops, strict=False))
    evidence = component_evidence(
        [
            item
            for item in found
            if longer - timedelta(hours=2) < item.received_at
            and item.received_at <= NOW - timedelta(minutes=stopped[item.metric_key])
        ]
    )

    before = assess_component(evidence, evaluated_at=shorter)
    after = assess_component(evidence, evaluated_at=longer)

    if before.degradation_score is not None:
        assert after.degradation_score is not None
        assert after.degradation_score >= before.degradation_score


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
