from datetime import timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from limnopulse_core.domain.calibrations import (
    DEFAULT_CALIBRATION_VALIDITY,
    CalibrationEvidenceLabel,
    CalibrationRecord,
    CalibrationSource,
    CalibrationStatus,
    CalibrationValidityBasis,
    assess_calibration,
)
from tests.support.health_evidence import NOW, OXYGEN, SALINITY, calibration

SECOND = timedelta(seconds=1)

records = st.lists(
    st.builds(
        lambda digit, days, validity, metric: calibration(
            digit,
            performed_age=timedelta(days=days),
            valid_until=None if validity is None else NOW + timedelta(days=validity - days),
            metric_key=metric,
        ),
        digit=st.sampled_from("0123456789abcdef"),
        days=st.integers(-5, 200),
        validity=st.none() | st.integers(1, 300),
        metric=st.sampled_from([OXYGEN, SALINITY]),
    ),
    max_size=6,
    unique_by=lambda record: record.calibration_id,
)


def test_no_record_is_unknown_and_not_overdue() -> None:
    result = assess_calibration([], metric_key=OXYGEN, evaluated_at=NOW)

    assert result.status is CalibrationStatus.UNKNOWN
    assert result.evidence is CalibrationEvidenceLabel.NO_CURRENT_EVIDENCE
    assert (result.calibration_id, result.valid_until, result.validity_basis) == (None, None, None)


def test_a_declared_validity_ends_at_its_instant() -> None:
    record = calibration(valid_until=NOW)

    before = assess_calibration([record], metric_key=OXYGEN, evaluated_at=NOW - SECOND)
    after = assess_calibration([record], metric_key=OXYGEN, evaluated_at=NOW)

    assert before.status is CalibrationStatus.CURRENT
    assert before.evidence is CalibrationEvidenceLabel.OPERATOR_RECORDED
    assert before.validity_basis is CalibrationValidityBasis.DECLARED
    assert after.status is CalibrationStatus.OVERDUE
    assert after.evidence is CalibrationEvidenceLabel.NO_CURRENT_EVIDENCE
    assert after.calibration_id == record.calibration_id


def test_a_record_without_validity_lapses_after_ninety_days() -> None:
    assert DEFAULT_CALIBRATION_VALIDITY == timedelta(days=90)
    fresh = calibration(performed_age=DEFAULT_CALIBRATION_VALIDITY - SECOND)
    lapsed = calibration(performed_age=DEFAULT_CALIBRATION_VALIDITY)

    current = assess_calibration([fresh], metric_key=OXYGEN, evaluated_at=NOW)
    overdue = assess_calibration([lapsed], metric_key=OXYGEN, evaluated_at=NOW)

    assert current.status is CalibrationStatus.CURRENT
    assert overdue.status is CalibrationStatus.OVERDUE
    assert overdue.validity_basis is CalibrationValidityBasis.POLICY_DEFAULT
    assert overdue.valid_until == NOW
    assert overdue.performed_at == lapsed.performed_at


def test_the_latest_performed_record_governs() -> None:
    older = calibration("a", performed_age=timedelta(days=9), valid_until=NOW + timedelta(days=99))
    newer = calibration("b", performed_age=timedelta(days=2), valid_until=NOW - timedelta(days=1))

    result = assess_calibration([older, newer], metric_key=OXYGEN, evaluated_at=NOW)

    assert (result.status, result.calibration_id) == (
        CalibrationStatus.OVERDUE,
        newer.calibration_id,
    )


@pytest.mark.parametrize(("first", "second"), [("a", "b"), ("b", "a")])
def test_a_correction_recorded_later_wins_whatever_its_identifier(first: str, second: str) -> None:
    original = calibration(first, valid_until=NOW + timedelta(days=9))
    correction = calibration(second, valid_until=NOW, recorded_after=SECOND)

    result = assess_calibration([correction, original], metric_key=OXYGEN, evaluated_at=NOW)

    assert result.calibration_id == correction.calibration_id
    assert result.status is CalibrationStatus.OVERDUE


@given(records, st.randoms(use_true_random=False))
def test_order_duplicates_other_metrics_and_future_records_change_nothing(
    found: list[CalibrationRecord], random: object
) -> None:
    relevant = [
        record for record in found if record.metric_key == OXYGEN and record.performed_at <= NOW
    ]
    shuffled = [*found, *found]
    random.shuffle(shuffled)

    result = assess_calibration(shuffled, metric_key=OXYGEN, evaluated_at=NOW)

    assert result == assess_calibration(relevant, metric_key=OXYGEN, evaluated_at=NOW)
    assert (result.status is CalibrationStatus.UNKNOWN) == (relevant == [])


@given(records)
def test_an_overdue_record_never_becomes_current_again(found: list[CalibrationRecord]) -> None:
    past = [record for record in found if record.performed_at <= NOW]
    states = [
        assess_calibration(past, metric_key=OXYGEN, evaluated_at=NOW + timedelta(days=days)).status
        for days in range(0, 400, 40)
    ]

    assert states == sorted(states, key=lambda state: state is CalibrationStatus.OVERDUE)


@pytest.mark.parametrize(
    "change",
    [
        {"calibration_id": "cal_1"},
        {"valid_until": NOW - timedelta(days=1)},
        {"source": "vendor_cloud"},
        {"recorded_at": NOW - timedelta(days=2)},
        {"method": "  "},
        {"reference_value": float("nan")},
        {"performed_at": NOW.replace(tzinfo=None)},
        {"certified": True},
    ],
)
def test_an_invalid_record_is_refused(change: dict[str, object]) -> None:
    values = calibration().model_dump() | change

    with pytest.raises(ValidationError):
        CalibrationRecord.model_validate(values)


def test_a_full_record_survives_a_json_round_trip() -> None:
    record = CalibrationRecord.model_validate(
        calibration().model_dump()
        | {
            "reference_standard": "air-saturated water",
            "reference_value": 8.2,
            "before_value": 7.6,
            "after_value": 8.2,
            "notes": "membrane replaced\nsecond reading stable",
            "model_profile_key": "probe.do",
            "firmware_version": "1.2.0",
        }
    )

    assert CalibrationRecord.model_validate_json(record.model_dump_json()) == record
    assert record.source is CalibrationSource.MANUAL
    assert (record.performed_by, record.method) == ("operator", "two-point")
    assert (record.reference_standard, record.reference_value) == ("air-saturated water", 8.2)
    assert (record.before_value, record.after_value) == (7.6, 8.2)
    assert record.notes == "membrane replaced\nsecond reading stable"
