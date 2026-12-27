from datetime import timedelta
from typing import Any

import pytest

from limnopulse_core.domain.v2_common import format_utc_timestamp
from tests.support.health_evidence import (
    COMPONENT,
    DEVICE,
    NOW,
    OXYGEN,
    SALINITY,
    calibration,
)
from tests.support.health_world import HealthWorld

DAY = timedelta(days=1)


def component_of(path: str, body: dict[str, Any]) -> dict[str, Any]:
    component: dict[str, Any] = body["components"][0] if path.startswith("/devices") else body
    return component


@pytest.mark.parametrize("path", [f"/components/{COMPONENT}/health", f"/devices/{DEVICE}/health"])
def test_the_health_answer_says_where_each_validity_comes_from(path: str) -> None:
    world = HealthWorld()
    world.add_device()
    world.mark_device()
    world.add_component()
    declared = calibration("a", performed_age=DAY, valid_until=NOW + DAY * 30)
    lapsing = calibration("b", performed_age=DAY * 2, metric_key=SALINITY)
    world.add_calibration(declared)
    world.add_calibration(lapsing)

    response = world.get(path)

    assert response.status_code == 200, response.text
    assert component_of(path, response.json())["calibrations"] == [
        {
            "metric_key": metric_key,
            "status": "current",
            "evidence": "operator_recorded",
            "calibration_id": record.calibration_id,
            "performed_at": format_utc_timestamp(record.performed_at),
            "valid_until": format_utc_timestamp(valid_until),
            "validity_basis": basis,
        }
        for metric_key, record, valid_until, basis in (
            (OXYGEN, declared, NOW + DAY * 30, "declared"),
            (SALINITY, lapsing, NOW + DAY * 88, "policy_default"),
        )
    ]
