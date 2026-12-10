import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from limnopulse_api.adapters.alert_event_state import (
    reset_pending_evaluator_state,
    resolved_evaluator_state,
)

VECTORS = json.loads(
    (
        Path(__file__).resolve().parents[2] / "testdata" / "alert_evaluation_value_vectors.json"
    ).read_text(encoding="utf-8")
)
BASE_STATE: dict[str, Any] = VECTORS["go_encode_base_state"]
EVENT_ID = BASE_STATE["ActiveEventID"]
NOW = datetime(2026, 7, 15, 12, 5, tzinfo=UTC)
VALUE_KEYS = ("SchemaVersion", "LastValue", "LastQuality")
MISSING = object()

values = st.one_of(
    st.just(MISSING),
    st.none(),
    st.integers(-(10**15), 10**15),
    st.floats(allow_nan=False, allow_infinity=False),
)
qualities = st.sampled_from(
    [MISSING, "sufficient", "insufficient_data", "stale_data", "query_error"]
)
schema_versions = st.sampled_from([MISSING, 2])


def state_item(state: dict[str, Any]) -> dict[str, Any]:
    return {
        "PK": "TENANT#tnt_1",
        "SK": "ALERT_STATE#rule_1",
        "entity_type": "alert_evaluation_state",
        "state_revision": 3,
        "state_json": json.dumps(state),
    }


def stored_state(mode: str, value: object, quality: object, schema: object) -> dict[str, Any]:
    state = {**BASE_STATE, "Mode": mode}
    for key, item in (("LastValue", value), ("LastQuality", quality), ("SchemaVersion", schema)):
        if item is not MISSING:
            state[key] = item
    return state


def assert_value_keys_preserved(before: dict[str, Any], after: dict[str, Any]) -> None:
    for key in VALUE_KEYS:
        assert (key in before) == (key in after), key
        if key in before:
            assert after[key] == before[key], key
            assert type(after[key]) is type(before[key]), key
            assert json.dumps(after[key]) == json.dumps(before[key]), key


@given(values, qualities, schema_versions)
def test_resolution_keeps_any_evaluation_value_and_happens_once(
    value: object, quality: object, schema: object
) -> None:
    before = stored_state("active", value, quality, schema)

    resolved = resolved_evaluator_state(state_item(before), EVENT_ID, NOW)

    assert resolved is not None
    updated, revision = resolved
    after = json.loads(updated["state_json"])
    assert (revision, updated["state_revision"]) == (3, 4)
    assert after["Mode"] == "healthy" and after["ActiveEventID"] == ""
    assert_value_keys_preserved(before, after)
    assert resolved_evaluator_state(updated, EVENT_ID, NOW) is None
    assert resolved_evaluator_state(state_item(before), EVENT_ID + "x", NOW) is None


@given(values, qualities, schema_versions)
def test_pending_reset_keeps_any_evaluation_value_and_happens_once(
    value: object, quality: object, schema: object
) -> None:
    before = stored_state("pending", value, quality, schema)

    reset = reset_pending_evaluator_state(state_item(before), NOW)

    assert reset is not None
    updated, _ = reset
    after = json.loads(updated["state_json"])
    assert after["Mode"] == "healthy" and after["ConfirmedSlots"] == 0
    assert after["ActiveEventID"] == before["ActiveEventID"]
    assert_value_keys_preserved(before, after)
    assert reset_pending_evaluator_state(updated, NOW) is None
