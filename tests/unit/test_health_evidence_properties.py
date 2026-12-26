from datetime import timedelta

from hypothesis import given
from hypothesis import strategies as st

from limnopulse_api.services.health import (
    MAX_WINDOW_ROWS,
    split_observations,
    window_row_limit,
)
from limnopulse_core.domain.telemetry_v2 import StoredObservation
from tests.support.health_evidence import COMPONENT, OXYGEN, SALINITY, reading
from tests.support.health_evidence_kits import OTHER_COMPONENT

READINGS = st.lists(
    st.builds(
        reading,
        st.integers(0, 40).map(lambda minutes: timedelta(minutes=minutes)),
        metric_key=st.sampled_from([OXYGEN, SALINITY]),
        component_id=st.sampled_from([COMPONENT, OTHER_COMPONENT, "cmp_" + "e" * 32]),
    ),
    max_size=20,
)
KNOWN = (COMPONENT, OTHER_COMPONENT)


@given(READINGS, READINGS)
def test_every_known_event_lands_once_on_its_own_component(
    latest: list[StoredObservation], window: list[StoredObservation]
) -> None:
    split = split_observations(latest, window, KNOWN)

    assert set(split) == set(KNOWN)
    for component_id, items in split.items():
        expected = {i.event_id for i in (*latest, *window) if i.component_id == component_id}
        assert len(items) == len(expected)
        assert {item.event_id for item in items} == expected
        assert {item.component_id for item in items} <= {component_id}


@given(READINGS)
def test_merging_the_same_page_twice_changes_nothing(items: list[StoredObservation]) -> None:
    assert split_observations(items, items, KNOWN) == split_observations(items, [], KNOWN)


@given(st.integers(0, 10_000))
def test_the_row_limit_is_positive_bounded_and_monotone(components: int) -> None:
    limit = window_row_limit(components)

    assert 1 <= limit <= MAX_WINDOW_ROWS
    assert limit <= window_row_limit(components + 1)
