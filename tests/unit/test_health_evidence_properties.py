from hypothesis import given
from hypothesis import strategies as st

from limnopulse_api.services.health import (
    MAX_WINDOW_ROWS,
    split_observations,
    window_row_limit,
)
from limnopulse_core.domain.telemetry_v2 import QualityFlag, StoredObservation
from tests.support.health_evidence import COMPONENT, NOW, simulated_readings
from tests.support.health_evidence_kits import OTHER_COMPONENT
from tests.support.sensor_sim_strategies import health_windows

KNOWN = (COMPONENT, OTHER_COMPONENT)
OWNERS = st.sampled_from([*KNOWN, "cmp_" + "e" * 32])


def _owned(item: StoredObservation, component_id: str, replay: bool) -> StoredObservation:
    flags = {*item.quality_flags, QualityFlag.REPLAY} if replay else item.quality_flags
    return item.model_copy(
        update={"component_id": component_id, "quality_flags": tuple(sorted(flags))}
    )


@st.composite
def _pages(draw: st.DrawFn) -> tuple[list[StoredObservation], list[StoredObservation]]:
    simulated = simulated_readings(draw(health_windows(NOW)))
    items = [_owned(item, draw(OWNERS), draw(st.booleans())) for item in simulated]
    if not items:
        return [], []
    page = st.lists(st.sampled_from(items), max_size=20)
    return draw(page), draw(page)


@given(_pages())
def test_every_known_copy_lands_once_on_its_own_component(
    pages: tuple[list[StoredObservation], list[StoredObservation]],
) -> None:
    latest, window = pages
    split = split_observations(latest, window, KNOWN)

    assert set(split) == set(KNOWN)
    for component_id, items in split.items():
        expected = {i for i in (*latest, *window) if i.component_id == component_id}
        assert len(items) == len(expected)
        assert set(items) == expected
        assert {item.component_id for item in items} <= {component_id}


@given(_pages())
def test_merging_the_same_page_twice_changes_nothing(
    pages: tuple[list[StoredObservation], list[StoredObservation]],
) -> None:
    items, _ = pages
    assert split_observations(items, items, KNOWN) == split_observations(items, [], KNOWN)


@given(st.integers(0, 10_000))
def test_the_row_limit_is_positive_bounded_and_monotone(components: int) -> None:
    limit = window_row_limit(components)

    assert 1 <= limit <= MAX_WINDOW_ROWS
    assert limit <= window_row_limit(components + 1)
