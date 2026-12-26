from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from hypothesis import strategies as st

from limnopulse_core.services.provider_identity_naming import ENVIRONMENT_NAME_PATTERN
from scripts.dev.sensor_sim import (
    COUNTED_FAULTS,
    MAX_CLOCK_SKEW_SECONDS,
    DeviceIdentity,
    Excursion,
    Fault,
    FaultKind,
    LevelShift,
    Outage,
    Silence,
    SimulationConfig,
    load_profiles,
)
from tests.support.property_strategies import HEX_DIGITS, canonical_ids

PROFILE_KEYS = sorted(load_profiles())
ALL_FAULT_KINDS = tuple(FaultKind)


def faults(kind: FaultKind) -> st.SearchStrategy[Fault]:
    if kind is FaultKind.CLOCK_SKEW:
        magnitude = st.floats(-MAX_CLOCK_SKEW_SECONDS, MAX_CLOCK_SKEW_SECONDS)
    elif kind in COUNTED_FAULTS:
        magnitude = st.integers(1, 3).map(float)
    else:
        magnitude = st.floats(0.0, 20.0)
    return st.builds(Fault, kind=st.just(kind), rate=st.floats(0.0, 1.0), magnitude=magnitude)


def fault_sets(
    kinds: Sequence[FaultKind] = ALL_FAULT_KINDS,
) -> st.SearchStrategy[tuple[Fault, ...]]:
    return st.lists(st.sampled_from(kinds), unique=True).flatmap(
        lambda chosen: st.tuples(*(faults(kind) for kind in chosen))
    )


def simulation_configs(
    kinds: Sequence[FaultKind] = ALL_FAULT_KINDS,
) -> st.SearchStrategy[SimulationConfig]:
    return st.builds(
        SimulationConfig,
        seed=st.integers(0, 2**32 - 1),
        steps=st.integers(1, 25),
        interval=st.integers(1, 3600).map(lambda seconds: timedelta(seconds=seconds)),
        start=st.datetimes(
            min_value=datetime(2000, 1, 1), max_value=datetime(2200, 1, 1), timezones=st.just(UTC)
        ),
        metrics=st.lists(st.sampled_from(PROFILE_KEYS), min_size=1, unique=True).map(tuple),
        faults=fault_sets(kinds),
        first_sequence=st.integers(0, 10**6),
    )


def device_identities() -> st.SearchStrategy[DeviceIdentity]:
    return st.builds(
        DeviceIdentity,
        component_id=st.none() | canonical_ids("cmp"),
        device_integration_id=canonical_ids("di"),
        environment=st.from_regex(ENVIRONMENT_NAME_PATTERN, fullmatch=True),
        principal_id=st.none() | st.text(alphabet=HEX_DIGITS, min_size=64, max_size=64),
        with_sequence=st.booleans(),
    )


def health_windows(
    end: datetime,
    kinds: Sequence[FaultKind] = ALL_FAULT_KINDS,
    metrics: Sequence[str] = PROFILE_KEYS,
    min_metrics: int = 1,
) -> st.SearchStrategy[SimulationConfig]:
    return st.builds(
        lambda seed, steps, minutes, chosen, found: SimulationConfig(
            seed=seed,
            steps=steps,
            interval=timedelta(minutes=minutes),
            start=end - timedelta(minutes=minutes) * (steps - 1),
            metrics=tuple(chosen),
            faults=found,
        ),
        seed=st.integers(0, 2**32 - 1),
        steps=st.integers(4, 25),
        minutes=st.integers(1, 14),
        chosen=st.lists(st.sampled_from(metrics), min_size=min_metrics, max_size=3, unique=True),
        found=fault_sets(kinds) if kinds else st.just(()),
    )


def silences(metrics: Sequence[str], last_step: int) -> st.SearchStrategy[Silence]:
    return st.builds(
        Silence,
        first_step=st.integers(0, last_step),
        steps=st.none() | st.integers(1, last_step + 1),
        metric_key=st.none() | st.sampled_from(metrics),
    )


def outages(last_step: int) -> st.SearchStrategy[Outage]:
    return st.integers(0, last_step - 1).flatmap(
        lambda first: st.builds(
            Outage, first_step=st.just(first), steps=st.integers(1, last_step - first)
        )
    )


def level_shifts(metrics: Sequence[str], last_step: int) -> st.SearchStrategy[LevelShift]:
    return st.builds(
        LevelShift,
        metric_key=st.sampled_from(metrics),
        relative_change=st.floats(-2.0, 2.0),
        first_step=st.integers(0, last_step),
    )


def excursions(metrics: Sequence[str], last_step: int) -> st.SearchStrategy[Excursion]:
    return st.builds(
        Excursion,
        metric_key=st.sampled_from(metrics),
        value=st.floats(-1e3, 1e3),
        first_step=st.integers(0, last_step),
        steps=st.integers(1, last_step + 1),
    )


@st.composite
def disturbed(draw: st.DrawFn, configs: st.SearchStrategy[SimulationConfig]) -> SimulationConfig:
    config = draw(configs)
    last_step = config.steps - 1
    return replace(
        config,
        excursion=draw(st.none() | excursions(config.metrics, last_step)),
        silences=tuple(draw(st.lists(silences(config.metrics, last_step), max_size=3))),
        outage=draw(st.none() | outages(last_step)) if last_step else None,
        level_shift=draw(st.none() | level_shifts(config.metrics, last_step)),
    )
