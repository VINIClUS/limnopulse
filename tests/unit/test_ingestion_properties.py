import re
from datetime import datetime, timedelta, tzinfo
from random import Random
from types import MappingProxyType

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_v2 import idempotency_key_hash
from limnopulse_core.domain.ids import is_canonical_id
from limnopulse_core.domain.ingestion import (
    ComponentIngestState,
    ConnectorMark,
    SequenceEvent,
    build_ingest_marks,
    classify_component_sequence,
)
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id
from limnopulse_core.domain.telemetry_v2 import (
    QualityFlag,
    observation_event_id,
)
from limnopulse_core.domain.v2_common import PROVIDER_KEY_PATTERN
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome
from scripts.dev.sensor_sim import deliveries
from tests.formal.test_tla_conformance_ingest import spec_sequence_table
from tests.support.ingestion_contract_kits import (
    COMPONENT,
    DEVICE,
    RECEIVED,
    TENANT,
    canonical_observation,
    envelope,
)
from tests.support.property_strategies import (
    canonical_ids,
    fixed_offsets,
    safe_ids,
    utc_instants,
)
from tests.support.sensor_sim_strategies import device_identities, simulation_configs

MICROSECOND = timedelta(microseconds=1)
SEQUENCE_TABLE = {(time, sequence): event for time, sequence, event in spec_sequence_table()}
SKEW_FLAGS = frozenset({QualityFlag.CLOCK_SKEW_FUTURE, QualityFlag.CLOCK_SKEW_PAST_EXTREME})
KEYS = [definition.metric_key for definition in metric_catalog()]
INGESTED = RECEIVED + timedelta(seconds=5)

idempotency_keys = st.text(min_size=8, max_size=128)
source_values = st.integers(-(2**53) + 1, 2**53 - 1) | st.floats(
    allow_nan=False, allow_infinity=False
)


def time_relation(previous: tuple[datetime, int], pair: tuple[datetime, int]) -> str:
    if pair[0] > previous[0]:
        return "after"
    return "same" if pair[0] == previous[0] else "before"


def sequence_relation(previous: tuple[datetime, int], pair: tuple[datetime, int]) -> str:
    if pair[1] == previous[1] + 1:
        return "next"
    if pair[1] > previous[1] + 1:
        return "skip"
    return "same" if pair[1] == previous[1] else "back"


def component_state(previous: tuple[datetime, int] | None) -> ComponentIngestState | None:
    if previous is None:
        return None
    return ComponentIngestState(
        tenant_id=TENANT,
        component_id=COMPONENT,
        device_id=DEVICE,
        last_observed_at=previous[0],
        last_observed_sequence=previous[1],
    )


def tla_classification(
    previous: tuple[datetime, int] | None, pairs: list[tuple[datetime, int | None]]
) -> tuple[str, ...]:
    events: list[str] = []
    for observed_at, sequence in sorted({pair for pair in pairs if pair[1] is not None}):
        pair = (observed_at, sequence)
        key = (
            ("none", "none")
            if previous is None
            else (time_relation(previous, pair), sequence_relation(previous, pair))
        )
        events.append(SEQUENCE_TABLE[key])
        if SEQUENCE_TABLE[key] != "late":
            previous = pair
    return tuple(events)


previous_pairs = st.tuples(
    utc_instants(datetime(1971, 1, 1), datetime(2260, 1, 1)), st.integers(0, 10**6)
)


@st.composite
def successor(draw: st.DrawFn, previous: tuple[datetime, int]) -> tuple[datetime, int]:
    shift = draw(st.sampled_from([0, 1, -1]) | st.integers(-(10**12), 10**12))
    step = draw(st.integers(-3, 3) | st.integers(-(10**6), 10**6))
    return previous[0] + shift * MICROSECOND, max(0, previous[1] + step)


@st.composite
def delivered_pairs(draw: st.DrawFn) -> list[tuple[datetime, int | None]]:
    base = draw(utc_instants(datetime(1971, 1, 1), datetime(2260, 1, 1)))
    return draw(
        st.lists(
            st.tuples(
                st.integers(-5, 5).map(lambda minutes: base + timedelta(minutes=minutes)),
                st.none() | st.integers(0, 12),
            ),
            max_size=8,
        )
    )


@given(idempotency_keys, idempotency_keys)
def test_idempotency_key_hashes_are_deterministic_and_injective(first: str, second: str) -> None:
    digest = idempotency_key_hash(first)

    assert re.fullmatch(r"[0-9a-f]{64}", digest)
    assert idempotency_key_hash(first) == digest
    assert (idempotency_key_hash(second) == digest) == (first == second)


@given(st.text(max_size=7) | st.text(min_size=129, max_size=160))
def test_idempotency_keys_outside_8_to_128_characters_are_refused(key: str) -> None:
    with pytest.raises(ValueError, match="8 to 128"):
        idempotency_key_hash(key)


@given(
    st.from_regex(PROVIDER_KEY_PATTERN, fullmatch=True),
    canonical_ids("di"),
    canonical_ids("di"),
    st.sampled_from(ProviderStream),
    st.binary(min_size=1, max_size=64),
    st.binary(min_size=1, max_size=64),
)
def test_a_redelivered_provider_payload_keeps_its_ingress_id(
    provider: str,
    integration: str,
    other_integration: str,
    stream: ProviderStream,
    payload: bytes,
    other_payload: bytes,
) -> None:
    ingress = provider_ingress_id(provider, integration, stream, payload)
    other_stream = next(item for item in ProviderStream if item != stream)

    assert provider_ingress_id(provider, integration, stream, bytes(payload)) == ingress
    assert is_canonical_id(ingress, "ing")
    assert (provider_ingress_id(provider, integration, stream, other_payload) == ingress) == (
        other_payload == payload
    )
    assert (provider_ingress_id(provider, other_integration, stream, payload) == ingress) == (
        other_integration == integration
    )
    assert provider_ingress_id(provider, integration, other_stream, payload) != ingress


@given(
    safe_ids(),
    canonical_ids("cmp"),
    st.sampled_from(KEYS),
    utc_instants(),
    fixed_offsets(),
    st.integers(1, 10**12),
)
def test_an_observation_identity_follows_its_instant_only(
    tenant: str,
    component: str,
    metric_key: str,
    observed: datetime,
    zone: tzinfo,
    nudge_us: int,
) -> None:
    event = observation_event_id(tenant, component, metric_key, observed)

    assert observation_event_id(tenant, component, metric_key, observed.astimezone(zone)) == event
    assert is_canonical_id(event, "obs")
    later = observed + nudge_us * MICROSECOND
    assert observation_event_id(tenant, component, metric_key, later) != event


@given(previous_pairs.flatmap(lambda previous: st.tuples(st.just(previous), successor(previous))))
def test_one_observation_is_classified_by_the_tla_truth_table(
    case: tuple[tuple[datetime, int], tuple[datetime, int]],
) -> None:
    previous, pair = case

    (event,) = classify_component_sequence(component_state(previous), [pair])

    assert (
        event.value
        == SEQUENCE_TABLE[(time_relation(previous, pair), sequence_relation(previous, pair))]
    )
    assert classify_component_sequence(None, [pair]) == (
        SequenceEvent(SEQUENCE_TABLE[("none", "none")]),
    )


@given(st.none() | previous_pairs, delivered_pairs())
def test_a_batch_is_classified_like_the_tla_model_folds_it(
    previous: tuple[datetime, int] | None, pairs: list[tuple[datetime, int | None]]
) -> None:
    events = classify_component_sequence(component_state(previous), pairs)

    assert tuple(event.value for event in events) == tla_classification(previous, pairs)


@given(st.none() | previous_pairs, delivered_pairs(), st.randoms(use_true_random=False))
def test_classification_ignores_delivery_order_and_redelivery(
    previous: tuple[datetime, int] | None,
    pairs: list[tuple[datetime, int | None]],
    rng: Random,
) -> None:
    redelivered = pairs + pairs[: len(pairs) // 2]
    rng.shuffle(redelivered)
    state = component_state(previous)

    assert classify_component_sequence(state, redelivered) == classify_component_sequence(
        state, pairs
    )


FLAG_SETS = [
    (),
    (QualityFlag.DELAYED,),
    (QualityFlag.CLOCK_SKEW_FUTURE,),
    (QualityFlag.CLOCK_SKEW_PAST_EXTREME, QualityFlag.DELAYED),
]


@st.composite
def readings(draw: st.DrawFn) -> list[tuple[datetime, int | None, tuple[QualityFlag, ...]]]:
    config = draw(simulation_configs())
    identity = draw(device_identities())
    metric = config.metrics[0]
    simulated = [
        item
        for delivery in deliveries(config, identity)
        for item in delivery["device_payload"]["observations"]
        if item["metric_key"] == metric
    ][:6]
    assume(simulated)
    size = len(simulated)
    flags = draw(st.lists(st.sampled_from(FLAG_SETS), min_size=size, max_size=size))
    return [
        (datetime.fromisoformat(item["observed_at"]), item.get("sequence"), flag)
        for item, flag in zip(simulated, flags, strict=True)
    ]


@given(readings(), st.booleans())
def test_marks_hold_the_largest_unskewed_pair_and_replays_mark_nothing(
    batch: list[tuple[datetime, int | None, tuple[QualityFlag, ...]]], replay: bool
) -> None:
    accepted = tuple(
        canonical_observation(observed_at=observed_at, sequence=sequence, flags=flags)
        for observed_at, sequence, flags in batch
    )
    outcome = PipelineOutcome(
        written=None,  # type: ignore[arg-type]
        quarantined=(),
        counts=MappingProxyType({}),
        accepted=accepted,
    )

    marks = build_ingest_marks(envelope(replay=replay), outcome, ingested_at=INGESTED)

    if replay:
        assert marks.component_marks == ()
        assert marks.device_mark is None
        assert marks.connector_mark == ConnectorMark()
        return
    eligible = [
        (item.observation.observed_at, item.observation.sequence)
        for item in accepted
        if item.observation.sequence is not None and not SKEW_FLAGS & set(item.quality.flags)
    ]
    (mark,) = marks.component_marks
    assert (mark.observed_at, mark.sequence) == (max(eligible) if eligible else (None, None))
    assert (mark.received_at, mark.ingested_at) == (RECEIVED, INGESTED)
    assert marks.connector_mark.accepted_at == RECEIVED
