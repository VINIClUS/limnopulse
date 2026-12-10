import json
import re
from datetime import datetime, timedelta, tzinfo
from random import Random
from types import MappingProxyType
from typing import Any

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from limnopulse_core.adapters.dynamodb_v2 import idempotency_key_hash
from limnopulse_core.domain.ids import is_canonical_id
from limnopulse_core.domain.ingestion import (
    INGRESS_RECEIPT_TTL,
    ComponentIngestState,
    ConnectorMark,
    IngestObservationBatch,
    IngressReceipt,
    IngressReceiptAction,
    IngressReceiptState,
    SequenceEvent,
    build_ingest_marks,
    classify_component_sequence,
    decide_receipt_replay,
    new_ingress_receipt,
)
from limnopulse_core.domain.metric_catalog import metric_catalog
from limnopulse_core.domain.provider_ingress import ProviderStream, provider_ingress_id
from limnopulse_core.domain.telemetry_v2 import (
    NormalizationVersions,
    QualityFlag,
    observation_event_id,
)
from limnopulse_core.domain.v2_common import PROVIDER_KEY_PATTERN
from limnopulse_ingress.services.ingestion import ingest_request_sha256
from limnopulse_workers.services.telemetry_pipeline import PipelineOutcome
from scripts.dev.sensor_sim import EntryPoint, deliveries
from tests.formal.test_tla_conformance_ingest import spec_receipt_transitions, spec_sequence_table
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    COMPONENT,
    DEVICE,
    RECEIVED,
    TENANT,
    canonical_observation,
    envelope,
)
from tests.support.property_strategies import (
    HEX_DIGITS,
    canonical_ids,
    fixed_offsets,
    safe_ids,
    utc_instants,
)
from tests.support.sensor_sim_strategies import device_identities, simulation_configs

MICROSECOND = timedelta(microseconds=1)
TTL_US = INGRESS_RECEIPT_TTL // MICROSECOND
SEQUENCE_TABLE = {(time, sequence): event for time, sequence, event in spec_sequence_table()}
RECEIPT_TRANSITIONS = spec_receipt_transitions()
SKEW_FLAGS = frozenset({QualityFlag.CLOCK_SKEW_FUTURE, QualityFlag.CLOCK_SKEW_PAST_EXTREME})
KEYS = [definition.metric_key for definition in metric_catalog()]
INGESTED = RECEIVED + timedelta(seconds=5)

sha256_hex = st.text(alphabet=HEX_DIGITS, min_size=64, max_size=64)
idempotency_keys = st.text(min_size=8, max_size=128)
source_values = st.integers(-(2**53) + 1, 2**53 - 1) | st.floats(
    allow_nan=False, allow_infinity=False
)
receipt_ages = st.integers(-3 * TTL_US, 3 * TTL_US) | st.sampled_from(
    [TTL_US - 1, TTL_US, TTL_US + 1, 0, -1]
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


@st.composite
def request_bodies(draw: st.DrawFn) -> dict[str, Any]:
    config = draw(simulation_configs())
    identity = draw(device_identities())
    items = deliveries(config, identity, EntryPoint.HTTPS)
    assume(items)
    body = draw(st.sampled_from(items))["body"]
    observations = [
        {**item, "observed_at": datetime.fromisoformat(item["observed_at"])}
        for item in body["observations"]
    ]
    return {**body, "observations": observations}


def render(body: dict[str, Any], zone: tzinfo, rng: Random) -> str:
    def shuffled(item: dict[str, Any]) -> dict[str, Any]:
        keys = list(item)
        rng.shuffle(keys)
        return {key: item[key] for key in keys}

    observations = [
        shuffled({**item, "observed_at": item["observed_at"].astimezone(zone).isoformat()})
        for item in body["observations"]
    ]
    return json.dumps(shuffled({**body, "observations": observations}))


def receipt(created: datetime, request: str, state: IngressReceiptState) -> IngressReceipt:
    claimed = new_ingress_receipt(
        integration_account_id=ACCOUNT,
        tenant_id=TENANT,
        key_sha256="a" * 64,
        request_sha256=request,
        ingress_id="ing_" + "4" * 32,
        received_at=created,
        mapping_versions=NormalizationVersions(),
        created_at=created,
    )
    return claimed.model_copy(update={"state": state})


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
    request_bodies(),
    fixed_offsets(),
    fixed_offsets(),
    st.randoms(use_true_random=False),
    st.none() | st.text(min_size=1, max_size=8),
)
def test_a_retried_request_hashes_the_same_however_it_is_serialized(
    body: dict[str, Any], zone: tzinfo, other_zone: tzinfo, rng: Random, connector: str | None
) -> None:
    first = IngestObservationBatch.model_validate_json(render(body, zone, rng))
    retried = IngestObservationBatch.model_validate_json(render(body, other_zone, rng))
    reparsed = IngestObservationBatch.model_validate(first.model_dump(mode="json"))

    digest = ingest_request_sha256(first, connector)

    assert ingest_request_sha256(retried, connector) == digest
    assert ingest_request_sha256(reparsed, connector) == digest
    assert ingest_request_sha256(first, (connector or "") + "+") != digest


@given(request_bodies(), source_values)
def test_a_changed_value_is_a_different_request(body: dict[str, Any], value: float) -> None:
    original = body["observations"][0]["value"]
    changed = {
        **body,
        "observations": [{**body["observations"][0], "value": value}, *body["observations"][1:]],
    }

    first = IngestObservationBatch.model_validate(body)
    second = IngestObservationBatch.model_validate(changed)

    same = json.dumps(original) == json.dumps(value)
    assert (ingest_request_sha256(first, None) == ingest_request_sha256(second, None)) == same


@given(
    utc_instants(datetime(2000, 1, 1), datetime(2200, 1, 1)),
    receipt_ages,
    st.sampled_from([IngressReceiptState.PENDING, IngressReceiptState.ENQUEUED]),
    sha256_hex,
    sha256_hex | st.just("b" * 64),
)
def test_receipt_replay_follows_the_tla_receipt_transitions(
    created: datetime, age_us: int, state: IngressReceiptState, stored: str, request: str
) -> None:
    now = created + age_us * MICROSECOND
    action = decide_receipt_replay(receipt(created, stored, state), request_sha256=request, now=now)

    if now - created >= INGRESS_RECEIPT_TTL:
        assert action == IngressReceiptAction.ADMIT
        assert (state.value, "pending") in RECEIPT_TRANSITIONS
    elif request != stored:
        assert action == IngressReceiptAction.CONFLICT
    elif state == IngressReceiptState.ENQUEUED:
        assert action == IngressReceiptAction.REPLAY
    else:
        assert action == IngressReceiptAction.RESUME
        assert {("pending", "pending"), ("pending", "enqueued")} <= RECEIPT_TRANSITIONS
    assert decide_receipt_replay(None, request_sha256=request, now=now) == (
        IngressReceiptAction.ADMIT
    )
    assert ("absent", "pending") in RECEIPT_TRANSITIONS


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
        for delivery in deliveries(config, identity, EntryPoint.HTTPS)
        for item in delivery["body"]["observations"]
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
