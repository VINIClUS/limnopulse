import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from limnopulse_core.domain.billing import FIRST_INSTANT, LAST_INSTANT
from limnopulse_core.domain.billing_events import (
    BILLING_EVENT_SCHEMA,
    MAX_BILLING_EVENT_BYTES,
    BillingEvent,
    parse_billing_event,
)
from scripts.dev import export_billing_event_vectors as exporter

VECTORS = json.loads(
    (Path(__file__).resolve().parents[2] / "testdata/billing_event_vectors.json").read_text(
        encoding="utf-8"
    )
)
IDENTIFIERS = st.from_regex(r"[A-Za-z0-9_-]{1,255}", fullmatch=True)
EVENTS = st.builds(
    BillingEvent,
    event_id=IDENTIFIERS,
    event_type=st.from_regex(r"[a-z0-9_]{1,20}(\.[a-z0-9_]{1,20}){0,4}", fullmatch=True),
    livemode=st.booleans(),
    created=st.datetimes(
        FIRST_INSTANT.replace(tzinfo=None),
        LAST_INSTANT.replace(tzinfo=None),
        timezones=st.just(UTC),
    ),
    customer_id=st.none() | IDENTIFIERS,
    subscription_id=st.none() | IDENTIFIERS,
)


def test_the_vectors_are_the_ones_the_exporter_renders() -> None:
    assert exporter.OUTPUT_PATH.read_text(encoding="utf-8") == exporter.render()
    assert (VECTORS["schema"], VECTORS["max_bytes"]) == (
        BILLING_EVENT_SCHEMA,
        MAX_BILLING_EVENT_BYTES,
    )


@pytest.mark.parametrize("vector", VECTORS["accepted"], ids=lambda vector: vector["name"])
def test_an_accepted_vector_is_read_and_written_unchanged(vector: dict[str, str]) -> None:
    assert parse_billing_event(vector["body"]).to_json() == vector["body"]
    assert sorted(json.loads(vector["body"])) == [
        "created",
        "customer_id",
        "event_id",
        "event_type",
        "livemode",
        "subscription_id",
    ]


@pytest.mark.parametrize("vector", VECTORS["rejected"], ids=lambda vector: vector["name"])
def test_a_rejected_vector_is_refused(vector: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        parse_billing_event(vector["body"])


@given(EVENTS)
def test_an_event_survives_the_wire_within_its_size(event: BillingEvent) -> None:
    body = event.to_json()

    assert parse_billing_event(body) == event
    assert len(body.encode()) <= MAX_BILLING_EVENT_BYTES


@given(st.text() | st.binary().map(lambda raw: raw.decode("utf-8", errors="surrogateescape")))
def test_any_other_text_is_a_value_error(body: str) -> None:
    with pytest.raises(ValueError):
        parse_billing_event(body)


def test_a_body_above_the_limit_is_refused_before_it_is_parsed() -> None:
    event = parse_billing_event(VECTORS["accepted"][0]["body"])

    with pytest.raises(ValueError, match="larger than its limit"):
        parse_billing_event(event.to_json() + " " * MAX_BILLING_EVENT_BYTES)


def test_a_naive_instant_is_refused() -> None:
    values = dict(parse_billing_event(VECTORS["accepted"][0]["body"]))

    with pytest.raises(ValueError):
        BillingEvent.model_validate({**values, "created": datetime(2027, 1, 1)})
