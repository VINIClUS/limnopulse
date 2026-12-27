import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from fastapi.testclient import TestClient

from limnopulse_api.adapters.sqs_billing_events import SqsBillingEventPublisher
from limnopulse_api.api import stripe_webhook
from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from limnopulse_api.services.billing_events import QUEUED_EVENT_TYPES, BillingEventIntake
from limnopulse_core.domain.billing_events import parse_billing_event
from tests.support.stripe_world import (
    INVOICE_EVENT,
    NESTED,
    NESTED_OBJECT,
    SECRETS,
    StripeWorld,
    event_document,
    signed,
    signed_text,
)

PATH = "/webhooks/stripe"
PRIVATE = ("buyer@example.com", "whsec", "t=", "v1=", '"object"', "cus_1", "sub_1")


def _off_the_loop() -> None:
    with pytest.raises(RuntimeError):
        asyncio.get_running_loop()


class Verifier:
    def __init__(self) -> None:
        self.inner = StripeWorld().provider

    def verify_event(self, payload: bytes, signature: str) -> Any:
        _off_the_loop()
        return self.inner.verify_event(payload, signature)


class Queue:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.failure: Exception | None = None

    def send_message(self, **request: Any) -> dict[str, str]:
        _off_the_loop()
        if self.failure is not None:
            raise self.failure
        self.sent.append(request)
        return {"MessageId": "1"}


@pytest.fixture
def queue() -> Queue:
    return Queue()


@pytest.fixture
def http(queue: Queue, caplog: pytest.LogCaptureFixture) -> Iterator[TestClient]:
    caplog.set_level(logging.DEBUG)
    app = create_app(Settings(_env_file=None, app_env="test"))
    app.state.billing_event_intake = BillingEventIntake(
        Verifier(),
        SqsBillingEventPublisher(client=queue, queue_url="https://queue"),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        yield client
    text = "\n".join(
        caplog.handler.format(record)
        for when in ("setup", "call")
        for record in caplog.get_records(when)
    )
    assert not any(secret in text for secret in PRIVATE)


def _post(http: TestClient, payload: bytes, signature: str) -> tuple[int, Any]:
    response = http.post(PATH, content=payload, headers={"Stripe-Signature": signature})
    return response.status_code, response.json()


def _results(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        json.loads(record.getMessage())["labels"]["result"]
        for record in caplog.records
        if record.name == "limnopulse.billing.metrics"
    ]


def test_an_event_is_queued_with_its_six_identifiers(http: TestClient, queue: Queue) -> None:
    assert _post(http, *signed(INVOICE_EVENT)) == (200, {"received": True})

    (message,) = queue.sent
    assert message["QueueUrl"] == "https://queue"
    assert message["MessageAttributes"]["schema"]["StringValue"] == "billing-event@1"
    event = parse_billing_event(message["MessageBody"])
    assert (event.event_id, event.customer_id, event.subscription_id) == ("evt_1", "cus_1", "sub_1")
    assert "buyer" not in message["MessageBody"]


@pytest.mark.parametrize("secret", SECRETS)
def test_both_signing_secrets_are_accepted(secret: str, http: TestClient) -> None:
    assert _post(http, *signed(INVOICE_EVENT, secret))[0] == 200


@pytest.mark.parametrize("payload", [NESTED, NESTED_OBJECT], ids=["array", "object"])
def test_a_signed_body_nested_too_deeply_is_malformed(
    payload: str, http: TestClient, queue: Queue, caplog: pytest.LogCaptureFixture
) -> None:
    assert _post(http, *signed_text(payload))[0] == 400
    assert queue.sent == []
    assert _results(caplog) == ["malformed"]


@pytest.mark.parametrize("event_type", sorted(QUEUED_EVENT_TYPES))
def test_every_listed_event_is_queued(event_type: str, http: TestClient, queue: Queue) -> None:
    assert _post(http, *signed({**INVOICE_EVENT, "type": event_type}))[0] == 200
    assert len(queue.sent) == 1


@pytest.mark.parametrize(
    ("changes", "status", "result"),
    [
        ({"type": "customer.updated"}, 200, "ignored"),
        ({"livemode": True}, 200, "mode_mismatch"),
        ({"api_version": "2020-01-01"}, 400, "version_mismatch"),
        ({"data": {"object": "text"}}, 400, "malformed"),
    ],
)
def test_other_events_are_answered_counted_and_not_queued(
    changes: dict[str, Any],
    status: int,
    result: str,
    http: TestClient,
    queue: Queue,
    caplog: pytest.LogCaptureFixture,
) -> None:
    document = {**event_document(INVOICE_EVENT["data"]["object"]), **changes}
    assert _post(http, *signed(document))[0] == status
    assert queue.sent == []
    assert _results(caplog) == [result]


def test_a_wrong_or_missing_signature_is_refused(http: TestClient, queue: Queue) -> None:
    payload, signature = signed(INVOICE_EVENT)
    assert _post(http, payload, "t=1,v1=00") == (400, {"detail": "bad_signature"})
    assert _post(http, payload + b" ", signature)[0] == 400
    assert http.post(PATH, content=payload).status_code == 400
    old = signed(INVOICE_EVENT, age=3_600)
    assert _post(http, *old)[0] == 400
    assert queue.sent == []


@pytest.mark.parametrize(
    "failure",
    [
        ClientError({"Error": {"Code": "Throttled", "Message": "buyer@example.com"}}, "Send"),
        EndpointConnectionError(endpoint_url="https://queue"),
    ],
)
def test_a_queue_that_did_not_accept_gives_503(
    failure: Exception, http: TestClient, queue: Queue
) -> None:
    queue.failure = failure
    assert _post(http, *signed(INVOICE_EVENT)) == (503, {"detail": "queue_unavailable"})
    queue.failure = None
    assert _post(http, *signed(INVOICE_EVENT))[0] == 200


def _chunks(size: int, count: int) -> Iterator[bytes]:
    for _ in range(count):
        yield b"x" * size


def test_a_body_above_the_bound_is_refused_before_the_signature(
    http: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(*_: object) -> None:
        raise AssertionError("an oversized body reached the verifier")

    monkeypatch.setattr(BillingEventIntake, "accept", fail)
    limit = stripe_webhook.MAX_EVENT_BYTES
    assert http.post(PATH, content=b"x" * (limit + 1)).status_code == 413
    assert http.post(PATH, content=_chunks(1024, limit // 1024 + 1)).status_code == 413
    lying = http.post(PATH, content=_chunks(1024, 300), headers={"Content-Length": "10"})
    assert lying.status_code == 413
    huge = http.post(PATH, content=b"x", headers={"Content-Length": "9" * 5_000})
    assert huge.status_code == 413


class _Request:
    def __init__(self, chunks: AsyncIterator[bytes]) -> None:
        self.headers: dict[str, str] = {}
        self._chunks = chunks

    def stream(self) -> AsyncIterator[bytes]:
        return self._chunks


def test_the_read_stops_at_the_bound_and_at_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = 0

    async def endless() -> AsyncIterator[bytes]:
        nonlocal taken
        while True:
            taken += 1
            yield b"x" * 65_536

    async def silent() -> AsyncIterator[bytes]:
        await asyncio.sleep(60)
        yield b""

    async def read(chunks: AsyncIterator[bytes]) -> Any:
        return await stripe_webhook._bounded_body(_Request(chunks))  # type: ignore[arg-type]

    assert asyncio.run(read(endless())) == "too_large"
    assert taken == 5
    monkeypatch.setattr(stripe_webhook, "READ_SECONDS", 0.01)
    assert asyncio.run(read(silent())) == "too_slow"


def test_without_configuration_the_webhook_is_503() -> None:
    with TestClient(create_app(Settings(_env_file=None, app_env="test"))) as client:
        assert client.post(PATH, content=b"{}").status_code == 503


def test_the_webhook_is_not_in_the_public_contract() -> None:
    assert PATH not in create_app(Settings(_env_file=None, app_env="test")).openapi()["paths"]
