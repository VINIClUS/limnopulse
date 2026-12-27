import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from limnopulse_core.domain.billing_events import (
    BILLING_EVENT_SCHEMA,
    MAX_BILLING_EVENT_BYTES,
    BillingEvent,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/billing_event_vectors.json"
CREATED = datetime(2027, 1, 2, 3, 4, 5, tzinfo=UTC)
ACCEPTED = {
    "subscription": BillingEvent(
        event_id="evt_1",
        event_type="customer.subscription.updated",
        livemode=False,
        created=CREATED,
        customer_id="cus_1",
        subscription_id="sub_1",
    ),
    "customer without a subscription": BillingEvent(
        event_id="evt_2",
        event_type="invoice.paid",
        livemode=True,
        created=CREATED,
        customer_id="cus_1",
        subscription_id=None,
    ),
    "no customer": BillingEvent(
        event_id="evt_3",
        event_type="invoice.voided",
        livemode=False,
        created=CREATED,
        customer_id=None,
        subscription_id=None,
    ),
}


def _rejected() -> dict[str, dict[str, object]]:
    valid = json.loads(ACCEPTED["subscription"].to_json())
    return {
        "a key outside the list": {**valid, "amount": 100},
        "a schema key": {**valid, "schema": BILLING_EVENT_SCHEMA},
        "no event_id": {key: value for key, value in valid.items() if key != "event_id"},
        "no customer_id key": {key: value for key, value in valid.items() if key != "customer_id"},
        "a mode that is text": {**valid, "livemode": "false"},
        "an instant in epoch seconds": {**valid, "created": int(CREATED.timestamp())},
        "an instant with an offset": {**valid, "created": "2027-01-02T03:04:05.000000+00:00"},
        "an instant without microseconds": {**valid, "created": "2027-01-02T03:04:05Z"},
        "an empty object id": {**valid, "customer_id": ""},
        "an event type in upper case": {**valid, "event_type": "Invoice.Paid"},
    }


def render() -> str:
    document = {
        "schema": BILLING_EVENT_SCHEMA,
        "max_bytes": MAX_BILLING_EVENT_BYTES,
        "accepted": [{"name": name, "body": event.to_json()} for name, event in ACCEPTED.items()],
        "rejected": [
            {"name": name, "body": json.dumps(body, separators=(",", ":"))}
            for name, body in _rejected().items()
        ],
    }
    return json.dumps(document, ensure_ascii=False, indent=2) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rendered = render()
    if args.check:
        return int(not OUTPUT_PATH.exists() or OUTPUT_PATH.read_text(encoding="utf-8") != rendered)
    OUTPUT_PATH.write_text(rendered, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
