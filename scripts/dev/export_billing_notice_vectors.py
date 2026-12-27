import argparse
import json
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

from limnopulse_core.domain.billing_notices import BillingNoticeIntent, NoticeStep
from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from limnopulse_workers.billing_notice_outbox import intent_to_item

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/billing_notice_vectors.json"
WEB_URL = "https://limnopulse.com"
WORKFLOW = "billing-notice"
NOTICE_PATH = "/settings/billing"

CASES: tuple[dict[str, Any], ...] = (
    {
        "step": NoticeStep.TRIAL_ENDING,
        "caused_at": "2027-01-15T00:00:00Z",
        "round": 1,
        "effective_at": "2027-01-15T00:00:00Z",
        "send_until": "2027-01-15T00:00:00Z",
        "created_at": "2027-01-12T06:30:00Z",
        "date_text": "15/01/2027 00:00 UTC",
    },
    {
        "step": NoticeStep.PAID_PERIOD_ENDING,
        "caused_at": "2027-02-28T23:59:59.999999Z",
        "round": 1,
        "effective_at": "2027-02-28T23:59:59.999999Z",
        "send_until": "2027-02-28T23:59:59.999999Z",
        "created_at": "2027-02-26T00:00:00Z",
        "date_text": "28/02/2027 23:59 UTC",
    },
    {
        "step": NoticeStep.PAYMENT_FAILED,
        "caused_at": "2027-03-01T12:00:00.000001Z",
        "round": 1,
        "effective_at": "2027-03-08T12:00:00.000001Z",
        "send_until": "2027-03-08T12:00:00.000001Z",
        "created_at": "2027-03-01T12:00:01Z",
        "date_text": "08/03/2027 12:00 UTC",
    },
    {
        "step": NoticeStep.RESTRICTED,
        "caused_at": "2027-03-08T12:00:00Z",
        "round": 1,
        "effective_at": "2027-03-22T12:00:00Z",
        "send_until": "2027-03-19T12:00:00Z",
        "created_at": "2027-03-08T18:00:00Z",
        "date_text": "22/03/2027 12:00 UTC",
    },
    {
        "step": NoticeStep.STOP_DUE,
        "caused_at": "2027-03-22T12:00:00Z",
        "round": 1,
        "effective_at": "2027-03-22T18:00:00Z",
        "send_until": "2027-03-22T18:00:00Z",
        "created_at": "2027-03-19T18:00:00Z",
        "date_text": "22/03/2027 18:00 UTC",
    },
    {
        "step": NoticeStep.STOP_DUE,
        "caused_at": "2027-03-22T12:00:00Z",
        "round": 12,
        "effective_at": "2027-03-28T18:00:00Z",
        "send_until": "2027-03-28T18:00:00Z",
        "created_at": "2027-03-25T18:00:00Z",
        "date_text": "28/03/2027 18:00 UTC",
    },
    {
        "step": NoticeStep.STOPPED,
        "caused_at": "2027-12-31T21:00:00Z",
        "round": 1,
        "effective_at": "2027-12-31T21:00:00Z",
        "send_until": "2028-01-30T21:00:00Z",
        "created_at": "2027-12-31T21:00:00Z",
        "date_text": "31/12/2027 21:00 UTC",
    },
)
TENANT = "tnt_1"
RECIPIENT = "user_01"


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _vector(case: dict[str, Any]) -> dict[str, Any]:
    intent = BillingNoticeIntent(
        tenant_id=TENANT,
        step=case["step"],
        caused_at=_instant(case["caused_at"]),
        round=case["round"],
        effective_at=_instant(case["effective_at"]),
        send_until=_instant(case["send_until"]),
        created_at=_instant(case["created_at"]),
    )
    fields = ("limnopulse:delivery:v2", intent.outbox_id, "billing", RECIPIENT)
    delivery_id = f"del_{sha256('\0'.join(fields).encode()).hexdigest()}"
    return {
        "name": f"{intent.step.value}_round_{intent.round}",
        "input": {
            "tenant_id": TENANT,
            "recipient_id": RECIPIENT,
            "step": intent.step.value,
            "caused_at": case["caused_at"],
            "round": intent.round,
            "effective_at": case["effective_at"],
            "send_until": case["send_until"],
            "created_at": case["created_at"],
            "web_url": WEB_URL,
        },
        "outbox_id": intent.outbox_id,
        "record": intent_to_item(intent),
        "delivery_id": delivery_id,
        "trigger": {
            "name": WORKFLOW,
            "to": {"subscriberId": notification_subscriber_id(TENANT, RECIPIENT)},
            "payload": {
                "kind": "billing",
                "step": intent.step.value,
                "date": case["date_text"],
                "tenantId": TENANT,
                "url": f"{WEB_URL}{NOTICE_PATH}",
            },
            "transactionId": delivery_id,
        },
    }


def render() -> str:
    document = {"schema_version": 1, "vectors": [_vector(case) for case in CASES]}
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
