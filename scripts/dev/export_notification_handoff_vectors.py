import argparse
import json
from hashlib import sha256
from pathlib import Path
from typing import Any

from limnopulse_core.domain.metric_catalog import metric_presentation_pt_br
from limnopulse_core.domain.notification_handoff import notification_subscriber_id

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/notification_handoff_vectors.json"
WEB_URL = "https://limnopulse.com"

CASES: tuple[dict[str, Any], ...] = (
    {
        "name": "critical_opening_whole_asset",
        "tenant_id": "tnt_1",
        "recipient_id": "user_01",
        "event_id": "alert_01",
        "kind": "opening",
        "severity": "critical",
        "rule_name": "Oxigênio baixo",
        "asset_id": "ast_1",
        "component_id": None,
        "metric_key": "water.dissolved_oxygen",
        "operator": "<",
        "threshold": 4.0,
        "observed_value": 3.25,
        "window_start": "2026-12-23T12:00:00Z",
        "window_end": "2026-12-23T12:05:00Z",
        "threshold_text": "4 mg/L",
        "observed_text": "3,25 mg/L",
    },
    {
        "name": "critical_recovery_whole_asset",
        "tenant_id": "tnt_1",
        "recipient_id": "user_01",
        "event_id": "alert_01",
        "kind": "recovery",
        "severity": "critical",
        "rule_name": "Oxigênio baixo",
        "asset_id": "ast_1",
        "component_id": None,
        "metric_key": "water.dissolved_oxygen",
        "operator": "<",
        "threshold": 4.0,
        "observed_value": 6.0,
        "window_start": "2026-12-23T12:30:00Z",
        "window_end": "2026-12-23T12:35:00Z",
        "threshold_text": "4 mg/L",
        "observed_text": "6 mg/L",
    },
    {
        "name": "warning_opening_component_without_value",
        "tenant_id": "tenant#br",
        "recipient_id": "recipient#south/1",
        "event_id": "alert/02",
        "kind": "opening",
        "severity": "warning",
        "rule_name": '<b>pH</b> & "alto" {{subscriber.email}}',
        "asset_id": "ast_2",
        "component_id": "cmp_7",
        "metric_key": "water.temperature",
        "operator": ">=",
        "threshold": 1234.5,
        "observed_value": None,
        "window_start": "2026-12-31T23:55:00Z",
        "window_end": "2027-01-01T00:00:00Z",
        "threshold_text": "1.234,5 °C",
        "observed_text": None,
    },
)

RUN_OUTCOMES: tuple[dict[str, Any], ...] = (
    {"name": "not_started", "job_statuses": [], "outcome": "processing", "failed_steps": 0},
    {
        "name": "still_running",
        "job_statuses": ["completed", "running", "pending"],
        "outcome": "processing",
        "failed_steps": 0,
    },
    {
        "name": "inbox_only",
        "job_statuses": ["completed", "canceled", "canceled"],
        "outcome": "confirmed",
        "failed_steps": 0,
    },
    {
        "name": "one_channel_failed",
        "job_statuses": ["completed", "failed", "canceled"],
        "outcome": "confirmed",
        "failed_steps": 1,
    },
    {
        "name": "muted_by_the_subscriber",
        "job_statuses": ["skipped", "canceled", "canceled"],
        "outcome": "confirmed",
        "failed_steps": 0,
    },
    {
        "name": "every_channel_failed",
        "job_statuses": ["failed", "failed", "failed"],
        "outcome": "failed",
        "failed_steps": 3,
    },
    {
        "name": "nothing_reached_the_subscriber",
        "job_statuses": ["canceled", "failed", "canceled"],
        "outcome": "failed",
        "failed_steps": 1,
    },
    {
        "name": "unrecognized_status",
        "job_statuses": ["completed", "status_added_later"],
        "outcome": "processing",
        "failed_steps": 0,
    },
)


def _digest(*fields: str) -> str:
    return sha256("\0".join(fields).encode()).hexdigest()


def _outbox_id(event_id: str, kind: str) -> str:
    return f"outbox_{_digest('limnopulse:outbox:v2', event_id, kind)}"


def _delivery_id(event_id: str, kind: str, recipient_id: str) -> str:
    return f"del_{_digest('limnopulse:delivery:v2', event_id, kind, recipient_id)}"


def _event_url(tenant_id: str, event_id: str) -> str:
    escaped = [value.replace("#", "%23").replace("/", "%2F") for value in (tenant_id, event_id)]
    return f"{WEB_URL}/tenants/{escaped[0]}/alert-events/{escaped[1]}"


def _payload(case: dict[str, Any]) -> dict[str, str]:
    metric = metric_presentation_pt_br(case["metric_key"])
    if metric is None:
        raise ValueError(f"metric {case['metric_key']} has no pt-BR presentation")
    payload = {
        "kind": case["kind"],
        "eventId": case["event_id"],
        "ruleName": case["rule_name"],
        "assetId": case["asset_id"],
        "metricLabel": metric.label_pt_br,
        "condition": f"{case['operator']} {case['threshold_text']}",
        "windowStart": case["window_start"],
        "windowEnd": case["window_end"],
        "url": _event_url(case["tenant_id"], case["event_id"]),
    }
    if case["component_id"] is not None:
        payload["componentId"] = case["component_id"]
    if case["observed_text"] is not None:
        payload["observedValue"] = case["observed_text"]
    return payload


def _vector(case: dict[str, Any]) -> dict[str, Any]:
    delivery_id = _delivery_id(case["event_id"], case["kind"], case["recipient_id"])
    given = {
        key: value
        for key, value in case.items()
        if key not in {"name", "threshold_text", "observed_text"}
    }
    return {
        "name": case["name"],
        "input": {**given, "web_url": WEB_URL},
        "outbox_id": _outbox_id(case["event_id"], case["kind"]),
        "delivery_id": delivery_id,
        "trigger": {
            "name": f"alert-{case['severity']}",
            "to": {
                "subscriberId": notification_subscriber_id(
                    case["tenant_id"], case["recipient_id"]
                )
            },
            "payload": _payload(case),
            "transactionId": delivery_id,
        },
    }


def render() -> str:
    document = {
        "schema_version": 1,
        "vectors": [_vector(case) for case in CASES],
        "run_outcomes": list(RUN_OUTCOMES),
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
