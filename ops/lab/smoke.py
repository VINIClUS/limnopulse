#!/usr/bin/env python3
from __future__ import annotations

import json
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

DEFAULT_MARKER_PATH = "/etc/vinisantana-lab"
DEFAULT_API_URL = "http://127.0.0.1:8000"
DEFAULT_EXTERNAL_DEVICE_ID = "local-device-001"
INGEST_OBSERVATIONS_PATH = "/ingest/v2/observations"
INGEST_TOKEN_PREFIX = "lpi_"
CONNECTOR_VERSION = "limnopulse-lab-smoke/1"
REQUEST_TIMEOUT_SECONDS = 10
HEALTH_DEADLINE_SECONDS = 60
HEALTH_RETRY_SECONDS = 2
SMOKE_FAILED = 7
LAB_MARKER_LINES = frozenset(
    {"managed_by: debian-vps-lab", "environment: lab", "target: limnopulse"}
)
READINGS = (
    ("water.temperature", "degC", 26.0),
    ("water.ph", "pH", 7.2),
    ("water.dissolved_oxygen", "mg/L", 6.0),
)


class SmokeFailure(RuntimeError):
    pass


@dataclass(frozen=True)
class IngestCredential:
    ingest_url: str
    external_device_id: str
    token: str = field(repr=False)


def api_url() -> str:
    return os.environ.get("LIMNOPULSE_LAB_API_URL", DEFAULT_API_URL)


def require_lab_marker() -> None:
    marker = Path(os.environ.get("LAB_MARKER_PATH", DEFAULT_MARKER_PATH))
    marker_lines = (
        set(marker.read_text(encoding="utf-8").splitlines()) if marker.is_file() else set()
    )
    if not LAB_MARKER_LINES.issubset(marker_lines):
        raise SmokeFailure(f"lab marker is required at {marker}")


def ingest_credential() -> IngestCredential | None:
    token_file = os.environ.get("LIMNOPULSE_LAB_INGEST_TOKEN_FILE", "").strip()
    if not token_file:
        return None
    try:
        token = Path(token_file).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise SmokeFailure(f"cannot read the ingest token file: {type(exc).__name__}") from None
    if not token.startswith(INGEST_TOKEN_PREFIX):
        raise SmokeFailure("the ingest token file does not hold an ingest token")
    return IngestCredential(
        ingest_url=os.environ.get(
            "LIMNOPULSE_LAB_INGEST_URL", f"{api_url()}{INGEST_OBSERVATIONS_PATH}"
        ),
        external_device_id=os.environ.get(
            "LIMNOPULSE_LAB_EXTERNAL_DEVICE_ID", DEFAULT_EXTERNAL_DEVICE_ID
        ),
        token=token,
    )


def wait_for_health() -> None:
    health_url = f"{api_url()}/healthz"
    deadline = time.monotonic() + HEALTH_DEADLINE_SECONDS
    while time.monotonic() < deadline:
        try:
            with urlopen(
                Request(health_url, method="GET"), timeout=REQUEST_TIMEOUT_SECONDS
            ) as response:
                if json.loads(response.read().decode("utf-8")) == {"status": "ok"}:
                    return
        except (OSError, ValueError):
            pass
        time.sleep(HEALTH_RETRY_SECONDS)
    raise SmokeFailure(
        f"LimnoPulse API did not become healthy within {HEALTH_DEADLINE_SECONDS} seconds"
    )


def build_batch(external_device_id: str, observed_at: datetime) -> dict[str, Any]:
    timestamp = (
        observed_at.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    )
    return {
        "external_device_id": external_device_id,
        "observations": [
            {
                "metric_key": metric_key,
                "value": value,
                "source_unit": source_unit,
                "observed_at": timestamp,
            }
            for metric_key, source_unit, value in READINGS
        ],
    }


def post_batch(credential: IngestCredential, batch: dict[str, Any]) -> str:
    request = Request(
        credential.ingest_url,
        data=json.dumps(batch).encode("utf-8"),
        method="POST",
        headers={
            "Authorization": f"Bearer {credential.token}",
            "Content-Type": "application/json",
            "Idempotency-Key": str(uuid.uuid4()),
            "X-Connector-Version": CONNECTOR_VERSION,
        },
    )
    try:
        with urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            status = response.status
            accepted = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        raise SmokeFailure(f"the ingest batch was rejected with status {exc.code}") from None
    except (OSError, ValueError) as exc:
        raise SmokeFailure(f"the ingest batch failed: {type(exc).__name__}") from None
    if status != 202:
        raise SmokeFailure(f"the ingest batch returned status {status}, not 202")
    if not isinstance(accepted, dict) or accepted.get("accepted_observations") != len(
        batch["observations"]
    ):
        raise SmokeFailure("the ingest batch was not accepted in full")
    return str(accepted.get("ingress_id"))


def main() -> int:
    try:
        require_lab_marker()
        credential = ingest_credential()
        wait_for_health()
        if credential is None:
            print(
                "limnopulse lab smoke: health passed; no ingest credential, so no batch was posted"
            )
            return 0
        ingress_id = post_batch(
            credential, build_batch(credential.external_device_id, datetime.now(UTC))
        )
    except SmokeFailure as exc:
        print(f"limnopulse lab smoke: {exc}", file=sys.stderr)
        return SMOKE_FAILED
    print(f"limnopulse lab smoke: health passed; ingest batch accepted as {ingress_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
