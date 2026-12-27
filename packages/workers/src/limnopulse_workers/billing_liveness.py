import tempfile
from pathlib import Path

from limnopulse_workers.aws_iot_provisioning_liveness import (
    EXIT_HEALTHY,
    EXIT_UNHEALTHY,
)
from limnopulse_workers.aws_iot_provisioning_liveness import healthcheck as _stamp_healthcheck

BILLING_WORKER = "billing"
LIVENESS_FILE_NAME = "limnopulse-billing.liveness"


def liveness_path() -> Path:
    return Path(tempfile.gettempdir()) / LIVENESS_FILE_NAME


def healthcheck(path: Path | None = None) -> int:
    stamped = _stamp_healthcheck(path or liveness_path(), worker=BILLING_WORKER)
    if stamped != EXIT_HEALTHY:
        return stamped
    from limnopulse_core.adapters.stripe_billing import api_version_matches

    if not api_version_matches():
        print(f"{BILLING_WORKER} worker unhealthy: the SDK does not speak the pinned API version")
        return EXIT_UNHEALTHY
    return EXIT_HEALTHY
