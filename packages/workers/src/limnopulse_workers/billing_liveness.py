import tempfile
from pathlib import Path

from limnopulse_workers.aws_iot_provisioning_liveness import healthcheck as _stamp_healthcheck

BILLING_WORKER = "billing"
LIVENESS_FILE_NAME = "limnopulse-billing.liveness"


def liveness_path() -> Path:
    return Path(tempfile.gettempdir()) / LIVENESS_FILE_NAME


def healthcheck(path: Path | None = None) -> int:
    return _stamp_healthcheck(path or liveness_path(), worker=BILLING_WORKER)
