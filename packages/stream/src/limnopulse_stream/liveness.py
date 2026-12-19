import json
import math
import os
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

HEALTHCHECK = "healthcheck"
LIVENESS_FILE_NAME = "limnopulse-telemetry-stream.liveness"
EXIT_HEALTHY = 0
EXIT_UNHEALTHY = 1


def liveness_path() -> Path:
    return Path(tempfile.gettempdir()) / LIVENESS_FILE_NAME


def mark(path: Path, *, stall_after_seconds: float, now: Callable[[], float] = time.time) -> None:
    temporary = path.with_name(f"{path.name}.tmp")
    temporary.write_text(
        json.dumps({"marked_at": now(), "stall_after_seconds": stall_after_seconds}),
        encoding="utf-8",
    )
    os.replace(temporary, path)


def healthcheck(path: Path | None = None, *, now: Callable[[], float] = time.time) -> int:
    path = liveness_path() if path is None else path
    try:
        stamp = json.loads(path.read_text(encoding="utf-8"))
        marked_at = float(stamp["marked_at"])
        stall_after = float(stamp["stall_after_seconds"])
    except FileNotFoundError:
        print("telemetry stream unhealthy: no liveness stamp")
        return EXIT_UNHEALTHY
    except (OSError, ValueError, TypeError, KeyError):
        print("telemetry stream unhealthy: unreadable liveness stamp")
        return EXIT_UNHEALTHY
    age = now() - marked_at
    if not (math.isfinite(age) and age <= stall_after):
        print(
            f"telemetry stream unhealthy: last mark {age:.0f} s ago (threshold {stall_after:.0f} s)"
        )
        return EXIT_UNHEALTHY
    return EXIT_HEALTHY
