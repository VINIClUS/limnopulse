import contextlib
import json
import logging
import math
import os
import tempfile
import threading
import time
from collections.abc import Callable
from pathlib import Path

logger = logging.getLogger("limnopulse.provisioning")

HEALTHCHECK = "healthcheck"
LIVENESS_FILE_NAME = "limnopulse-aws-iot-provisioning.liveness"
EXIT_HEALTHY = 0
EXIT_UNHEALTHY = 1
EXIT_STALLED = 1
PROVISIONING_WORKER = "provisioning"


def liveness_path() -> Path:
    return Path(tempfile.gettempdir()) / LIVENESS_FILE_NAME


class LivenessStamp:
    def __init__(
        self,
        path: Path,
        *,
        stall_after_seconds: float,
        wall_clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        worker: str = PROVISIONING_WORKER,
    ) -> None:
        self.path = path
        self.worker = worker
        self.stall_after_seconds = stall_after_seconds
        self._wall_clock = wall_clock
        self._monotonic = monotonic
        self._last_mark = monotonic()
        self._failing = False

    def mark(self) -> None:
        self._last_mark = self._monotonic()
        body = json.dumps(
            {"marked_at": self._wall_clock(), "stall_after_seconds": self.stall_after_seconds}
        )
        temporary = self.path.with_name(f"{self.path.name}.tmp")
        try:
            temporary.write_text(body, encoding="utf-8")
            os.replace(temporary, self.path)
        except OSError as error:
            if not self._failing:
                logger.warning(
                    "%s liveness stamp not written (%s)", self.worker, type(error).__name__
                )
            self._failing = True
        else:
            self._failing = False

    def seconds_since_mark(self) -> float:
        return self._monotonic() - self._last_mark


def healthcheck(
    path: Path | None = None,
    *,
    wall_clock: Callable[[], float] = time.time,
    worker: str = PROVISIONING_WORKER,
) -> int:
    stamp_path = liveness_path() if path is None else path
    try:
        stamp = json.loads(stamp_path.read_text(encoding="utf-8"))
        marked_at = float(stamp["marked_at"])
        stall_after = float(stamp["stall_after_seconds"])
    except FileNotFoundError:
        print(f"{worker} worker unhealthy: no liveness stamp")
        return EXIT_UNHEALTHY
    except (OSError, ValueError, TypeError, KeyError):
        print(f"{worker} worker unhealthy: unreadable liveness stamp")
        return EXIT_UNHEALTHY
    age = wall_clock() - marked_at
    if not (math.isfinite(age) and age <= stall_after):
        print(
            f"{worker} worker unhealthy: last liveness mark {age:.0f} s ago "
            f"(threshold {stall_after:.0f} s)"
        )
        return EXIT_UNHEALTHY
    return EXIT_HEALTHY


class LivenessWatchdog:
    def __init__(
        self,
        stamp: LivenessStamp,
        *,
        on_stall: Callable[[], None],
        exit_grace_seconds: float,
        check_every_seconds: float = 5.0,
        force_exit: Callable[[int], object] = os._exit,
    ) -> None:
        self._stamp = stamp
        self._on_stall = on_stall
        self._exit_grace = exit_grace_seconds
        self._check_every = check_every_seconds
        self._force_exit = force_exit
        self._disarmed = threading.Event()
        self._stalled = threading.Event()
        self._thread = threading.Thread(
            target=self._watch, name=f"{stamp.worker}-liveness", daemon=True
        )

    @property
    def stalled(self) -> bool:
        return self._stalled.is_set()

    def start(self) -> None:
        self._thread.start()

    def disarm(self) -> None:
        self._disarmed.set()

    def close(self) -> None:
        self._disarmed.set()
        if not self._stalled.is_set() and self._thread.is_alive():
            self._thread.join()

    def join(self, timeout: float | None = None) -> None:
        self._thread.join(timeout)

    def _watch(self) -> None:
        while not self._disarmed.wait(self._check_every):
            silent = self._stamp.seconds_since_mark()
            if silent <= self._stamp.stall_after_seconds:
                continue
            self._stalled.set()
            _say(
                f"{self._stamp.worker} worker stalled: no liveness mark for {int(silent)} s "
                f"(threshold {int(self._stamp.stall_after_seconds)} s)"
            )
            with contextlib.suppress(Exception):
                self._on_stall()
            time.sleep(self._exit_grace)
            _say(f"{self._stamp.worker} worker did not exit after the stall; forcing exit 1")
            self._force_exit(EXIT_STALLED)
            return


def _say(line: str) -> None:
    with contextlib.suppress(OSError):
        os.write(2, f"{line}\n".encode())
