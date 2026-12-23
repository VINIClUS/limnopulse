import json
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

SECRET_KEY = "local-novu-key"
RUN_LATENCY_SECONDS = 0.3


class Reply(StrEnum):
    PROCESSED = "processed"
    SILENT_AFTER_ACCEPT = "silent_after_accept"
    SILENT = "silent"
    RATE_LIMITED = "rate_limited"
    SERVER_ERROR = "server_error"
    SERVER_ERROR_AFTER_ACCEPT = "server_error_after_accept"
    NOT_PROCESSED = "not_processed"
    INVALID_PAYLOAD = "invalid_payload"


ACCEPTING = frozenset({Reply.PROCESSED, Reply.SILENT_AFTER_ACCEPT, Reply.SERVER_ERROR_AFTER_ACCEPT})
SILENT = frozenset({Reply.SILENT, Reply.SILENT_AFTER_ACCEPT})
ANSWERS: dict[Reply, tuple[int, dict[str, Any]]] = {
    Reply.PROCESSED: (201, {"data": {"acknowledged": True, "status": "processed"}}),
    Reply.RATE_LIMITED: (429, {"message": "Too many requests"}),
    Reply.SERVER_ERROR: (503, {"message": "Service unavailable"}),
    Reply.SERVER_ERROR_AFTER_ACCEPT: (502, {"message": "Bad gateway"}),
    Reply.NOT_PROCESSED: (201, {"data": {"acknowledged": True, "status": "trigger_not_active"}}),
    Reply.INVALID_PAYLOAD: (400, {"message": "payload is not valid"}),
}
DELIVERED = {"in_app": "completed", "email": "completed", "chat": "canceled"}


@dataclass
class Run:
    visible_at: float
    jobs: dict[str, str]


@dataclass
class NovuFake:
    silence_seconds: float = 6.0
    replies: list[Reply] = field(default_factory=list)
    channels: dict[str, str] = field(default_factory=lambda: dict(DELIVERED))
    triggers: list[dict[str, Any]] = field(default_factory=list)
    lookups: list[str] = field(default_factory=list)
    runs: dict[str, list[Run]] = field(default_factory=dict)
    unauthorized: int = 0
    peak_concurrency: int = 0
    url: str = ""
    _open: dict[str, int] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _closing: threading.Event = field(default_factory=threading.Event)

    def trigger(self, request: dict[str, Any]) -> tuple[int, dict[str, Any]] | None:
        transaction = str(request["transactionId"])
        with self._lock:
            reply = self.replies.pop(0) if self.replies else Reply.PROCESSED
            self.triggers.append(request)
            overlapping = self._open.get(transaction, 0)
            self._open[transaction] = overlapping + 1
            self.peak_concurrency = max(self.peak_concurrency, overlapping + 1)
            runs = self.runs.setdefault(transaction, [])
            if reply in ACCEPTING and (not runs or overlapping):
                runs.append(Run(time.monotonic() + RUN_LATENCY_SECONDS, dict(self.channels)))
        if reply in SILENT:
            self._closing.wait(self.silence_seconds)
        with self._lock:
            self._open[transaction] -= 1
        return ANSWERS.get(reply)

    def notifications(self, transaction: str) -> dict[str, Any]:
        with self._lock:
            self.lookups.append(transaction)
            visible = [
                run for run in self.runs.get(transaction, []) if run.visible_at <= time.monotonic()
            ]
        return {
            "data": [
                {
                    "transactionId": transaction,
                    "jobs": [{"type": "trigger", "status": "completed"}]
                    + [{"type": kind, "status": status} for kind, status in run.jobs.items()],
                }
                for run in visible
            ]
        }

    def settle(self) -> None:
        self._closing.set()
        deadline = time.monotonic() + 5
        while any(self._open.values()) and time.monotonic() < deadline:
            time.sleep(0.01)
        time.sleep(RUN_LATENCY_SECONDS)
        self._closing.clear()

    def sent(self) -> list[tuple[str, str]]:
        return [(item["payload"]["kind"], item["to"]["subscriberId"]) for item in self.triggers]

    def close(self) -> None:
        self._closing.set()


class _Server(ThreadingHTTPServer):
    def __init__(self, fake: NovuFake) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.fake = fake


class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send(self, status: int, body: dict[str, Any]) -> None:
        encoded = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        if status == 429:
            self.send_header("Retry-After", "120")
        self.end_headers()
        self.wfile.write(encoded)

    def _authorized(self) -> bool:
        if self.headers.get("Authorization") == f"ApiKey {SECRET_KEY}":
            return True
        self.server.fake.unauthorized += 1
        self._send(401, {"message": "API Key not found"})
        return False

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if not self._authorized():
            return
        if self.path != "/v1/events/trigger":
            self._send(404, {"message": "not found"})
            return
        answer = self.server.fake.trigger(json.loads(body))
        if answer is not None:
            self._send(*answer)

    def do_GET(self) -> None:
        target = urlsplit(self.path)
        if not self._authorized():
            return
        if target.path != "/v1/notifications":
            self._send(404, {"message": "not found"})
            return
        transaction = parse_qs(target.query).get("transactionId", [""])[0]
        self._send(200, self.server.fake.notifications(transaction))


@contextmanager
def running_novu_fake() -> Iterator[NovuFake]:
    fake = NovuFake()
    server = _Server(fake)
    fake.url = f"http://127.0.0.1:{server.server_address[1]}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield fake
    finally:
        fake.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
