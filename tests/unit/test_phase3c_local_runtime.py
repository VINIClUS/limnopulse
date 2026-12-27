from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from tests.support.local_workers import local_env

ROOT = Path(__file__).resolve().parents[2]


ELASTICMQ_CONF = ROOT / "compose" / "elasticmq" / "elasticmq.conf"
QUEUE_DEFAULTS = (
    "defaultVisibilityTimeout = 60 seconds",
    "delay = 0 seconds",
)
WORKER_QUEUES = {
    "limnopulse-provisioning-commands": "limnopulse-provisioning-commands-dlq",
    "limnopulse-device-connection-events": "limnopulse-device-connection-events-dlq",
    "limnopulse-billing-events": "limnopulse-billing-events-dlq",
}


def _block_body(text: str, header: re.Match[str]) -> str:
    depth, index = 0, header.end() - 1
    while True:
        if text[index] == "{":
            depth += 1
        elif text[index] == "}":
            depth -= 1
            if depth == 0:
                return text[header.end() : index]
        index += 1


def _elasticmq_queues_block(config: str) -> str:
    headers = list(re.finditer(r"^queues\s*\{", config, re.MULTILINE))
    assert len(headers) == 1
    return _block_body(config, headers[0])


def _elasticmq_queue_header(config: str, queue: str) -> re.Match[str]:
    """Locate one queue declaration inside the top-level ``queues {}`` block."""
    queues = _elasticmq_queues_block(config)
    headers = list(re.finditer(rf'^\s*"{re.escape(queue)}"\s*\{{', queues, re.MULTILINE))
    assert len(headers) == 1, queue
    return headers[0]


def _elasticmq_queue_lines(config: str, queue: str) -> list[str]:
    """Return the normalized body lines of one ElasticMQ queue block."""
    queues = _elasticmq_queues_block(config)
    body = _block_body(queues, _elasticmq_queue_header(config, queue))
    return [line.strip() for line in body.splitlines() if line.strip()]


def test_elasticmq_defines_only_redriven_worker_queues() -> None:
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    service = compose["services"]["elasticmq"]
    config = (ROOT / "compose" / "elasticmq" / "elasticmq.conf").read_text(encoding="utf-8")

    assert service["image"].startswith("softwaremill/elasticmq-native:")
    assert not service["image"].endswith(":latest")
    assert service["ports"] == ["127.0.0.1:9324:9324"]
    assert "./compose/elasticmq/elasticmq.conf:/opt/elasticmq.conf:ro" in service["volumes"]
    assert "healthcheck" in service
    assert "Action=ListQueues" in " ".join(service["healthcheck"]["test"])
    declared = re.findall(r'^\s*"([^"]+)"\s*\{', _elasticmq_queues_block(config), re.MULTILINE)
    assert sorted(declared) == sorted([*WORKER_QUEUES, *WORKER_QUEUES.values()])
    for queue, dlq in WORKER_QUEUES.items():
        lines = _elasticmq_queue_lines(config, queue)
        assert lines[-4:] == [
            "deadLettersQueue {",
            f'name = "{dlq}"',
            "maxReceiveCount = 8",
            "}",
        ], queue
        assert sum("deadLettersQueue" in line for line in lines) == 1, queue
        assert "deadLettersQueue" not in " ".join(_elasticmq_queue_lines(config, dlq)), dlq
    assert config.count("maxReceiveCount = 8") == len(WORKER_QUEUES)


def test_elasticmq_defines_no_telemetry_queue() -> None:
    config = ELASTICMQ_CONF.read_text(encoding="utf-8")

    assert "telemetry" not in config
    assert "RedriveAllowPolicy" not in config
    assert "redrive-allow" not in config.lower()


@pytest.mark.parametrize(("queue", "dlq"), sorted(WORKER_QUEUES.items()))
def test_elasticmq_defines_each_worker_queue_and_dlq_exactly(queue: str, dlq: str) -> None:
    config = ELASTICMQ_CONF.read_text(encoding="utf-8")

    assert _elasticmq_queue_lines(config, dlq) == [
        *QUEUE_DEFAULTS,
        "receiveMessageWait = 0 seconds",
    ]
    assert _elasticmq_queue_lines(config, queue) == [
        "defaultVisibilityTimeout = 120 seconds",
        "delay = 0 seconds",
        "receiveMessageWait = 20 seconds",
        "deadLettersQueue {",
        f'name = "{dlq}"',
        "maxReceiveCount = 8",
        "}",
    ]
    dlq_at = _elasticmq_queue_header(config, dlq).start()
    assert dlq_at < _elasticmq_queue_header(config, queue).start()


def test_the_local_relay_hands_off_to_the_loopback_provider_fake() -> None:
    services = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))["services"]
    for legacy in (
        "notification-relay",
        "notification-worker",
        "telegram-notification-worker",
        "telegram-bot-api-fake",
    ):
        assert legacy not in services
    fake = services["novu-fake"]
    relay = local_env("notification-relay")

    assert fake["profiles"] == ["notifications"]
    assert fake["ports"] == ["127.0.0.1:8089:8080"]
    assert fake["volumes"] == ["./compose/wiremock/novu:/home/wiremock/mappings:ro"]
    assert relay["NOVU_BASE_URL"] == "http://127.0.0.1:8089"
    assert relay["NOVU_SECRET_KEY"] == "local-novu-key"
    assert relay["NOTIFICATION_HANDOFF_ENABLED"] == "true"
    assert relay["LIMNOPULSE_WEB_URL"] == "http://localhost:3000"
    assert not [key for key in relay if key.startswith(("SQS_", "SES_", "TELEGRAM_"))]


def test_the_provider_fake_answers_the_two_calls_the_relay_makes() -> None:
    mappings = ROOT / "compose" / "wiremock" / "novu"
    trigger = json.loads((mappings / "trigger.json").read_text(encoding="utf-8"))
    runs = json.loads((mappings / "runs.json").read_text(encoding="utf-8"))

    assert sorted(path.name for path in mappings.iterdir()) == ["runs.json", "trigger.json"]
    assert trigger["request"] == {"method": "POST", "urlPath": "/v1/events/trigger"}
    assert trigger["response"]["status"] == 201
    assert trigger["response"]["jsonBody"]["data"]["status"] == "processed"
    assert runs["request"]["method"] == "GET"
    assert runs["request"]["urlPath"] == "/v1/notifications"
    assert set(runs["request"]["queryParameters"]) == {"transactionId"}
    assert runs["response"]["status"] == 200
    assert runs["response"]["jsonBody"] == {"data": []}


def test_no_go_worker_has_a_container_image() -> None:
    # ADR-020: Docker never runs a Go worker.
    for dockerfile in ("Dockerfile.notifications", "Dockerfile.alert-evaluator"):
        assert not (ROOT / dockerfile).exists()
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    for name, service in compose["services"].items():
        dockerfile = (service.get("build") or {}).get("dockerfile", "")
        assert dockerfile in (
            "",
            "Dockerfile.api",
            "Dockerfile.python-workers",
            "Dockerfile.telemetry-stream",
        ), name
    assert "go build" not in (ROOT / "Dockerfile.python-workers").read_text(encoding="utf-8")


def test_environment_example_exposes_the_relay_local_contract() -> None:
    environment = (ROOT / ".env.example").read_text(encoding="utf-8")

    for line in (
        "NOVU_BASE_URL=http://localhost:8089",
        "NOVU_SECRET_KEY=local-novu-key",
        "NOTIFICATION_HANDOFF_ENABLED=true",
        "LIMNOPULSE_WEB_URL=http://localhost:3000",
    ):
        assert f"\n{line}\n" in environment
    for retired in ("SQS_NOTIFICATION_JOBS_URL", "SQS_TELEGRAM_JOBS_URL", "SES_"):
        assert retired not in environment
