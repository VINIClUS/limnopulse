from pathlib import Path

import yaml

from tests.support.local_workers import local_env

ROOT = Path(__file__).resolve().parents[2]


def test_local_telegram_worker_has_an_isolated_queue_and_the_fake_transport() -> None:
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    fake = compose["services"]["telegram-bot-api-fake"]
    # ADR-020: the worker, the relay and the evaluator run as executables
    # (scripts/dev/run_worker.sh); Compose keeps only the Bot API fake.
    relay = local_env("notification-relay")
    worker = local_env("telegram-worker")
    evaluator = local_env("alert-evaluator")

    assert worker["SQS_TELEGRAM_JOBS_URL"].endswith("/limnopulse-telegram-notification-jobs")
    assert worker["REDIS_ADDR"] == "127.0.0.1:6379"
    assert worker["TELEGRAM_DELIVERY_ENABLED"] == "true"
    assert worker["TELEGRAM_BOT_API_BASE_URL"] == "http://127.0.0.1:8089"
    assert fake["ports"] == ["127.0.0.1:8089:8080"]
    assert relay["TELEGRAM_DELIVERY_ENABLED"] == "true"
    assert evaluator["TELEGRAM_DELIVERY_ENABLED"] == "true"
    assert relay["SQS_TELEGRAM_JOBS_URL"].endswith("/limnopulse-telegram-notification-jobs")
    assert fake["profiles"] == ["notifications"]

    elasticmq = (ROOT / "compose" / "elasticmq" / "elasticmq.conf").read_text(encoding="utf-8")
    assert '"limnopulse-telegram-notification-jobs"' in elasticmq
    assert '"limnopulse-telegram-notification-jobs-dlq"' in elasticmq
    assert "maxReceiveCount = 8" in elasticmq
