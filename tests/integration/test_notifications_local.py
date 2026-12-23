import json
import os
import subprocess
import time
import urllib.request
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import EndpointConnectionError

from limnopulse_core.domain.notification_handoff import notification_subscriber_id
from scripts.dev.init_dynamodb import ensure_table
from tests.support.notification_relay import (
    RELAY_SCHEMA_VERSION,
    ROLES,
    ROOT,
    WEB_URL,
    RelayWorld,
    build_roles,
    clean_environment,
    delivery_id,
    fixed,
    outbox_id,
    relay_index,
)
from tests.support.novu_fake import NovuFake, Reply, running_novu_fake

DYNAMODB_URL = "http://127.0.0.1:8001"
WIREMOCK_URL = "http://127.0.0.1:8089"
TENANT = "tnt_integration"
RECIPIENT = "user_integration"
EVENT = f"alert_{uuid.uuid4().hex}"
MINUTE = timedelta(minutes=1)
HELP_REQUESTS = {
    "alert-evaluator": (["run", "-h"], "alert-evaluator run"),
    "notification-relay": (["-h"], "notification-relay"),
    "limnopulse-admin": (["backfill-schedule", "-h"], "limnopulse-admin backfill-schedule"),
}

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_NOTIFICATION_INTEGRATION") != "1",
    reason="set RUN_NOTIFICATION_INTEGRATION=1 after starting DynamoDB Local and the Novu fake",
)


@pytest.fixture(scope="session")
def binaries(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_roles(tmp_path_factory.mktemp("notification-bin"))


@pytest.fixture
def table() -> Iterator[Any]:
    options: dict[str, Any] = {
        "region_name": "us-east-1",
        "endpoint_url": DYNAMODB_URL,
        "aws_access_key_id": "local",
        "aws_secret_access_key": "local",
        "config": Config(connect_timeout=2, read_timeout=5, retries={"max_attempts": 1}),
    }
    client = boto3.client("dynamodb", **options)
    name = f"LimnopulseNotificationsIntegration-{uuid.uuid4().hex[:12]}"
    try:
        ensure_table(client, name, include_alert_indexes=True)
    except EndpointConnectionError as error:
        pytest.fail(f"start DynamoDB Local (docker compose up -d dynamodb-local): {error}")
    try:
        yield boto3.resource("dynamodb", **options).Table(name)
    finally:
        client.delete_table(TableName=name)


@pytest.fixture
def novu() -> Iterator[NovuFake]:
    with running_novu_fake() as fake:
        yield fake
        assert fake.peak_concurrency <= 1
        assert all(len(runs) <= 1 for runs in fake.runs.values())
        assert fake.unauthorized == 0


@pytest.fixture
def world(binaries: Path, table: Any, novu: NovuFake) -> RelayWorld:
    current = RelayWorld(binaries, table, DYNAMODB_URL, novu.url)
    current.add_member(TENANT, RECIPIENT)
    return current


def seed_incident(
    world: RelayWorld,
    *,
    kinds: tuple[str, ...] = ("opening",),
    status: str = "open",
    age: timedelta = MINUTE,
) -> None:
    at = datetime.now(UTC) - age
    world.table.put_item(
        Item={
            "PK": f"TENANT#{TENANT}",
            "SK": f"ALERT_EVENT#{EVENT}",
            "entity_type": "alert_event",
            "tenant_id": TENANT,
            "event_id": EVENT,
            "rule_id": "rule_1",
            "rule_name": "Oxigênio baixo",
            "severity": "critical",
            "status": status,
            "asset_id": "ast_1",
            "metric_key": "water.dissolved_oxygen",
            "operator": "<",
            "threshold": Decimal(4),
        }
    )
    for kind in kinds:
        opening = kind == "opening"
        identity = outbox_id(EVENT, kind)
        world.table.put_item(
            Item={
                "PK": f"TENANT#{TENANT}",
                "SK": f"NOTIFICATION_OUTBOX#{identity}",
                "entity_type": "notification_outbox",
                "relay_schema_version": RELAY_SCHEMA_VERSION,
                "outbox_id": identity,
                "event_id": EVENT,
                "tenant_id": TENANT,
                "rule_id": "rule_1",
                "kind": kind,
                "status": "ready" if opening else "blocked",
                "depends_on_outbox_id": "" if opening else outbox_id(EVENT, "opening"),
                "created_at": fixed(at),
                "expansion_status": "pending",
                "evaluation_window_start": fixed(at - 5 * MINUTE),
                "evaluation_window_end": fixed(at),
                "evaluated_at": fixed(at),
                "evaluation_value": Decimal("3.25"),
                **relay_index("INTENT" if opening else "DEPENDENCY", TENANT, identity, at),
            }
        )


def opening(world: RelayWorld) -> dict[str, Any]:
    return world.delivery(EVENT, "opening", RECIPIENT)


def fan_out(world: RelayWorld) -> None:
    summary = world.relay()
    assert summary["intents_processed"] == 1 and summary["attempts"] == 0


def test_every_role_prints_its_usage(binaries: Path) -> None:
    assert set(HELP_REQUESTS) == set(ROLES)
    for role, (arguments, heading) in HELP_REQUESTS.items():
        completed = subprocess.run(
            [str(binaries / role), *arguments],
            cwd=ROOT,
            env=clean_environment({}),
            capture_output=True,
            check=False,
            text=True,
            timeout=30,
        )
        output = completed.stdout + completed.stderr
        assert completed.returncode == 0 and f"Usage of {heading}" in output, output


def test_an_incident_reaches_every_active_member_once(world: RelayWorld, novu: NovuFake) -> None:
    world.add_member(TENANT, "user_second")
    world.add_member(TENANT, "user_gone", status="removed")
    seed_incident(world, kinds=("opening", "recovery"))
    fan_out(world)

    first = world.relay()
    assert first["accepted"] == 2 and first["attempts"] == 2
    assert opening(world)["state"] == "accepted"
    confirmed = []
    for _ in range(4):
        world.pass_time(MINUTE)
        novu.settle()
        confirmed.append(world.relay()["confirmed"])
    assert confirmed[0] == 2 and sum(confirmed) == 4

    subscribers = {notification_subscriber_id(TENANT, name) for name in (RECIPIENT, "user_second")}
    assert sorted(novu.sent()) == sorted(
        (kind, subscriber) for kind in ("opening", "recovery") for subscriber in subscribers
    )
    request = next(item for item in novu.triggers if item["payload"]["kind"] == "opening")
    assert request["name"] == "alert-critical"
    assert request["payload"]["url"] == f"{WEB_URL}/tenants/{TENANT}/alert-events/{EVENT}"
    assert request["payload"]["condition"] == "< 4 mg/L"
    assert request["payload"]["observedValue"] == "3,25 mg/L"
    assert world.relay()["backlog"] == 0


@pytest.mark.parametrize(
    ("reply", "category"),
    [
        (Reply.SILENT_AFTER_ACCEPT, "handoff_ambiguous"),
        (Reply.SERVER_ERROR_AFTER_ACCEPT, "handoff_ambiguous"),
    ],
)
def test_an_answer_lost_after_acceptance_is_found_by_the_lookup(
    world: RelayWorld, novu: NovuFake, reply: Reply, category: str
) -> None:
    seed_incident(world)
    fan_out(world)
    novu.replies.append(reply)

    assert world.relay(exit_code=2)["error_categories"] == {category: 1}
    assert opening(world)["state"] == "pending"
    world.pass_time(MINUTE)
    novu.settle()
    summary = world.relay()

    assert summary["accepted"] == 1 and summary["attempts"] == 0
    assert len(novu.triggers) == 1 and len(novu.lookups) == 1


@pytest.mark.parametrize("reply", [Reply.SILENT, Reply.SERVER_ERROR])
def test_a_request_that_never_landed_is_sent_again_after_the_lookup(
    world: RelayWorld, novu: NovuFake, reply: Reply
) -> None:
    seed_incident(world)
    fan_out(world)
    novu.replies.append(reply)

    world.relay(exit_code=2)
    assert world.relay()["backlog"] == 0
    world.pass_time(MINUTE)
    novu.settle()
    summary = world.relay()

    assert summary["accepted"] == 1 and summary["attempts"] == 1
    assert len(novu.triggers) == 2 and len(novu.lookups) == 1
    assert opening(world)["attempt_count"] == 2


def test_a_rate_limit_is_respected_for_as_long_as_the_provider_asks(
    world: RelayWorld, novu: NovuFake
) -> None:
    seed_incident(world)
    fan_out(world)
    novu.replies.append(Reply.RATE_LIMITED)

    assert world.relay(exit_code=2)["error_categories"] == {"handoff_retryable": 1}
    assert opening(world)["last_attempt_outcome"] == "rejected"
    world.pass_time(MINUTE)
    assert world.relay()["backlog"] == 0
    world.pass_time(MINUTE + timedelta(seconds=5))

    assert world.relay()["accepted"] == 1
    assert len(novu.triggers) == 2


@pytest.mark.parametrize("reply", [Reply.NOT_PROCESSED, Reply.INVALID_PAYLOAD])
def test_a_refused_trigger_fails_for_good(world: RelayWorld, novu: NovuFake, reply: Reply) -> None:
    seed_incident(world, kinds=("opening", "recovery"))
    fan_out(world)
    novu.replies.append(reply)

    summary = world.relay(exit_code=2)
    assert summary["failed"] == 1
    assert opening(world)["settlement_reason"] == "handoff_rejected"
    for _ in range(3):
        world.pass_time(MINUTE)
        world.relay()

    recovery = world.delivery(EVENT, "recovery", RECIPIENT)
    assert (recovery["state"], recovery["settlement_reason"]) == (
        "cancelled",
        "opening_not_accepted",
    )
    assert len(novu.triggers) == 1


def test_a_crash_after_acceptance_does_not_notify_twice(world: RelayWorld, novu: NovuFake) -> None:
    seed_incident(world)
    fan_out(world)
    novu.replies.append(Reply.SILENT_AFTER_ACCEPT)
    process = world.start("notification-relay")
    deadline = time.monotonic() + 10
    while not novu.triggers and time.monotonic() < deadline:
        time.sleep(0.02)
    process.kill()
    process.communicate(timeout=10)

    interrupted = opening(world)
    assert (interrupted["state"], interrupted["attempt_count"]) == ("pending", 1)
    assert "relay_lease_owner" in interrupted
    assert world.relay()["work_processed"] == 0
    world.pass_time(MINUTE)
    novu.settle()
    summary = world.relay()

    assert summary["accepted"] == 1 and summary["attempts"] == 0
    assert len(novu.triggers) == 1


def test_a_run_that_reached_nobody_fails_and_a_partial_one_counts_its_channels(
    world: RelayWorld, novu: NovuFake
) -> None:
    world.add_member(TENANT, "user_second")
    seed_incident(world)
    fan_out(world)
    world.relay()
    outcomes = [
        {"in_app": "failed", "email": "failed", "chat": "canceled"},
        {"in_app": "completed", "email": "failed", "chat": "canceled"},
    ]
    for runs, jobs in zip(novu.runs.values(), outcomes, strict=True):
        runs[0].jobs = jobs
    world.pass_time(MINUTE)
    novu.settle()

    summary = world.relay()

    assert (summary["failed"], summary["confirmed"], summary["channel_failures"]) == (1, 1, 1)


def test_an_accepted_delivery_without_a_run_ends_unknown(world: RelayWorld, novu: NovuFake) -> None:
    seed_incident(world)
    fan_out(world)
    world.relay()
    novu.runs.clear()
    world.pass_time(timedelta(hours=6))

    assert world.relay()["unknown"] == 1
    assert opening(world)["settlement_reason"] == "run_unresolved"


def test_a_member_removed_after_the_fan_out_is_not_notified(
    world: RelayWorld, novu: NovuFake
) -> None:
    seed_incident(world)
    fan_out(world)
    world.add_member(TENANT, RECIPIENT, status="removed")

    assert world.relay()["deliveries_cancelled"] == 1
    assert opening(world)["settlement_reason"] == "recipient_membership_inactive"
    assert novu.triggers == []


@pytest.mark.parametrize(
    ("status", "age", "notified"),
    [
        ("resolved", timedelta(minutes=55), True),
        ("resolved", timedelta(minutes=65), False),
        ("open", timedelta(days=3), True),
    ],
)
def test_only_old_and_resolved_incidents_are_silenced(
    world: RelayWorld, novu: NovuFake, status: str, age: timedelta, notified: bool
) -> None:
    seed_incident(world, status=status, age=age)
    fan_out(world)
    summary = world.relay()

    assert (summary["accepted"], summary["deliveries_cancelled"]) == (notified, not notified)
    assert len(novu.triggers) == notified
    if not notified:
        assert opening(world)["settlement_reason"] == "incident_resolved"


def test_the_kill_switch_keeps_the_backlog_for_later(world: RelayWorld, novu: NovuFake) -> None:
    seed_incident(world)
    fan_out(world)
    world.pass_time(10 * MINUTE)

    stopped = world.relay(NOTIFICATION_HANDOFF_ENABLED="false")
    assert stopped["handoff_disabled"] and stopped["backlog"] == 1
    assert stopped["oldest_backlog_age_seconds"] >= 600
    assert novu.triggers == []

    assert world.relay()["accepted"] == 1


def test_a_fan_out_larger_than_a_page_continues_where_it_stopped(
    world: RelayWorld, novu: NovuFake
) -> None:
    for number in range(4):
        world.add_member(TENANT, f"user_{number}")
    seed_incident(world)
    summaries = [world.relay("--fanout-page-size=2") for _ in range(4)]

    assert [summary["deliveries_created"] for summary in summaries] == [2, 2, 1, 0]
    assert sum(summary["accepted"] for summary in summaries) == 5
    assert len({subscriber for _, subscriber in novu.sent()}) == 5


def test_two_relays_at_once_notify_once(world: RelayWorld, novu: NovuFake) -> None:
    for number in range(8):
        world.add_member(TENANT, f"user_{number}")
    seed_incident(world)
    fan_out(world)
    commands = [world.start("notification-relay") for _ in range(3)]
    summaries = [json.loads(process.communicate(timeout=60)[0]) for process in commands]

    assert sum(summary["accepted"] for summary in summaries) == 9
    assert len(novu.triggers) == 9


def test_the_relay_works_against_the_compose_fake(binaries: Path, table: Any) -> None:
    for mapping in sorted((ROOT / "compose/wiremock/novu").glob("*.json")):
        request = urllib.request.Request(
            f"{WIREMOCK_URL}/__admin/mappings",
            data=mapping.read_bytes(),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            urllib.request.urlopen(request, timeout=5).close()
        except OSError as error:
            pytest.fail(f"start the Novu fake (docker compose up -d novu-fake): {error}")
    world = RelayWorld(binaries, table, DYNAMODB_URL, WIREMOCK_URL)
    world.add_member(TENANT, RECIPIENT)
    seed_incident(world)
    fan_out(world)

    assert world.relay()["accepted"] == 1
    assert opening(world)["delivery_id"] == delivery_id(EVENT, "opening", RECIPIENT)
    world.pass_time(MINUTE)
    assert world.relay()["deliveries_processed"] == 1
    assert opening(world)["state"] == "accepted"
