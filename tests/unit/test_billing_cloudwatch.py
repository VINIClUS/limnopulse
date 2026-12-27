import asyncio
import json
import logging
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.stub import ANY, Stubber

from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import InvoiceState
from limnopulse_workers import billing as entrypoint
from limnopulse_workers.billing_cloudwatch import MetricsNamespace, PassMetricsPublisher
from limnopulse_workers.billing_metrics import StructuredLogBillingMetrics
from limnopulse_workers.services.billing_outcomes import PassResult
from tests.support.billing_notice_stages import InMemoryNoticeOutbox
from tests.support.billing_strategies import TENANT, invoice, subscription
from tests.support.billing_worker_world import BillingWorkerWorld, billing_event, queue_message

ROOT = Path(__file__).resolve().parents[2]
VECTOR = json.loads((ROOT / "testdata/infra/metrics.json").read_text(encoding="utf-8"))
PAID = subscription(invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1))
SECRET = "Zq9-never-logged"


class CloudWatch:
    def __init__(self, *failures: Exception) -> None:
        self.failures = list(failures)
        self.calls: list[dict[str, Any]] = []
        self.threads: list[int] = []
        self.release = threading.Event()
        self.release.set()

    def put_metric_data(self, **request: Any) -> dict[str, Any]:
        self.threads.append(threading.get_ident())
        self.release.wait(10)
        self.calls.append(request)
        if self.failures:
            raise self.failures.pop(0)
        return {}

    def sent(self, call: int = -1) -> dict[tuple[str, str | None], float]:
        found = {}
        for datum in self.calls[call]["MetricData"]:
            dimensions = {item["Name"]: item["Value"] for item in datum["Dimensions"]}
            assert dimensions.pop("Role") == "billing-worker"
            found[(datum["MetricName"], dimensions.pop("Retryable", None))] = datum["Value"]
            assert dimensions == {}
        return found


def publisher(client: Any) -> PassMetricsPublisher:
    return PassMetricsPublisher(client, MetricsNamespace.WORKERS, StructuredLogBillingMetrics())


def settings(**overrides: Any) -> entrypoint.BillingWorkerSettings:
    return entrypoint.BillingWorkerSettings(_env_file=None, **overrides)


def local_client(service: str, **_: Any) -> Any:
    return boto3.client(
        service, region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y"
    )


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> BillingWorkerWorld:
    found = BillingWorkerWorld(PAID)
    found.at_day(2)
    monkeypatch.setattr(entrypoint, "DynamoBillingRepository", lambda *_, **__: found.store)
    return found


def built(world: BillingWorkerWorld, cloudwatch: Any, **overrides: Any) -> Any:
    def factory(service: str, **options: Any) -> Any:
        return cloudwatch if service == "cloudwatch" else local_client(service, **options)

    return entrypoint.build_worker(
        settings(billing_metrics_namespace="Limnopulse/Workers", **overrides),
        provider=world.provider,
        notices=world.notices,
        client_factory=factory,
        clock=world.clock,
    )


async def settled(metrics: PassMetricsPublisher) -> None:
    async with asyncio.timeout(5):
        while metrics.sending:
            await asyncio.sleep(0.005)


async def sent_calls(cloudwatch: CloudWatch, count: int) -> None:
    async with asyncio.timeout(5):
        while len(cloudwatch.calls) < count:
            await asyncio.sleep(0.005)
    await asyncio.sleep(0.02)


@pytest.mark.parametrize("value", [None, "", "  "])
def test_without_a_namespace_no_cloudwatch_client_is_built(
    value: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("BILLING_METRICS_NAMESPACE", raising=False)
    if value is not None:
        monkeypatch.setenv("BILLING_METRICS_NAMESPACE", value)
    requested: list[str] = []

    def factory(service: str, **options: Any) -> Any:
        requested.append(service)
        return local_client(service, **options)

    entrypoint.build_worker(settings(), provider=None, client_factory=factory)

    assert requested == ["dynamodb"]


@pytest.mark.parametrize("value", [SECRET, "AWS/SQS", "limnopulse/workers"])
def test_another_namespace_stops_the_start_and_is_named(
    value: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(entrypoint._liveness, "liveness_path", lambda: tmp_path / "stamp")
    monkeypatch.setenv("BILLING_METRICS_NAMESPACE", value)

    assert entrypoint.main([]) == entrypoint.EXIT_CONFIG
    assert "1 invalid settings: BILLING_METRICS_NAMESPACE" in caplog.text
    assert value not in caplog.text


def test_the_client_has_short_timeouts_and_two_attempts(world: BillingWorkerWorld) -> None:
    configs: dict[str, Any] = {}

    def factory(service: str, **options: Any) -> Any:
        configs[service] = options["config"]
        return local_client(service)

    entrypoint.build_worker(
        settings(billing_metrics_namespace="Limnopulse/Workers"),
        provider=None,
        client_factory=factory,
    )

    config = configs["cloudwatch"]
    assert (config.connect_timeout, config.read_timeout) == (3, 5)
    assert config.retries == {"mode": "standard", "total_max_attempts": 2}


def test_the_client_uses_the_region_of_the_settings_and_no_endpoint(
    world: BillingWorkerWorld,
) -> None:
    asked: dict[str, dict[str, Any]] = {}

    def factory(service: str, **options: Any) -> Any:
        asked[service] = options
        return local_client(service)

    entrypoint.build_worker(
        settings(billing_metrics_namespace="Limnopulse/Workers", aws_region="eu-west-3"),
        provider=None,
        client_factory=factory,
    )

    assert asked["cloudwatch"]["region_name"] == "eu-west-3"
    assert "endpoint_url" not in asked["cloudwatch"]


@pytest.mark.asyncio
async def test_a_notice_that_reaches_nobody_goes_out_with_the_pass(
    world: BillingWorkerWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        entrypoint, "DynamoBillingNoticeOutbox", lambda *_, **__: InMemoryNoticeOutbox()
    )
    world.show(
        subscription(
            invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1),
            invoice(1, failed=True, period_end=60, due=30),
        )
    )
    world.at_day(31)
    cloudwatch = CloudWatch()

    def factory(service: str, **options: Any) -> Any:
        return cloudwatch if service == "cloudwatch" else local_client(service)

    worker = entrypoint.build_worker(
        settings(billing_metrics_namespace="Limnopulse/Workers", billing_enforcement="enforce"),
        provider=world.provider,
        client_factory=factory,
        clock=world.clock,
    )

    assert await worker._run_pass() is PassResult.COMPLETED
    await sent_calls(cloudwatch, 1)

    assert cloudwatch.sent()[("BillingNoticesUndelivered", None)] == 1


@pytest.mark.asyncio
async def test_a_pass_makes_one_call_with_exactly_the_values_of_the_vector(
    world: BillingWorkerWorld,
) -> None:
    cloudwatch = CloudWatch()
    worker = built(world, cloudwatch)

    assert await worker._run_pass() is PassResult.COMPLETED
    await sent_calls(cloudwatch, 1)

    (request,) = cloudwatch.calls
    assert request["Namespace"] == VECTOR["billing_worker"]["namespace"]
    assert [
        {
            "name": datum["MetricName"],
            "unit": datum["Unit"],
            "dimensions": {item["Name"]: item["Value"] for item in datum["Dimensions"]},
        }
        for datum in request["MetricData"]
    ] == VECTOR["billing_worker"]["metrics"]
    faults = {key: value for key, value in cloudwatch.sent().items() if "Age" not in key[0]}
    assert set(faults.values()) == {0}
    assert TENANT not in json.dumps(request)
    assert cloudwatch.threads != [threading.get_ident()]


@pytest.mark.asyncio
async def test_faults_of_the_event_lane_go_out_with_the_next_pass(
    world: BillingWorkerWorld,
) -> None:
    cloudwatch = CloudWatch()
    worker = built(world, cloudwatch, billing_events_queue_url="http://q")
    assert worker.lane is not None
    await worker._run_pass()
    await sent_calls(cloudwatch, 1)

    world.provider.fail_next_call(BillingProviderErrorCode.OBJECT_MISSING)
    await worker.lane.processor.process(queue_message(billing_event().to_json()))
    assert len(cloudwatch.calls) == 1
    await worker._run_pass()
    await sent_calls(cloudwatch, 2)
    await worker._run_pass()
    await sent_calls(cloudwatch, 3)

    key = ("BillingProviderErrors", "false")
    assert [cloudwatch.sent(call)[key] for call in range(3)] == [0, 1, 0]


@pytest.mark.asyncio
async def test_a_failed_pass_is_published_without_an_age(
    world: BillingWorkerWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refuse(**_: Any) -> Any:
        raise RuntimeError("the table is away")

    cloudwatch = CloudWatch()
    worker = built(world, cloudwatch)
    monkeypatch.setattr(world.store, "list_billed_tenants", refuse)

    assert await worker._run_pass() is PassResult.FAILED
    await sent_calls(cloudwatch, 1)

    sent = cloudwatch.sent()
    assert sent[("BillingPassesFailed", None)] == 1
    assert ("BillingOldestReconciliationAgeSeconds", None) not in sent


@pytest.mark.asyncio
async def test_a_partial_pass_is_not_published(
    world: BillingWorkerWorld, monkeypatch: pytest.MonkeyPatch
) -> None:
    cloudwatch = CloudWatch()
    ticks = iter([0.0, 1e6])
    monkeypatch.setattr(entrypoint, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    worker = built(world, cloudwatch)

    assert await worker._run_pass() is PassResult.PARTIAL
    await asyncio.sleep(0.05)
    assert cloudwatch.calls == []


@pytest.mark.parametrize(
    "failure",
    [
        ClientError({"Error": {"Code": "AccessDenied", "Message": SECRET}}, "PutMetricData"),
        EndpointConnectionError(endpoint_url=f"https://{SECRET}"),
        RuntimeError(SECRET),
    ],
)
@pytest.mark.asyncio
async def test_a_failed_call_keeps_the_faults_and_logs_no_message(
    failure: Exception, caplog: pytest.LogCaptureFixture
) -> None:
    cloudwatch = CloudWatch(failure)
    metrics = publisher(cloudwatch)
    metrics.record("billing_passes_total", result="failed")
    metrics.record("billing_oldest_reconciliation_age_seconds", 7.0)
    metrics.publish()
    await settled(metrics)

    metrics.publish()
    await settled(metrics)

    assert cloudwatch.sent()[("BillingPassesFailed", None)] == 1
    assert ("BillingOldestReconciliationAgeSeconds", None) not in cloudwatch.sent()
    assert f"billing metrics not published ({type(failure).__name__})" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.asyncio
async def test_faults_counted_during_a_failed_call_are_kept_too(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    cloudwatch = CloudWatch(RuntimeError(SECRET))
    cloudwatch.release.clear()
    metrics = publisher(cloudwatch)
    try:
        metrics.record("billing_provider_errors_total", code="object_missing", retryable="false")
        metrics.publish()
        metrics.record("billing_provider_errors_total", code="object_missing", retryable="false")
    finally:
        cloudwatch.release.set()
    await settled(metrics)
    metrics.publish()
    await settled(metrics)

    assert cloudwatch.sent()[("BillingProviderErrors", "false")] == 2
    assert caplog.text.count('"metric":"billing_provider_errors_total"') == 2


@pytest.mark.asyncio
async def test_a_call_that_hangs_delays_no_pass_and_no_message(world: BillingWorkerWorld) -> None:
    cloudwatch = CloudWatch()
    cloudwatch.release.clear()
    worker = built(world, cloudwatch, billing_events_queue_url="http://q")
    try:
        async with asyncio.timeout(2):
            assert await worker._run_pass() is PassResult.COMPLETED
            await worker.lane.processor.process(queue_message(billing_event().to_json()))
            assert await worker._run_pass() is PassResult.COMPLETED
        assert cloudwatch.calls == []
    finally:
        cloudwatch.release.set()
    await sent_calls(cloudwatch, 2)


@pytest.mark.asyncio
async def test_the_request_is_valid_for_the_service_model() -> None:
    client = local_client("cloudwatch")
    with Stubber(client) as stub:
        stub.add_response(
            "put_metric_data", {}, {"Namespace": "Limnopulse/Workers", "MetricData": ANY}
        )
        metrics = publisher(client)
        metrics.record("billing_oldest_reconciliation_age_seconds", 7.5)
        metrics.publish()
        await settled(metrics)
        stub.assert_no_pending_responses()


@pytest.mark.asyncio
async def test_a_published_count_is_not_sent_again() -> None:
    cloudwatch = CloudWatch()
    metrics = publisher(cloudwatch)
    metrics.record("billing_provider_errors_total", code="object_missing", retryable="true")
    metrics.record("billing_provider_errors_total", code="object_missing", retryable="false")
    metrics.record("billing_passes_total", result="failed")
    metrics.record("billing_notices_total", step="trial_ending", result="undelivered")
    metrics.record("billing_unread_accounts", 2)
    metrics.record("billing_oldest_reconciliation_age_seconds", 7)
    for count in (1, 2):
        metrics.publish()
        await sent_calls(cloudwatch, count)
        await settled(metrics)
    assert all(cloudwatch.sent(0).values())
    assert set(cloudwatch.sent(1).values()) == {0}
