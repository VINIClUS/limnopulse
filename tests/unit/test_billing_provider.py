import asyncio
import json
import logging
import threading
from datetime import datetime
from pathlib import Path

import pytest

from limnopulse_core.adapters import stripe_billing
from limnopulse_core.core.errors import BillingProviderErrorCode
from limnopulse_core.domain.billing import (
    InvoiceState,
    ProviderEventStatus,
    ProviderEvidence,
    StopKind,
)
from limnopulse_core.domain.v2_common import QuotaDimension
from limnopulse_workers import billing_liveness
from limnopulse_workers.aws_iot_provisioning_liveness import (
    EXIT_HEALTHY,
    EXIT_UNHEALTHY,
    LivenessStamp,
)
from limnopulse_workers.billing_provider import ConfiguredProvider, compose_provider
from limnopulse_workers.services import billing_reconciler
from limnopulse_workers.services.billing_messages import MessageAction
from limnopulse_workers.services.billing_outcomes import (
    PROVIDER_ERROR_CODES,
    EventCategory,
    EvidenceUnavailable,
    PassResult,
)
from tests.support.billing_fakes import RETRYABLE_PROVIDER_ERRORS
from tests.support.billing_notice_stages import IssuingNotices
from tests.support.billing_strategies import TENANT, day, invoice, subscription, trial_account
from tests.support.billing_worker_world import (
    BillingWorkerWorld,
    billing_event,
    queue_message,
)
from tests.support.stripe_world import StripeWorld

FIRST = invoice(0, InvoiceState.PAID, first=True, period_end=30, settled=1)
FAILED = invoice(1, failed=True, period_end=60, due=30)
PRICE = {
    "price_id": "price_1",
    "plan_version_id": "farm@1",
    "interval": "month",
    "currency": "BRL",
}
CATALOG = json.dumps([PRICE])
TEST_KEY, LIVE_KEY = "sk_test_worker", "sk_live_worker"


def composed(
    mode: str = "test", key: str = TEST_KEY, catalog: str = CATALOG, app_env: str = "local"
) -> ConfiguredProvider | None:
    return compose_provider(app_env=app_env, mode=mode, secret_key=key, price_catalog=catalog)


def test_a_provider_is_composed_only_in_the_mode_of_its_environment() -> None:
    for app_env in ("local", "test", "staging"):
        found = composed(app_env=app_env)
        assert found is not None
        assert found.livemode is False
        assert composed("live", LIVE_KEY, app_env=app_env) is None
    production = composed("live", LIVE_KEY, app_env="prod")
    assert production is not None
    assert production.livemode is True
    assert composed(app_env="prod") is None


@pytest.mark.parametrize(
    ("mode", "key", "catalog", "level"),
    [
        ("", "", "", None),
        (" ", " ", " ", None),
        ("test", "", CATALOG, logging.ERROR),
        ("", TEST_KEY, CATALOG, logging.ERROR),
        ("test", TEST_KEY, "", logging.ERROR),
        ("live", TEST_KEY, CATALOG, logging.ERROR),
        ("sandbox", TEST_KEY, CATALOG, logging.ERROR),
        ("test", "secret-without-a-prefix", CATALOG, logging.ERROR),
        ("test", TEST_KEY, "[]", logging.ERROR),
        ("test", TEST_KEY, "{", logging.ERROR),
        ("test", TEST_KEY, json.dumps([PRICE, PRICE]), logging.ERROR),
    ],
)
def test_a_wrong_configuration_leaves_the_provider_off(
    mode: str, key: str, catalog: str, level: int | None, caplog: pytest.LogCaptureFixture
) -> None:
    assert composed(mode, key, catalog) is None
    assert key.strip() == "" or key not in caplog.text
    assert "price_1" not in caplog.text
    expected = [] if level is None else [level]
    assert [record.levelno for record in caplog.records] == expected


NAMED = {
    "mode-missing": (("", TEST_KEY, CATALOG, "local"), {"STRIPE_MODE"}),
    "key-missing": (("test", " ", CATALOG, "local"), {"STRIPE_SECRET_KEY"}),
    "prices-missing": (("test", TEST_KEY, "", "local"), {"BILLING_PRICE_CATALOG"}),
    "two-missing": (("test", "", "", "local"), {"STRIPE_SECRET_KEY", "BILLING_PRICE_CATALOG"}),
    "mode-unknown": (("Zq9-mode", TEST_KEY, CATALOG, "local"), {"STRIPE_MODE"}),
    "key-of-another-mode": (("test", LIVE_KEY, CATALOG, "local"), {"STRIPE_SECRET_KEY"}),
    "key-malformed": (("test", "Zq9-key", CATALOG, "local"), {"STRIPE_SECRET_KEY"}),
    "prices-malformed": (("test", TEST_KEY, "Zq9-{", "local"), {"BILLING_PRICE_CATALOG"}),
    "prices-repeated": (
        ("test", TEST_KEY, json.dumps([PRICE, PRICE]), "local"),
        {"BILLING_PRICE_CATALOG"},
    ),
    "prices-empty": (("test", TEST_KEY, "[]", "local"), {"BILLING_PRICE_CATALOG"}),
    "mode-of-another-environment": (("test", TEST_KEY, CATALOG, "prod"), {"STRIPE_MODE"}),
    "test-mode-with-the-key-of-production": (("test", LIVE_KEY, CATALOG, "prod"), {"STRIPE_MODE"}),
    "live-mode-with-the-key-of-local": (("live", TEST_KEY, CATALOG, "local"), {"STRIPE_MODE"}),
}


@pytest.mark.parametrize("case", sorted(NAMED))
def test_the_line_names_the_wrong_setting_and_never_a_value(
    case: str, caplog: pytest.LogCaptureFixture
) -> None:
    (mode, key, catalog, app_env), named = NAMED[case]

    assert composed(mode, key, catalog, app_env) is None

    (line,) = caplog.messages
    assert line.startswith("billing provider is off: ")
    settings = {"STRIPE_MODE", "STRIPE_SECRET_KEY", "BILLING_PRICE_CATALOG"}
    assert {name for name in settings if name in line} == named
    assert not [
        value for value in (key, catalog, "Zq9", "price_1") if value.strip() and value in line
    ]


def test_another_api_version_leaves_the_provider_off_and_the_worker_unhealthy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "stamp"
    LivenessStamp(path, stall_after_seconds=60).mark()
    assert billing_liveness.healthcheck(path) == EXIT_HEALTHY

    monkeypatch.setattr("limnopulse_workers.billing_provider.api_version_matches", lambda: False)
    monkeypatch.setattr(stripe_billing, "api_version_matches", lambda: False)

    assert composed() is None
    assert billing_liveness.healthcheck(path) == EXIT_UNHEALTHY
    assert "pinned API version" in capsys.readouterr().out


def test_every_provider_code_is_in_the_closed_table() -> None:
    assert {code.value for code in BillingProviderErrorCode} < PROVIDER_ERROR_CODES


@pytest.mark.parametrize("code", BillingProviderErrorCode)
@pytest.mark.asyncio
async def test_a_provider_error_never_changes_a_fact(
    code: BillingProviderErrorCode, caplog: pytest.LogCaptureFixture
) -> None:
    retryable = code in RETRYABLE_PROVIDER_ERRORS
    world = BillingWorkerWorld(subscription(FIRST, FAILED), notices=IssuingNotices())
    for number in (31, 50):
        world.at_day(number)
        await world.billing_pass().run()
    world.at_day(60)
    before, audits = world.account, len(world.store.audits)

    world.provider.fail_next_call(code)
    message = queue_message(billing_event().to_json())
    decision = await world.processor().process(message)
    receipt = world.store.receipts[("stripe", "evt_1")]
    if retryable:
        assert decision.action is MessageAction.RETRY
        assert decision.category is EventCategory.PROVIDER_UNAVAILABLE
        assert receipt.status is ProviderEventStatus.RECEIVED
    else:
        assert decision.action is MessageAction.DELETE
        assert (receipt.status, receipt.error_code) == (ProviderEventStatus.FAILED, code.value)

    world.store.counted[(TENANT, QuotaDimension.DEVICES)] = 4
    world.provider.fail_next_call(code)
    assert await world.billing_pass().run() is PassResult.COMPLETED
    results = world.metrics.labelled("billing_tenants_reconciled_total", "result")
    assert results[-1] == ("provider_retryable" if retryable else "provider_refused")
    assert world.store.counters[(TENANT, QuotaDimension.DEVICES)].used == 4

    assert world.account == before
    assert len(world.store.audits) == audits + 1
    assert world.metrics.labelled("billing_provider_errors_total", "code") == [code.value] * 2
    flags = world.metrics.labelled("billing_provider_errors_total", "retryable")
    assert flags == [str(retryable).lower()] * 2
    alarms = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert len(alarms) == (0 if retryable else 2)

    await world.billing_pass().run()
    assert world.account.facts.stop_kind is StopKind.SUSPENDED


class StuckProvider:
    def __init__(self) -> None:
        self.release = threading.Event()
        self.threads: list[int] = []

    async def retrieve_evidence(self, provider_customer_id: str) -> ProviderEvidence:
        def wait() -> ProviderEvidence:
            self.threads.append(threading.get_ident())
            self.release.wait(10)
            raise RuntimeError("the answer comes after the deadline")

        return await stripe_billing._run("retrieve_evidence", wait)


@pytest.mark.asyncio
async def test_a_retrieval_that_hangs_in_its_thread_is_left_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(billing_reconciler, "EVIDENCE_TIMEOUT_SECONDS", 0.05)
    stuck = StuckProvider()
    world = BillingWorkerWorld(source=stuck)
    unhandled: list[object] = []
    asyncio.get_running_loop().set_exception_handler(lambda _, context: unhandled.append(context))

    try:
        async with asyncio.timeout(2):
            with pytest.raises(EvidenceUnavailable) as raised:
                await world.reconciler().reconcile_tenant(TENANT)
    finally:
        stuck.release.set()
    await asyncio.sleep(0.1)

    assert (raised.value.code, raised.value.retryable) == ("retrieval_timed_out", True)
    assert world.account == trial_account()
    assert stuck.threads[0] != threading.get_ident()
    assert unhandled == []


@pytest.mark.asyncio
async def test_a_cancelled_reconciliation_does_not_wait_for_the_thread() -> None:
    stuck = StuckProvider()
    world = BillingWorkerWorld(source=stuck)
    task = asyncio.create_task(world.reconciler().reconcile_tenant(TENANT))
    while not stuck.threads:
        await asyncio.sleep(0.01)

    task.cancel()
    try:
        done, _ = await asyncio.wait({task}, timeout=2)
    finally:
        stuck.release.set()

    assert done == {task}
    assert task.cancelled()


async def stripe_worker() -> tuple[StripeWorld, BillingWorkerWorld, str]:
    stripe = StripeWorld()
    customer = await stripe.provider.create_customer(TENANT, idempotency_key="link")
    world = BillingWorkerWorld(
        account=trial_account(customer), source=stripe.provider, notices=IssuingNotices()
    )
    return stripe, world, customer


async def pass_at(stripe: StripeWorld, world: BillingWorkerWorld, number: int) -> None:
    stripe.at = day(number)
    world.at_day(number)
    assert await world.billing_pass().run() is PassResult.COMPLETED


@pytest.mark.asyncio
async def test_the_worker_follows_a_subscription_through_the_real_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stripe, world, customer = await stripe_worker()
    threads: set[int] = set()
    handle = stripe.stub.handle

    def note(*args: object, **options: object) -> object:
        threads.add(threading.get_ident())
        return handle(*args, **options)  # type: ignore[arg-type]

    monkeypatch.setattr(stripe.stub, "handle", note)
    placed = await stripe.put_subscription(customer, subscription(FIRST))
    await pass_at(stripe, world, 2)
    assert (world.account.plan_version_id, world.account.provider_subscription_id) == (
        "farm@1",
        placed.subscription_id,
    )

    await stripe.change_subscription(placed, subscription(FIRST, FAILED))
    for number in (31, 50, 54):
        await pass_at(stripe, world, number)
    assert world.account.facts.unpaid_at == day(31)
    assert world.account.facts.stop_kind is StopKind.SUSPENDED

    paid = invoice(1, InvoiceState.PAID, period_end=60, due=30, settled=55)
    await stripe.change_subscription(placed, subscription(FIRST, paid))
    await pass_at(stripe, world, 56)
    assert world.account.facts.stopped_at is None
    assert threads
    assert threading.get_ident() not in threads


@pytest.mark.asyncio
async def test_a_deleted_customer_keeps_its_facts_and_calls_an_operator(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stripe, world, customer = await stripe_worker()
    await stripe.put_subscription(customer, subscription(FIRST))
    await pass_at(stripe, world, 2)
    before: tuple[object, datetime | None] = (world.account, world.account.reconciled_at)
    stripe.stub.objects[customer] = {"id": customer, "object": "customer", "deleted": True}

    await pass_at(stripe, world, 90)

    assert (world.account, world.account.reconciled_at) == before
    assert world.metrics.labelled("billing_provider_errors_total", "code") == ["customer_deleted"]
    alarms = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert [record.getMessage() for record in alarms] == [
        "billing tenant needs an operator: tenant_id=tenant-1 code=customer_deleted"
    ]
