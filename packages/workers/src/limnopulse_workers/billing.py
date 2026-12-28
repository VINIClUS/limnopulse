from __future__ import annotations

import sys

from limnopulse_workers import billing_liveness as _liveness
from limnopulse_workers.aws_iot_provisioning_liveness import (
    HEALTHCHECK,
    LivenessStamp,
    LivenessWatchdog,
)

if __name__ == "__main__" and sys.argv[1:] == [HEALTHCHECK]:
    sys.exit(_liveness.healthcheck())

import asyncio
import logging
import os
import signal
import time
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

import boto3
from botocore.config import Config
from pydantic import Field, SecretStr, ValidationError, field_validator, model_validator

from limnopulse_core.adapters.aws_clients import LOCAL_ENVIRONMENTS
from limnopulse_core.adapters.billing_keys import BILLING_PROVIDER_KEY
from limnopulse_core.adapters.dynamodb_billing import DynamoBillingRepository
from limnopulse_core.adapters.dynamodb_v2 import utc_now
from limnopulse_core.adapters.sqs_work_queue import SqsWorkQueue
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.billing_audit import BillingAuditActor
from limnopulse_workers.billing_cloudwatch import MetricsNamespace, PassMetricsPublisher
from limnopulse_workers.billing_loop import (
    IDLE_WAIT_SECONDS,
    POLL_GRACE_SECONDS,
    BillingLoopConfig,
    BillingWorkerLoop,
    EventLane,
    no_liveness,
)
from limnopulse_workers.billing_metrics import StructuredLogBillingMetrics
from limnopulse_workers.billing_notice_outbox import DynamoBillingNoticeOutbox
from limnopulse_workers.billing_provider import compose_provider
from limnopulse_workers.services.billing_messages import BillingEventProcessor, RetrySchedule
from limnopulse_workers.services.billing_notices import (
    AuditedNotices,
    BillingNotices,
    NoticeOutbox,
    RelayedNotices,
)
from limnopulse_workers.services.billing_outcomes import BillingMetrics, PassResult
from limnopulse_workers.services.billing_pass import BillingPass
from limnopulse_workers.services.billing_reconciler import (
    EVIDENCE_MAX_AGE,
    EVIDENCE_TIMEOUT_SECONDS,
    SAVE_ALLOWANCE,
    EvidenceSource,
    TenantReconciler,
)
from limnopulse_workers.services.billing_recount import AuditOrigin, UsageRecounter
from limnopulse_workers.settings import (
    WorkerSettings,
    cloudwatch_client_kwargs,
    dynamodb_client_kwargs,
    invalid_setting_names,
    sqs_client_kwargs,
)

logger = logging.getLogger("limnopulse.billing")

EXIT_STOPPED = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 78
ACTOR_ID = "billing-worker"
EVENT_SOURCE = "billing_worker.event"
PASS_SOURCE = "billing_worker.pass"
STALL_MARGIN_SECONDS = 30
_CONNECT_TIMEOUT_SECONDS = 3
_SQS_READ_MARGIN_SECONDS = 5
_DYNAMODB_READ_TIMEOUT_SECONDS = 10
_DYNAMODB_TOTAL_ATTEMPTS = 2
_CLOUDWATCH_READ_TIMEOUT_SECONDS = 5
_CLOUDWATCH_TOTAL_ATTEMPTS = 2
_WATCHDOG_CHECK_SECONDS = 5.0
_LONGEST_DEADLINE_SECONDS = int((EVIDENCE_MAX_AGE - SAVE_ALLOWANCE).total_seconds())
_SHORTEST_DEADLINE_SECONDS = int(EVIDENCE_TIMEOUT_SECONDS) + 15
_force_exit = os._exit


class BillingWorkerSettings(WorkerSettings):
    dynamodb_audit_table: str = "LimnopulseAudit"
    stripe_secret_key: SecretStr = SecretStr("")
    stripe_mode: str = ""
    billing_price_catalog: str = ""
    billing_metrics_namespace: MetricsNamespace | None = None
    billing_max_messages: int = Field(default=4, ge=1, le=10)
    billing_wait_seconds: int = Field(default=20, ge=0, le=20)
    billing_visibility_seconds: int = Field(default=120, ge=30, le=43_200)
    billing_processing_deadline_seconds: int = Field(
        default=90, ge=_SHORTEST_DEADLINE_SECONDS, le=_LONGEST_DEADLINE_SECONDS
    )
    billing_retry_base_seconds: int = Field(default=30, ge=1, le=900)
    billing_retry_cap_seconds: int = Field(default=900, ge=1, le=43_200)
    billing_drain_seconds: int = Field(default=30, ge=1, le=300)
    billing_pass_interval_seconds: int = Field(default=43_200, ge=300, le=86_400)
    billing_pass_budget_seconds: int = Field(default=300, ge=30, le=3_600)
    billing_tenant_deadline_seconds: int = Field(
        default=90, ge=_SHORTEST_DEADLINE_SECONDS, le=_LONGEST_DEADLINE_SECONDS
    )

    @field_validator("billing_metrics_namespace", mode="before")
    @classmethod
    def read_blank_namespace_as_unset(cls, value: object) -> object:
        return (value.strip() or None) if isinstance(value, str) else value

    @model_validator(mode="after")
    def validate_billing_retry_base_within_cap(self) -> BillingWorkerSettings:
        if self.billing_retry_base_seconds > self.billing_retry_cap_seconds:
            raise ValueError("BILLING_RETRY_BASE_SECONDS must not exceed BILLING_RETRY_CAP_SECONDS")
        return self


def sqs_call_seconds(settings: BillingWorkerSettings) -> int:
    return _CONNECT_TIMEOUT_SECONDS + settings.billing_wait_seconds + _SQS_READ_MARGIN_SECONDS


def stall_after_seconds(settings: BillingWorkerSettings) -> int:
    turn = (
        max(settings.billing_wait_seconds + int(POLL_GRACE_SECONDS), int(IDLE_WAIT_SECONDS))
        + settings.billing_processing_deadline_seconds
        + 2 * sqs_call_seconds(settings)
    )
    tenant = 6 * settings.billing_tenant_deadline_seconds
    return max(turn, tenant) + STALL_MARGIN_SECONDS


def _stall_exit_grace_seconds(settings: BillingWorkerSettings) -> float:
    return settings.billing_drain_seconds + sqs_call_seconds(settings) + POLL_GRACE_SECONDS


def _dynamodb_client(settings: BillingWorkerSettings, client_factory: Callable[..., Any]) -> Any:
    return client_factory(
        "dynamodb",
        **dynamodb_client_kwargs(settings),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=_DYNAMODB_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _DYNAMODB_TOTAL_ATTEMPTS},
        ),
    )


def _event_queue(
    settings: BillingWorkerSettings, client_factory: Callable[..., Any]
) -> SqsWorkQueue:
    sqs = client_factory(
        "sqs",
        **sqs_client_kwargs(settings),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=settings.billing_wait_seconds + _SQS_READ_MARGIN_SECONDS,
            retries={"mode": "standard", "total_max_attempts": 1},
        ),
    )
    return SqsWorkQueue(client=sqs, queue_url=settings.billing_events_queue_url)


def _publisher(
    settings: BillingWorkerSettings, client_factory: Callable[..., Any], log: BillingMetrics
) -> PassMetricsPublisher | None:
    if settings.billing_metrics_namespace is None:
        return None
    cloudwatch = client_factory(
        "cloudwatch",
        **cloudwatch_client_kwargs(settings),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=_CLOUDWATCH_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _CLOUDWATCH_TOTAL_ATTEMPTS},
        ),
    )
    return PassMetricsPublisher(cloudwatch, settings.billing_metrics_namespace, log)


def _notices(
    mode: EnforcementMode, outbox: NoticeOutbox, metrics: BillingMetrics
) -> BillingNotices:
    if mode is EnforcementMode.ENFORCE:
        return RelayedNotices(outbox, metrics)
    return AuditedNotices(outbox, metrics)


def build_worker(
    settings: BillingWorkerSettings,
    *,
    provider: EvidenceSource | None,
    livemode: bool = False,
    notices: BillingNotices | None = None,
    client_factory: Callable[..., Any] = boto3.client,
    metrics: BillingMetrics | None = None,
    clock: Callable[[], datetime] = utc_now,
    liveness: Callable[[], None] = no_liveness,
) -> BillingWorkerLoop:
    log = metrics or StructuredLogBillingMetrics()
    publisher = _publisher(settings, client_factory, log)
    recorded: BillingMetrics = publisher or log
    dynamodb = _dynamodb_client(settings, client_factory)
    store = DynamoBillingRepository(
        settings.dynamodb_domain_table,
        dynamodb,
        audit_table_name=settings.dynamodb_audit_table,
        clock=clock,
    )
    announced = notices or _notices(
        settings.billing_enforcement,
        DynamoBillingNoticeOutbox(settings.dynamodb_domain_table, dynamodb, clock=clock),
        recorded,
    )

    def reconciler(source: str) -> TenantReconciler:
        return TenantReconciler(
            store,
            provider,
            announced,
            origin=AuditOrigin(BillingAuditActor.WORKER, ACTOR_ID, source),
            metrics=recorded,
            clock=clock,
        )

    billing_pass = BillingPass(
        registry=store,
        accounts=store,
        reconciler=reconciler(PASS_SOURCE),
        recounter=UsageRecounter(
            store,
            origin=AuditOrigin(BillingAuditActor.WORKER, ACTOR_ID, PASS_SOURCE),
            clock=clock,
        ),
        metrics=recorded,
        clock=clock,
        monotonic=time.monotonic,
        liveness=liveness,
        budget_seconds=settings.billing_pass_budget_seconds,
        tenant_deadline_seconds=settings.billing_tenant_deadline_seconds,
    )

    async def run_pass() -> PassResult:
        result = await billing_pass.run()
        if publisher is not None and result is not PassResult.PARTIAL:
            publisher.publish()
        return result

    lane: EventLane | None = None
    if provider is not None and settings.billing_events_queue_url.strip():
        lane = EventLane(
            _event_queue(settings, client_factory),
            BillingEventProcessor(
                receipts=store,
                customers=store,
                reconciler=reconciler(EVENT_SOURCE),
                provider_key=BILLING_PROVIDER_KEY,
                livemode=livemode,
                retry=RetrySchedule(
                    base=settings.billing_retry_base_seconds,
                    cap=settings.billing_retry_cap_seconds,
                ),
                metrics=recorded,
                clock=clock,
            ),
        )
    return BillingWorkerLoop(
        lane=lane,
        run_pass=run_pass,
        config=BillingLoopConfig(
            max_messages=settings.billing_max_messages,
            wait_seconds=settings.billing_wait_seconds,
            visibility_seconds=settings.billing_visibility_seconds,
            processing_deadline_seconds=settings.billing_processing_deadline_seconds,
            drain_seconds=settings.billing_drain_seconds,
            pass_interval_seconds=settings.billing_pass_interval_seconds,
        ),
        liveness=liveness,
    )


async def _run(settings: BillingWorkerSettings) -> int:
    stamp = LivenessStamp(
        _liveness.liveness_path(),
        stall_after_seconds=stall_after_seconds(settings),
        worker=_liveness.BILLING_WORKER,
    )
    try:
        configured = compose_provider(
            app_env=settings.app_env,
            mode=settings.stripe_mode,
            secret_key=settings.stripe_secret_key.get_secret_value(),
            price_catalog=settings.billing_price_catalog,
        )
        worker = build_worker(
            settings,
            provider=None if configured is None else configured.source,
            livemode=configured is not None and configured.livemode,
            liveness=stamp.mark,
        )
    except Exception as error:
        logger.error("billing worker could not be composed (%s)", type(error).__name__)
        return EXIT_FAILURE
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    run = asyncio.ensure_future(worker.run(stop))

    def cancel_run_from_watchdog() -> None:
        loop.call_soon_threadsafe(run.cancel)

    watchdog = LivenessWatchdog(
        stamp,
        on_stall=cancel_run_from_watchdog,
        exit_grace_seconds=_stall_exit_grace_seconds(settings),
        check_every_seconds=_WATCHDOG_CHECK_SECONDS,
        force_exit=_force_exit,
    )

    def request_stop() -> None:
        watchdog.disarm()
        stop.set()

    signals = (signal.SIGTERM, signal.SIGINT)
    for signum in signals:
        loop.add_signal_handler(signum, request_stop)
    watchdog.start()
    try:
        logger.info(
            "billing worker started: provider=%s events=%s",
            "off" if configured is None else "on",
            "off" if worker.lane is None else "on",
        )
        await asyncio.wait({run})
    finally:
        watchdog.close()
        for signum in signals:
            loop.remove_signal_handler(signum)
    if run.cancelled():
        logger.error("billing worker loop cancelled after a stall")
        return EXIT_FAILURE
    crash = run.exception()
    if crash is not None:
        logger.error("billing worker crashed (%s)", type(crash).__name__)
        return EXIT_FAILURE
    if not stop.is_set():
        logger.error("billing worker loop ended without a stop")
        return EXIT_FAILURE
    logger.info("billing worker stopped")
    return EXIT_STOPPED


def _has_own_credentials() -> bool:
    return all(
        os.environ.get(name, "").strip() for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
    )


def _remove_old_stamp() -> None:
    try:
        _liveness.liveness_path().unlink(missing_ok=True)
    except OSError as error:
        logger.warning("billing liveness stamp not removed (%s)", type(error).__name__)


def main(argv: Sequence[str] = ()) -> int:
    arguments = list(argv)
    if arguments == [HEALTHCHECK]:
        return _liveness.healthcheck()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if arguments:
        logger.error("billing worker refused to start: unknown arguments")
        return EXIT_CONFIG
    _remove_old_stamp()
    try:
        settings = BillingWorkerSettings()
    except ValidationError as error:
        logger.error(
            "billing worker refused to start: %d invalid settings: %s",
            error.error_count(),
            ", ".join(invalid_setting_names(error)),
        )
        return EXIT_CONFIG
    if settings.app_env not in LOCAL_ENVIRONMENTS and not _has_own_credentials():
        logger.error("billing worker refused to start: its AWS credentials are empty")
        return EXIT_CONFIG
    return asyncio.run(_run(settings))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
