from __future__ import annotations

import sys

from limnopulse_workers import aws_iot_provisioning_liveness as _liveness

if __name__ == "__main__" and sys.argv[1:] == [_liveness.HEALTHCHECK]:
    sys.exit(_liveness.healthcheck())

import asyncio
import logging
import os
import signal
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Literal, Protocol, overload

import boto3
from botocore.config import Config
from pydantic import ValidationError

from limnopulse_core.adapters.aws_clients import LOCAL_ENVIRONMENTS, aws_client_kwargs
from limnopulse_core.adapters.aws_iot import AwsIotDeviceIdentityProvider
from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_device_provisioning import (
    DynamoDeviceProvisioningRepository,
)
from limnopulse_core.adapters.sqs_ingestion import SqsIngressQueue
from limnopulse_core.services.device_provisioning import DeviceProvisioningService
from limnopulse_workers.aws_iot_provisioning_loop import (
    POLL_GRACE_SECONDS,
    ProvisioningLane,
    ProvisioningLoopConfig,
    ProvisioningWorkerLoop,
    no_liveness,
)
from limnopulse_workers.services.provisioning_flows import ProvisioningFlows
from limnopulse_workers.services.provisioning_messages import (
    CommandMessageProcessor,
    ConnectionEventProcessor,
    RetrySchedule,
)
from limnopulse_workers.settings import WorkerSettings, dynamodb_client_kwargs, sqs_client_kwargs

if TYPE_CHECKING:
    from types_boto3_iot.client import IoTClient

__all__ = ["AwsClientFactory", "ProvisioningWorkerSettings", "build_worker", "main"]

logger = logging.getLogger("limnopulse.provisioning")

EXIT_STOPPED = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 78
COMMANDS_LANE = "provisioning_commands"
CONNECTION_EVENTS_LANE = "device_connection_events"
STALL_MARGIN_SECONDS = 30
_CONNECT_TIMEOUT_SECONDS = 3
_SQS_READ_MARGIN_SECONDS = 5
_SQS_TOTAL_ATTEMPTS = 1
_DYNAMODB_READ_TIMEOUT_SECONDS = 10
_DYNAMODB_TOTAL_ATTEMPTS = 2
_IOT_READ_TIMEOUT_SECONDS = 10
_IOT_TOTAL_ATTEMPTS = 3
_WATCHDOG_CHECK_SECONDS = 5.0
_REQUIRED_SETTINGS = (
    ("provisioning_commands_queue_url", "PROVISIONING_COMMANDS_QUEUE_URL"),
    ("device_connection_events_queue_url", "DEVICE_CONNECTION_EVENTS_QUEUE_URL"),
    ("aws_iot_device_policy_name", "AWS_IOT_DEVICE_POLICY_NAME"),
    ("aws_account_id", "AWS_ACCOUNT_ID"),
)
_force_exit = os._exit


class ProvisioningWorkerSettings(WorkerSettings):
    dynamodb_audit_table: str = "LimnopulseAudit"


class AwsClientFactory(Protocol):
    @overload
    def __call__(
        self,
        service_name: Literal["dynamodb"],
        *,
        region_name: str,
        endpoint_url: str = ...,
        aws_access_key_id: str = ...,
        aws_secret_access_key: str = ...,
        config: Config | None = ...,
    ) -> object: ...

    @overload
    def __call__(
        self,
        service_name: Literal["iot"],
        *,
        region_name: str,
        endpoint_url: str = ...,
        aws_access_key_id: str = ...,
        aws_secret_access_key: str = ...,
        config: Config | None = ...,
    ) -> IoTClient: ...

    @overload
    def __call__(
        self,
        service_name: Literal["sqs"],
        *,
        region_name: str,
        endpoint_url: str = ...,
        aws_access_key_id: str = ...,
        aws_secret_access_key: str = ...,
        config: Config | None = ...,
    ) -> object: ...


def missing_settings(settings: WorkerSettings) -> list[str]:
    return [env for name, env in _REQUIRED_SETTINGS if not str(getattr(settings, name)).strip()]


def sqs_call_seconds(settings: WorkerSettings) -> int:
    return (
        _CONNECT_TIMEOUT_SECONDS
        + settings.aws_iot_provisioning_wait_seconds
        + _SQS_READ_MARGIN_SECONDS
    ) * _SQS_TOTAL_ATTEMPTS


def stall_after_seconds(settings: WorkerSettings) -> int:
    return (
        settings.aws_iot_provisioning_wait_seconds
        + int(POLL_GRACE_SECONDS)
        + settings.aws_iot_provisioning_processing_deadline_seconds
        + 2 * sqs_call_seconds(settings)
        + settings.aws_iot_reconcile_deadline_seconds
        + STALL_MARGIN_SECONDS
    )


def _stall_exit_grace_seconds(settings: WorkerSettings) -> float:
    return (
        settings.aws_iot_provisioning_wait_seconds
        + POLL_GRACE_SECONDS
        + settings.aws_iot_provisioning_drain_seconds
        + sqs_call_seconds(settings)
    )


def build_worker(
    settings: ProvisioningWorkerSettings,
    *,
    client_factory: AwsClientFactory = boto3.client,
    liveness: Callable[[], None] = no_liveness,
) -> ProvisioningWorkerLoop:
    missing = missing_settings(settings)
    if missing:
        raise ValueError("the provisioning worker is missing " + ", ".join(missing))
    dynamodb = client_factory(
        "dynamodb",
        **dynamodb_client_kwargs(settings),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=_DYNAMODB_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _DYNAMODB_TOTAL_ATTEMPTS},
        ),
    )
    sqs = client_factory(
        "sqs",
        **sqs_client_kwargs(settings),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=settings.aws_iot_provisioning_wait_seconds + _SQS_READ_MARGIN_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _SQS_TOTAL_ATTEMPTS},
        ),
    )
    iot = client_factory(
        "iot",
        **aws_client_kwargs(
            region_name=settings.aws_region, app_env=settings.app_env, endpoint_url=None
        ),
        config=Config(
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=_IOT_READ_TIMEOUT_SECONDS,
            retries={"mode": "standard", "total_max_attempts": _IOT_TOTAL_ATTEMPTS},
        ),
    )
    repository = DynamoDeviceProvisioningRepository(
        settings.dynamodb_domain_table,
        dynamodb,
        audit_table_name=settings.dynamodb_audit_table,
    )
    naming = AwsIotThingNaming(settings.environment_name)
    provider = AwsIotDeviceIdentityProvider(
        iot,
        naming=naming,
        policy_name=settings.aws_iot_device_policy_name,
        account_id=settings.aws_account_id,
    )
    flows = ProvisioningFlows(
        DeviceProvisioningService(repository),
        provider,
        naming,
        in_flight_timeout=timedelta(
            seconds=settings.aws_iot_provisioning_in_flight_timeout_seconds
        ),
    )
    retry = RetrySchedule(
        base=settings.aws_iot_provisioning_retry_base_seconds,
        cap=settings.aws_iot_provisioning_retry_cap_seconds,
    )

    async def reconcile() -> None:
        result = await flows.reconcile_all(provider)
        logger.info(
            "provisioning reconcile pass: visited=%d failed=%d", result.visited, result.failed
        )

    return ProvisioningWorkerLoop(
        lanes=[
            ProvisioningLane(
                COMMANDS_LANE,
                SqsIngressQueue(client=sqs, queue_url=settings.provisioning_commands_queue_url),
                CommandMessageProcessor(flows, retry=retry),
            ),
            ProvisioningLane(
                CONNECTION_EVENTS_LANE,
                SqsIngressQueue(client=sqs, queue_url=settings.device_connection_events_queue_url),
                ConnectionEventProcessor(flows, retry=retry),
            ),
        ],
        reconcile=reconcile,
        config=ProvisioningLoopConfig(
            max_messages=settings.aws_iot_provisioning_max_messages,
            wait_seconds=settings.aws_iot_provisioning_wait_seconds,
            visibility_seconds=settings.aws_iot_provisioning_visibility_seconds,
            processing_deadline_seconds=settings.aws_iot_provisioning_processing_deadline_seconds,
            drain_seconds=settings.aws_iot_provisioning_drain_seconds,
            reconcile_interval_seconds=settings.aws_iot_reconcile_interval_seconds,
            reconcile_deadline_seconds=settings.aws_iot_reconcile_deadline_seconds,
        ),
        liveness=liveness,
    )


async def _run(settings: ProvisioningWorkerSettings) -> int:
    stamp = _liveness.LivenessStamp(
        _liveness.liveness_path(), stall_after_seconds=stall_after_seconds(settings)
    )
    try:
        worker = build_worker(settings, liveness=stamp.mark)
    except Exception as error:
        logger.error("provisioning worker could not be composed (%s)", type(error).__name__)
        return EXIT_FAILURE
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    run = asyncio.ensure_future(worker.run(stop))

    def cancel_run_from_watchdog() -> None:
        loop.call_soon_threadsafe(run.cancel)

    watchdog = _liveness.LivenessWatchdog(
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
        logger.info("provisioning worker started")
        await asyncio.wait({run})
    finally:
        watchdog.close()
        for signum in signals:
            loop.remove_signal_handler(signum)
    if run.cancelled() and watchdog.stalled:
        logger.error("provisioning worker loop cancelled after a stall")
        return EXIT_FAILURE
    try:
        run.result()
    except Exception as error:
        logger.error("provisioning worker crashed (%s)", type(error).__name__)
        return EXIT_FAILURE
    if not stop.is_set():
        logger.error("provisioning worker loop ended without a stop")
        return EXIT_FAILURE
    logger.info("provisioning worker stopped")
    return EXIT_STOPPED


def _has_own_credentials() -> bool:
    return all(
        os.environ.get(name, "").strip() for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
    )


def _remove_old_stamp() -> None:
    try:
        _liveness.liveness_path().unlink(missing_ok=True)
    except OSError as error:
        logger.warning("provisioning liveness stamp not removed (%s)", type(error).__name__)


def main(argv: Sequence[str] = ()) -> int:
    arguments = list(argv)
    if arguments == [_liveness.HEALTHCHECK]:
        return _liveness.healthcheck()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if arguments:
        logger.error("provisioning worker refused to start: unknown arguments")
        return EXIT_CONFIG
    _remove_old_stamp()
    try:
        settings = ProvisioningWorkerSettings()
    except ValidationError as error:
        logger.error(
            "provisioning worker refused to start: %d invalid settings", error.error_count()
        )
        return EXIT_CONFIG
    missing = missing_settings(settings)
    if missing:
        logger.error("provisioning worker refused to start: %s empty", ", ".join(missing))
        return EXIT_CONFIG
    if settings.app_env not in LOCAL_ENVIRONMENTS and not _has_own_credentials():
        logger.error("provisioning worker refused to start: its AWS credentials are empty")
        return EXIT_CONFIG
    return asyncio.run(_run(settings))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
