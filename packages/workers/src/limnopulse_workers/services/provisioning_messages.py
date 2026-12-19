import logging
import random as _random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.backoff import full_jitter_backoff_seconds
from limnopulse_core.domain.provisioning import (
    MAX_PROVISIONING_COMMAND_BYTES,
    ConnectionEvent,
    parse_provisioning_command,
)
from limnopulse_core.domain.work_queue import PERMANENT_VISIBILITY_SECONDS, WorkQueueMessage
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_identity import DeviceIdentityFailure
from limnopulse_core.services.device_provisioning import TransitionOutcome
from limnopulse_workers.services.provisioning_flows import ProvisioningFlows

logger = logging.getLogger("limnopulse.provisioning")

MAX_CONNECTION_EVENT_BYTES = 4096
COMPLETED_COMMAND_STATUSES = frozenset(
    {
        ProvisioningCommandStatus.SUCCEEDED,
        ProvisioningCommandStatus.FAILED,
        ProvisioningCommandStatus.FENCED,
    }
)


class MessageAction(StrEnum):
    DELETE = "delete"
    RETRY = "retry"
    PARK = "park"


class MessageCategory(StrEnum):
    COMPLETED = "completed"
    IGNORED = "ignored"
    INVALID = "invalid"
    UNKNOWN = "unknown"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    PROVIDER_REJECTED = "provider_rejected"
    STORE_UNAVAILABLE = "store_unavailable"
    CONFLICT = "conflict"
    UNEXPECTED = "unexpected"


@dataclass(frozen=True, slots=True)
class MessageDecision:
    action: MessageAction
    seconds: int | None
    category: MessageCategory


@dataclass(frozen=True, slots=True)
class RetrySchedule:
    base: int = 30
    cap: int = 900
    park_seconds: int = PERMANENT_VISIBILITY_SECONDS
    random: Callable[[], float] = field(default=_random.random)

    def backoff(self, receive_count: int) -> int:
        return full_jitter_backoff_seconds(
            receive_count, base=self.base, cap=self.cap, random=self.random
        )

    def retry(self, category: MessageCategory, receive_count: int) -> MessageDecision:
        return MessageDecision(MessageAction.RETRY, self.backoff(receive_count), category)

    def park(self, category: MessageCategory) -> MessageDecision:
        return MessageDecision(MessageAction.PARK, self.park_seconds, category)

    @staticmethod
    def delete(category: MessageCategory) -> MessageDecision:
        return MessageDecision(MessageAction.DELETE, None, category)


async def _guarded(
    retry: RetrySchedule,
    message: WorkQueueMessage,
    handle: Callable[[], Awaitable[MessageDecision]],
) -> MessageDecision:
    try:
        return await handle()
    except DeviceIdentityFailure as failure:
        logger.warning(
            "provisioning provider call failed: operation=%s reason=%s",
            failure.operation,
            failure.reason.value,
        )
        category = (
            MessageCategory.PROVIDER_UNAVAILABLE
            if failure.retryable
            else MessageCategory.PROVIDER_REJECTED
        )
        return retry.retry(category, message.receive_count)
    except (BotoCoreError, ClientError) as error:
        logger.warning("provisioning store call failed (%s)", type(error).__name__)
        return retry.retry(MessageCategory.STORE_UNAVAILABLE, message.receive_count)
    except ConflictError as error:
        logger.warning("provisioning transition conflicted (%s)", type(error).__name__)
        return retry.retry(MessageCategory.CONFLICT, message.receive_count)
    except Exception as error:
        logger.warning("provisioning message failed unexpectedly (%s)", type(error).__name__)
        return retry.retry(MessageCategory.UNEXPECTED, message.receive_count)


class CommandMessageProcessor:
    def __init__(self, flows: ProvisioningFlows, *, retry: RetrySchedule) -> None:
        self.flows = flows
        self.retry = retry

    async def process(self, message: WorkQueueMessage) -> MessageDecision:
        if len(message.body.encode("utf-8")) > MAX_PROVISIONING_COMMAND_BYTES:
            return self.retry.park(MessageCategory.INVALID)
        try:
            command = parse_provisioning_command(message.body)
        except (ValidationError, ValueError):
            return self.retry.park(MessageCategory.INVALID)

        async def handle() -> MessageDecision:
            store = self.flows.service.store
            record = await store.get_provisioning_command(
                command.device_integration_id, command.command_id
            )
            if record is None or record.command() != command:
                return self.retry.park(MessageCategory.UNKNOWN)
            integration = await store.get_device_integration(
                record.tenant_id, record.device_integration_id
            )
            if integration is None or integration.provider_key != self.flows.provider.provider_key:
                return self.retry.park(MessageCategory.UNKNOWN)
            if record.status in COMPLETED_COMMAND_STATUSES:
                return self.retry.delete(MessageCategory.IGNORED)
            try:
                status = await self.flows.run_command(record)
            except NotFoundError:
                return self.retry.park(MessageCategory.UNKNOWN)
            logger.info("provisioning command settled: status=%s", status.value)
            return self.retry.delete(MessageCategory.COMPLETED)

        return await _guarded(self.retry, message, handle)


class ConnectionEventProcessor:
    def __init__(self, flows: ProvisioningFlows, *, retry: RetrySchedule) -> None:
        self.flows = flows
        self.retry = retry

    async def process(self, message: WorkQueueMessage) -> MessageDecision:
        if len(message.body.encode("utf-8")) > MAX_CONNECTION_EVENT_BYTES:
            return self.retry.park(MessageCategory.INVALID)
        try:
            event = ConnectionEvent.model_validate_json(message.body)
        except ValidationError:
            return self.retry.park(MessageCategory.INVALID)

        async def handle() -> MessageDecision:
            outcome = await self.flows.activate(event, redelivered=message.receive_count > 1)
            logger.info("provisioning connection event handled: outcome=%s", outcome.value)
            if outcome is TransitionOutcome.APPLIED:
                return self.retry.delete(MessageCategory.COMPLETED)
            return self.retry.delete(MessageCategory.IGNORED)

        return await _guarded(self.retry, message, handle)
