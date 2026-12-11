"""P3-00 in-memory fakes of every ingestion port, plus the kit subjects that seed them.

Every fake reads and writes one shared `IngestionStore`. `fail_next(operation, exc)` arms a
one-shot failure at or below the port boundary: `operation` is a port method name, or one of
`ingestion_contract_kits.STORE_READS` for the reads a multi-read port performs. Subject helpers
(`audit_items`, `device_state`, `set_now`) act on the store itself, never on a side log.

These fakes are frozen with the P3-00 contract kits; waves 1-4 use them without editing them.
"""

import asyncio
import time
from collections import OrderedDict, defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from limnopulse_core.core.errors import (
    ConflictError,
    IngressMessageTooLarge,
    IngressQueueError,
    NotFoundError,
)
from limnopulse_core.domain.audit import AuditContext
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.devices_v2 import DeviceComponent, DeviceV2
from limnopulse_core.domain.ingestion import (
    INGRESS_SCHEMA_ATTRIBUTE_BYTES,
    MAX_INGRESS_MESSAGE_BYTES,
    MAX_VISIBILITY_SECONDS,
    BoundCredential,
    ComponentIngestState,
    ConnectorHealth,
    DeviceIngestState,
    IngestMarks,
    IngressAcceptance,
    IngressAcceptanceResult,
    IngressDefer,
    IngressEnvelope,
    IngressFence,
    IngressQueueMessage,
    QuarantineEntry,
    QuarantineEntryStatus,
    QuarantinePage,
    TrustedIngress,
    build_trusted_context,
    classify_fence,
    ingest_audit_item,
    require_metric_labels,
)
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccount,
    IntegrationAccountStatus,
    ensure_device_integration_transition,
    ensure_integration_account_transition,
)
from limnopulse_core.repositories import ingestion as ingestion_ports
from limnopulse_core.repositories.device_credentials import CertificateBinding
from tests.support.ingestion_contract_kits import STORE_READS, ingress_message_bytes


def _now() -> datetime:
    return datetime.now(UTC)


def _known_operations() -> frozenset[str]:
    """Every P3 port method name plus the named store reads (`STORE_READS`)."""
    operations = set(STORE_READS)
    for value in vars(ingestion_ports).values():
        if isinstance(value, type) and getattr(value, "_is_protocol", False):
            if value.__module__ == ingestion_ports.__name__:
                operations.update(
                    name
                    for name, member in vars(value).items()
                    if not name.startswith("_") and callable(member)
                )
    return frozenset(operations)


class Faults:
    """One-shot failures keyed by operation name."""

    def __init__(self) -> None:
        self._pending: dict[str, list[BaseException]] = defaultdict(list)

    def fail_next(self, operation: str, exc: BaseException) -> None:
        if operation not in KNOWN_OPERATIONS:
            raise ValueError(f"unknown fault operation: {operation}")
        self._pending[operation].append(exc)

    def check(self, operation: str) -> None:
        pending = self._pending.get(operation)
        if pending:
            raise pending.pop(0)


KNOWN_OPERATIONS = _known_operations()


class IngestionStore:
    """The shared in-memory rows; the named reads are the `STORE_READS` fault points."""

    def __init__(self, faults: Faults) -> None:
        self.faults = faults
        self.now = _now()
        self.accounts: dict[tuple[str, str], IntegrationAccount] = {}
        self.device_integrations: dict[tuple[str, str], DeviceIntegration] = {}
        self.external_ids: dict[tuple[str, str], tuple[str, str]] = {}
        self.devices: dict[tuple[str, str], DeviceV2] = {}
        self.components: dict[tuple[str, str], DeviceComponent] = {}
        self.audit: list[dict[str, Any]] = []
        self.quarantine: dict[tuple[str, str], QuarantineEntry] = {}
        self.component_states: dict[str, dict[str, Any]] = {}
        self.device_states: dict[str, dict[str, Any]] = {}
        self.connector_health: dict[str, dict[str, Any]] = {}
        self.resolution_horizons: dict[str, dict[str, Any]] = {}
        self.certificate_bindings: dict[tuple[str, str], CertificateBinding] = {}
        self.completions: dict[str, dict[str, str]] = {}

    def get_integration_account(
        self, tenant_id: str, integration_account_id: str
    ) -> IntegrationAccount | None:
        self.faults.check("get_integration_account")
        return self.accounts.get((tenant_id, integration_account_id))

    def resolve_external_identity(
        self, provider_key: str, external_identity_hash: str
    ) -> DeviceIntegration | None:
        self.faults.check("resolve_external_identity")
        key = self.external_ids.get((provider_key, external_identity_hash))
        integration = None if key is None else self.device_integrations.get(key)
        if integration is None or (
            integration.provider_key,
            integration.external_identity_hash,
        ) != (
            provider_key,
            external_identity_hash,
        ):
            return None  # missing or inconsistent rows resolve to nothing
        return integration

    def get_device(self, tenant_id: str, device_id: str) -> DeviceV2 | None:
        self.faults.check("get_device")
        return self.devices.get((tenant_id, device_id))

    def get_component(self, tenant_id: str, component_id: str) -> DeviceComponent | None:
        self.faults.check("get_component")
        return self.components.get((tenant_id, component_id))


# Ports ---------------------------------------------------------------------------------------


class FakeExternalIdentityResolver:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def resolve_external_identity(
        self, provider_key: str, external_identity_hash: str
    ) -> DeviceIntegration | None:
        return self.store.resolve_external_identity(provider_key, external_identity_hash)


class FakeIntegrationLifecycleRepository:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def transition_integration_account(
        self,
        tenant_id: str,
        integration_account_id: str,
        target: IntegrationAccountStatus,
        *,
        expected_version: int,
        updated_at: datetime,
        audit: AuditContext,
    ) -> IntegrationAccount:
        self.store.faults.check("transition_integration_account")
        current = self.store.accounts.get((tenant_id, integration_account_id))
        if current is None:
            raise NotFoundError("integration account not found")
        if current.version != expected_version:
            raise ConflictError("integration account version conflict")
        if current.status == target:
            return current
        ensure_integration_account_transition(current.status, target)
        updated = IntegrationAccount.model_validate(
            {
                **current.model_dump(),
                "status": target,
                "updated_at": updated_at,
                "version": current.version + 1,
            }
        )
        self.store.accounts[(tenant_id, integration_account_id)] = updated
        self.store.audit.append(
            ingest_audit_item(
                action="integration_account.status_changed",
                tenant_id=tenant_id,
                resource_id=integration_account_id,
                before_status=current.status.value,
                after_status=updated.status.value,
                context=audit,
                now=updated_at,
            )
        )
        return updated

    async def transition_device_integration(
        self,
        tenant_id: str,
        device_integration_id: str,
        target: DeviceIntegrationStatus,
        *,
        expected_version: int,
        updated_at: datetime,
        audit: AuditContext,
        device_id: str | None = None,
    ) -> DeviceIntegration:
        self.store.faults.check("transition_device_integration")
        current = self.store.device_integrations.get((tenant_id, device_integration_id))
        if current is None or (device_id is not None and current.device_id != device_id):
            raise NotFoundError("device integration not found")
        if current.version != expected_version:
            raise ConflictError("device integration version conflict")
        if current.status == target:
            return current
        ensure_device_integration_transition(current.status, target)
        updated = DeviceIntegration.model_validate(
            {
                **current.model_dump(),
                "status": target,
                "updated_at": updated_at,
                "version": current.version + 1,
            }
        )
        self.store.device_integrations[(tenant_id, device_integration_id)] = updated
        self.store.audit.append(
            ingest_audit_item(
                action="device_integration.status_changed",
                tenant_id=tenant_id,
                resource_id=device_integration_id,
                before_status=current.status.value,
                after_status=updated.status.value,
                context=audit,
                now=updated_at,
            )
        )
        return updated


class FakeConsistentDeviceReader:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def get_device(
        self, tenant_id: str, device_id: str, *, consistent: bool
    ) -> DeviceV2 | None:
        return self.store.get_device(tenant_id, device_id)


class FakeTrustedMapping:
    """Fence over the store, through the pure P3-00 classifier."""

    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def fence(
        self, envelope: IngressEnvelope
    ) -> TrustedIngress | IngressFence | IngressDefer:
        self.store.faults.check("fence")
        integration = self.store.resolve_external_identity(
            envelope.provider_key, envelope.external_identity_hash
        )
        # `account_verified` means an authoritative row exists for the ENVELOPE's tenant and
        # account (D8). When the DI tenant differs, the fence is a mismatch anyway.
        account = self.store.get_integration_account(
            envelope.tenant_id, envelope.integration_account_id
        )
        device = None
        if integration is not None:
            device = self.store.get_device(integration.tenant_id, integration.device_id)
        result = classify_fence(envelope, integration, account, device)
        if result is not None:
            return result
        return TrustedIngress(
            context=build_trusted_context(envelope, integration),
            observations=envelope.observations,
        )


class FakeIngressQueue:
    """Producer and consumer over one standard queue with visibility timeouts."""

    def __init__(self, faults: Faults, *, clock: Any = time.monotonic) -> None:
        self.faults = faults
        self.clock = clock
        self.messages: OrderedDict[str, dict[str, Any]] = OrderedDict()

    async def send(self, envelope: IngressEnvelope) -> str:
        self.faults.check("send")
        if ingress_message_bytes(envelope) > MAX_INGRESS_MESSAGE_BYTES:
            raise IngressMessageTooLarge("ingress envelope exceeds the message size guard")
        return self._append(envelope.to_json())

    async def send_raw(self, body: str) -> str:
        self.faults.check("send_raw")
        # The adapter's D6 guard: UTF-8 body bytes plus the schema attribute it always adds.
        if len(body.encode("utf-8")) + INGRESS_SCHEMA_ATTRIBUTE_BYTES > MAX_INGRESS_MESSAGE_BYTES:
            raise IngressMessageTooLarge("ingress message exceeds the message size guard")
        return self._append(body)

    async def receive(
        self, *, max_messages: int, wait_seconds: int, visibility_seconds: int
    ) -> list[IngressQueueMessage]:
        # Suspend like a real receive, so `wait_for` can stop a scan loop that never ends.
        await asyncio.sleep(0)
        self.faults.check("receive")
        _require_range("max_messages", max_messages, 1, 10)
        _require_range("wait_seconds", wait_seconds, 0, 20)
        _require_range("visibility_seconds", visibility_seconds, 0, MAX_VISIBILITY_SECONDS)
        now = self.clock()
        received: list[IngressQueueMessage] = []
        for message_id, message in self.messages.items():
            if len(received) >= max_messages:
                break
            if message["visible_at"] > now:
                continue
            message["receive_count"] += 1
            message["visible_at"] = now + visibility_seconds
            message["receipt_handle"] = uuid4().hex
            received.append(
                IngressQueueMessage(
                    message_id=message_id,
                    receipt_handle=message["receipt_handle"],
                    body=message["body"],
                    receive_count=message["receive_count"],
                    sent_at=message["sent_at"],
                )
            )
        return received

    async def delete(self, message: IngressQueueMessage) -> None:
        self.faults.check("delete")
        stored = self.messages.get(message.message_id)
        if stored is not None:
            self._require_current_handle(stored, message)
            del self.messages[message.message_id]

    async def change_visibility(self, message: IngressQueueMessage, seconds: int) -> None:
        self.faults.check("change_visibility")
        stored = self.messages.get(message.message_id)
        if stored is None:
            raise IngressQueueError("message is no longer on the queue", retryable=False)
        _require_range("seconds", seconds, 0, MAX_VISIBILITY_SECONDS)
        self._require_current_handle(stored, message)
        now = self.clock()
        if stored["visible_at"] <= now:
            # Like SQS `MessageNotInflight`: a late heartbeat must not re-hide a lapsed message.
            raise IngressQueueError("message is not in flight", retryable=False)
        stored["visible_at"] = now + seconds

    @staticmethod
    def _require_current_handle(stored: dict[str, Any], message: IngressQueueMessage) -> None:
        # Like SQS, a receive issues a new handle; an older one (e.g. a late heartbeat of a
        # worker whose visibility ran out) is refused instead of touching the new receiver's copy.
        if stored["receipt_handle"] != message.receipt_handle:
            raise IngressQueueError("stale receipt handle", retryable=False)

    def _append(self, body: str) -> str:
        message_id = uuid4().hex
        self.messages[message_id] = {
            "body": body,
            "sent_at": _now(),
            "receive_count": 0,
            "visible_at": float("-inf"),
            "receipt_handle": "",
        }
        return message_id


def _require_range(name: str, value: int, low: int, high: int) -> None:
    """SQS rejects these parameters out of range; so does the fake."""
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise IngressQueueError(f"{name} must be within [{low}, {high}]", retryable=False)


class FakeQuarantineRepository:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    def _live(self, entry: QuarantineEntry | None) -> QuarantineEntry | None:
        return entry if entry is not None and self.store.now < entry.expires_at else None

    async def put_quarantine_entries(self, entries: Sequence[QuarantineEntry]) -> None:
        self.store.faults.check("put_quarantine_entries")
        for entry in entries:
            # attribute_not_exists(PK): a redelivery never resets a replayed or dismissed row.
            self.store.quarantine.setdefault((entry.tenant_id, entry.entry_key), entry)

    async def list_quarantine_entries(
        self,
        tenant_id: str,
        *,
        status: QuarantineEntryStatus | None = None,
        reason: str | None = None,
        after_sk: str | None,
        limit: int,
    ) -> QuarantinePage:
        self.store.faults.check("list_quarantine_entries")
        if limit < 1:
            raise ValueError("limit must be at least 1")
        matching = [
            entry
            for (owner, key), entry in sorted(self.store.quarantine.items())
            if owner == tenant_id
            and (after_sk is None or key > after_sk)
            and self._live(entry) is not None
            and (status is None or entry.status == status)
            and (reason is None or entry.reason == reason)
        ]
        page = tuple(matching[:limit])
        more = len(matching) > limit
        return QuarantinePage(entries=page, next_after_sk=page[-1].entry_key if more else None)

    async def get_quarantine_entry(self, tenant_id: str, entry_key: str) -> QuarantineEntry | None:
        self.store.faults.check("get_quarantine_entry")
        return self._live(self.store.quarantine.get((tenant_id, entry_key)))

    async def transition_quarantine_entry(
        self,
        tenant_id: str,
        entry_key: str,
        target: QuarantineEntryStatus,
        *,
        expected_version: int,
        at: datetime,
        replayed_ingress_id: str | None = None,
    ) -> QuarantineEntry:
        self.store.faults.check("transition_quarantine_entry")
        current = self._live(self.store.quarantine.get((tenant_id, entry_key)))
        if current is None:
            raise NotFoundError("quarantine entry not found")
        if (target == QuarantineEntryStatus.REPLAYED) != (replayed_ingress_id is not None):
            raise ValueError("replayed_ingress_id is set exactly for a replay")
        if current.status != QuarantineEntryStatus.OPEN or target == QuarantineEntryStatus.OPEN:
            raise ConflictError("quarantine entry is terminal")
        if current.version != expected_version:
            raise ConflictError("quarantine entry version conflict")
        updated = QuarantineEntry.model_validate(
            {
                **current.model_dump(),
                "status": target,
                "replayed_ingress_id": replayed_ingress_id,
                "updated_at": at,
                "version": current.version + 1,
            }
        )
        self.store.quarantine[(tenant_id, entry_key)] = updated
        return updated


def _advance(row: dict[str, Any], name: str, value: datetime | None) -> None:
    """Simple monotone mark: `attribute_not_exists(#m) OR #m < :t`."""
    if value is not None and (row.get(name) is None or row[name] < value):
        row[name] = value


def _advance_pair(
    row: dict[str, Any], name: str, value: datetime | None, breaker: str, tie: Any
) -> None:
    """Paired mark: `... OR (#m = :t AND #tb < :tb)`; the tie-breaker is written with it."""
    if value is None:
        return
    current = row.get(name)
    stored_tie = row.get(breaker)
    tie_raises = (
        stored_tie is not None
        and tie is not None
        and type(stored_tie) is type(tie)
        and stored_tie < tie
    )
    if current is None or current < value or (current == value and tie_raises):
        row[name] = value
        row[breaker] = tie


class FakeIngestStateRepository:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def get_component_states(
        self, tenant_id: str, component_ids: Sequence[str]
    ) -> dict[str, ComponentIngestState]:
        self.store.faults.check("get_component_states")
        states: dict[str, ComponentIngestState] = {}
        for component_id in component_ids:
            row = self.store.component_states.get(component_id)
            if row is not None and row["tenant_id"] == tenant_id:
                states[component_id] = ComponentIngestState(component_id=component_id, **row)
        return states

    async def apply_ingest_marks(self, marks: IngestMarks) -> None:
        self.store.faults.check("apply_ingest_marks")
        self._apply_marks(marks)

    async def advance_resolution_horizons(
        self, tenant_id: str, device_id: str, horizons: Mapping[str, datetime]
    ) -> None:
        self.store.faults.check("advance_resolution_horizons")
        for component_id, horizon in horizons.items():
            row = self.store.resolution_horizons.setdefault(
                component_id, {"tenant_id": tenant_id, "device_id": device_id}
            )
            _advance(row, "resolution_horizon", horizon)

    async def is_ingress_completed(self, ingress_id: str) -> bool:
        self.store.faults.check("is_ingress_completed")
        return ingress_id in self.store.completions

    async def get_bound_credential(
        self, provider_key: str, certificate_fingerprint: str
    ) -> BoundCredential | None:
        self.store.faults.check("get_bound_credential")
        binding = self.store.certificate_bindings.get((provider_key, certificate_fingerprint))
        if binding is None:
            return None
        return BoundCredential(
            tenant_id=binding.tenant_id,
            device_integration_id=binding.device_integration_id,
            status=binding.status,
        )

    async def accept_ingress(self, acceptance: IngressAcceptance) -> IngressAcceptanceResult:
        self.store.faults.check("accept_ingress")
        if acceptance.ingress_id in self.store.completions:
            return IngressAcceptanceResult.ALREADY_COMPLETED
        if acceptance.integration_guard is not None:
            integration = self.store.device_integrations.get(
                (acceptance.tenant_id, acceptance.integration_guard)
            )
            if integration is None or integration.status is not DeviceIntegrationStatus.ACTIVE:
                return IngressAcceptanceResult.INTEGRATION_NOT_ACTIVE
        guard = acceptance.certificate_guard
        if guard is not None:
            binding = self.store.certificate_bindings.get(
                (guard.provider_key, guard.certificate_fingerprint)
            )
            if (
                binding is None
                or binding.status is not CredentialStatus.ENABLED
                or binding.tenant_id != acceptance.tenant_id
                or binding.device_integration_id != guard.device_integration_id
            ):
                return IngressAcceptanceResult.CREDENTIAL_NOT_ENABLED
        self._apply_marks(acceptance.marks)
        self.store.completions[acceptance.ingress_id] = {
            "outcome": acceptance.outcome.value,
            "tenant_id": acceptance.tenant_id,
        }
        return IngressAcceptanceResult.ACCEPTED

    def _apply_marks(self, marks: IngestMarks) -> None:
        identity = {"tenant_id": marks.tenant_id}
        for mark in marks.component_marks:
            row = self.store.component_states.setdefault(
                mark.component_id, {**identity, "device_id": marks.device_id}
            )
            _advance(row, "last_received_at", mark.received_at)
            _advance(row, "last_ingested_at", mark.ingested_at)
            _advance_pair(
                row, "last_observed_at", mark.observed_at, "last_observed_sequence", mark.sequence
            )
        if marks.device_mark is not None and marks.device_id is not None:
            row = self.store.device_states.setdefault(marks.device_id, dict(identity))
            _advance(row, "last_received_at", marks.device_mark.received_at)
            _advance(row, "last_ingested_at", marks.device_mark.ingested_at)
        connector = marks.connector_mark
        if any(value is not None for value in connector.model_dump().values()):
            row = self.store.connector_health.setdefault(
                marks.integration_account_id, dict(identity)
            )
            _advance(row, "last_received_at", connector.received_at)
            _advance(row, "last_accepted_at", connector.accepted_at)
            _advance_pair(
                row,
                "last_quarantined_at",
                connector.quarantined_at,
                "last_quarantine_reason",
                connector.quarantine_reason,
            )
            _advance_pair(
                row,
                "last_fenced_at",
                connector.fenced_at,
                "last_fence_reason",
                connector.fence_reason,
            )

    async def get_connector_health(
        self, tenant_id: str, integration_account_id: str
    ) -> ConnectorHealth | None:
        self.store.faults.check("get_connector_health")
        row = self.store.connector_health.get(integration_account_id)
        if row is None or row["tenant_id"] != tenant_id:
            return None
        return ConnectorHealth(integration_account_id=integration_account_id, **row)


class InMemoryRateLimiter:
    """Token buckets per key with LRU eviction beyond `max_keys`."""

    def __init__(self, *, capacity: int, refill_per_second: float, max_keys: int) -> None:
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.max_keys = max_keys
        self.buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def try_acquire(self, key: str, *, now: float) -> float | None:
        if key in self.buckets:
            self.buckets.move_to_end(key)
            tokens, last = self.buckets[key]
            tokens = min(self.capacity, tokens + (now - last) * self.refill_per_second)
        else:
            while len(self.buckets) >= self.max_keys:
                self.buckets.popitem(last=False)
            tokens = float(self.capacity)
        if tokens >= 1:
            self.buckets[key] = (tokens - 1, now)
            return None
        self.buckets[key] = (tokens, now)
        return (1 - tokens) / self.refill_per_second


class RecordingTelemetryMetrics:
    """Records `{"metric", "value", "labels"}` objects, the structured-log shape."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def increment(self, name: str, value: int = 1, **labels: str) -> None:
        require_metric_labels(name, labels)
        self.records.append({"metric": name, "value": value, "labels": dict(labels)})

    def observe(self, name: str, value: float, **labels: str) -> None:
        require_metric_labels(name, labels)
        self.records.append({"metric": name, "value": value, "labels": dict(labels)})


# Kit subjects ---------------------------------------------------------------------------------


class KitSubject:
    """One port (or a producer/consumer pair) plus the seeding helpers the kits use."""

    def __init__(self, **ports: Any) -> None:
        self.faults = Faults()
        self.store = IngestionStore(self.faults)
        for name, factory in ports.items():
            setattr(self, name, factory(self))

    def fail_next(self, operation: str, exc: BaseException) -> None:
        self.faults.fail_next(operation, exc)

    def set_now(self, now: datetime) -> None:
        self.store.now = now

    def audit_items(self) -> list[dict[str, Any]]:
        return list(self.store.audit)

    async def seed_account(self, account: IntegrationAccount) -> None:
        self.store.accounts[(account.tenant_id, account.integration_account_id)] = account

    async def seed_device_integration(self, integration: DeviceIntegration) -> None:
        key = (integration.tenant_id, integration.device_integration_id)
        self.store.device_integrations[key] = integration
        identity = (integration.provider_key, integration.external_identity_hash)
        self.store.external_ids[identity] = key

    async def seed_device(self, device: DeviceV2) -> None:
        self.store.devices[(device.tenant_id, device.device_id)] = device

    async def seed_certificate_binding(self, binding: CertificateBinding) -> None:
        key = (binding.provider_key, binding.certificate_fingerprint)
        self.store.certificate_bindings[key] = binding

    async def seed_component(self, component: DeviceComponent) -> None:
        self.store.components[(component.tenant_id, component.component_id)] = component

    async def device_state(self, device_id: str) -> DeviceIngestState | None:
        row = self.store.device_states.get(device_id)
        return None if row is None else DeviceIngestState(device_id=device_id, **row)

    def recorded(self) -> list[dict[str, Any]]:
        return list(self.metrics.records)


def resolver_subject() -> KitSubject:
    return KitSubject(resolver=lambda s: FakeExternalIdentityResolver(s.store))


def lifecycle_subject() -> KitSubject:
    return KitSubject(repository=lambda s: FakeIntegrationLifecycleRepository(s.store))


def device_reader_subject() -> KitSubject:
    return KitSubject(reader=lambda s: FakeConsistentDeviceReader(s.store))


def trusted_mapping_subject() -> KitSubject:
    return KitSubject(mapping=lambda s: FakeTrustedMapping(s.store))


def queue_subject() -> KitSubject:
    subject = KitSubject(producer=lambda s: FakeIngressQueue(s.faults))
    subject.consumer = subject.producer
    return subject


def quarantine_subject() -> KitSubject:
    return KitSubject(repository=lambda s: FakeQuarantineRepository(s.store))


def ingest_state_subject() -> KitSubject:
    return KitSubject(repository=lambda s: FakeIngestStateRepository(s.store))


def metrics_subject() -> KitSubject:
    return KitSubject(metrics=lambda s: RecordingTelemetryMetrics())
