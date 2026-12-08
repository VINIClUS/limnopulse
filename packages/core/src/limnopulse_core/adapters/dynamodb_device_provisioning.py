from asyncio import to_thread
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime

from limnopulse_core.adapters.dynamodb_integrations import (
    DEVICE_INTEGRATION_ENTITY_TYPE,
    device_integration_from_item,
)
from limnopulse_core.adapters.dynamodb_v2 import (
    DynamoConditionalConflict,
    DynamoV2KeyBuilder,
    DynamoV2RepositoryBase,
    canonical_timestamp_key,
    parse_canonical_timestamp,
    utc_now,
)
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.device_credentials import (
    BACKING_CREDENTIAL_STATUSES,
    LIVE_CREDENTIAL_STATUSES,
    CredentialStatus,
    DeviceCredential,
)
from limnopulse_core.domain.integrations import DeviceIntegration
from limnopulse_core.domain.provider_audit import ProviderAuditEvent
from limnopulse_core.repositories.device_credentials import (
    MAX_LIVE_CREDENTIALS,
    CertificateBinding,
    CredentialChange,
    CredentialIntent,
    CredentialTransition,
    DecommissionCommit,
    IntegrationDetailsChange,
    PendingProvisioning,
    ProvisioningConflict,
    ProvisioningConflictReason,
    ProvisioningState,
    ReconcileCursor,
)
from limnopulse_core.repositories.provider_audit import (
    ProviderAuditPage,
    provider_audit_sort_key,
    require_provider_audit_limit,
)
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
    ensure_provisioning_command_transition,
)

DEVICE_CREDENTIAL_ENTITY_TYPE = "device_credential"
CERTIFICATE_BINDING_ENTITY_TYPE = "certificate_binding"
PUBLIC_KEY_CLAIM_ENTITY_TYPE = "public_key_claim"
PROVISIONING_STATE_ENTITY_TYPE = "provisioning_state"
PROVISIONING_COMMAND_ENTITY_TYPE = "provisioning_command"
PROVIDER_AUDIT_ENTITY_TYPE = "provider_audit_event"
RECONCILE_CURSOR_ENTITY_TYPE = "reconcile_cursor"
PENDING_PROVISIONING_ENTITY_TYPE = "pending_provisioning"
AUDIT_PUT_CONDITION = "attribute_not_exists(PK) AND attribute_not_exists(SK)"

Reason = ProvisioningConflictReason
Item = dict[str, object]
Classifier = Callable[[], Awaitable[ProvisioningConflictReason]]
Action = tuple[Item, ProvisioningConflictReason | Classifier]

_OPTIONAL_CREDENTIAL_FIELDS = (
    "certificate_fingerprint",
    "certificate_pem",
    "replaces_credential_id",
    "provider_details",
)
_CREDENTIAL_NAMES = {"#status": "status", "#version": "version"}


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("a stored attribute is not a string")
    return value


def _stamped(entity_created: datetime, entity_updated: datetime) -> Item:
    return {
        "created_at": canonical_timestamp_key(entity_created),
        "updated_at": canonical_timestamp_key(entity_updated),
    }


def device_credential_to_item(credential: DeviceCredential, keys: DynamoV2KeyBuilder) -> Item:
    item: Item = {
        **keys.device_credential(credential.device_integration_id, credential.credential_id),
        "entity_type": DEVICE_CREDENTIAL_ENTITY_TYPE,
        "credential_id": credential.credential_id,
        "tenant_id": credential.tenant_id,
        "device_integration_id": credential.device_integration_id,
        "status": credential.status.value,
        "public_key_sha256": credential.public_key_sha256,
        **_stamped(credential.created_at, credential.updated_at),
        "version": credential.version,
        "schema_version": credential.schema_version,
    }
    optional: Item = {
        "certificate_fingerprint": credential.certificate_fingerprint,
        "certificate_pem": credential.certificate_pem,
        "replaces_credential_id": credential.replaces_credential_id,
        "provider_details": dict(credential.provider_details) or None,
    }
    item.update({name: value for name, value in optional.items() if value is not None})
    return item


def device_credential_from_item(item: Mapping[str, object]) -> DeviceCredential:
    return DeviceCredential.model_validate(
        {
            "credential_id": item["credential_id"],
            "tenant_id": item["tenant_id"],
            "device_integration_id": item["device_integration_id"],
            "status": item["status"],
            "public_key_sha256": item["public_key_sha256"],
            "certificate_fingerprint": item.get("certificate_fingerprint"),
            "certificate_pem": item.get("certificate_pem"),
            "provider_details": item.get("provider_details", {}),
            "replaces_credential_id": item.get("replaces_credential_id"),
            "created_at": parse_canonical_timestamp(_text(item["created_at"])),
            "updated_at": parse_canonical_timestamp(_text(item["updated_at"])),
            "version": item["version"],
        }
    )


def certificate_binding_to_item(binding: CertificateBinding, keys: DynamoV2KeyBuilder) -> Item:
    return {
        **keys.certificate_binding(binding.provider_key, binding.certificate_fingerprint),
        "entity_type": CERTIFICATE_BINDING_ENTITY_TYPE,
        "provider_key": binding.provider_key,
        "certificate_fingerprint": binding.certificate_fingerprint,
        "tenant_id": binding.tenant_id,
        "device_integration_id": binding.device_integration_id,
        "credential_id": binding.credential_id,
        "status": binding.status.value,
    }


def certificate_binding_from_item(item: Mapping[str, object]) -> CertificateBinding:
    return CertificateBinding.model_validate(
        {
            name: item[name]
            for name in (
                "provider_key",
                "certificate_fingerprint",
                "tenant_id",
                "device_integration_id",
                "credential_id",
                "status",
            )
        }
    )


def public_key_claim_to_item(credential: DeviceCredential, keys: DynamoV2KeyBuilder) -> Item:
    return {
        **keys.public_key_claim(credential.public_key_sha256),
        "entity_type": PUBLIC_KEY_CLAIM_ENTITY_TYPE,
        "tenant_id": credential.tenant_id,
        "device_integration_id": credential.device_integration_id,
        "credential_id": credential.credential_id,
    }


def provisioning_state_from_item(item: Mapping[str, object]) -> ProvisioningState:
    fenced_at = item.get("fenced_at")
    fenced_ids = item.get("fenced_credential_ids", [])
    return ProvisioningState.model_validate(
        {
            "tenant_id": item["tenant_id"],
            "device_integration_id": item["device_integration_id"],
            "in_flight_credential_id": item.get("in_flight_credential_id"),
            "live_credential_count": item["live_credential_count"],
            "fenced_at": None if fenced_at is None else parse_canonical_timestamp(_text(fenced_at)),
            "fenced_credential_ids": tuple(fenced_ids) if isinstance(fenced_ids, list) else (),
            "version": item["version"],
        }
    )


def reconcile_cursor_from_item(item: Mapping[str, object]) -> ReconcileCursor:
    return ReconcileCursor.model_validate(
        {name: item[name] for name in ("provider_key", "device_integration_id", "version")}
    )


def pending_provisioning_to_item(pending: PendingProvisioning, keys: DynamoV2KeyBuilder) -> Item:
    return {
        **keys.pending_provisioning(pending.provider_key, pending.device_integration_id),
        "entity_type": PENDING_PROVISIONING_ENTITY_TYPE,
        "provider_key": pending.provider_key,
        "device_integration_id": pending.device_integration_id,
        "credential_id": pending.credential_id,
        "requested_at": canonical_timestamp_key(pending.requested_at),
    }


def pending_provisioning_from_item(item: Mapping[str, object]) -> PendingProvisioning:
    return PendingProvisioning.model_validate(
        {
            "provider_key": item["provider_key"],
            "device_integration_id": item["device_integration_id"],
            "credential_id": item["credential_id"],
            "requested_at": parse_canonical_timestamp(_text(item["requested_at"])),
        }
    )


def provisioning_command_to_item(
    record: ProvisioningCommandRecord, keys: DynamoV2KeyBuilder
) -> Item:
    item: Item = {
        **keys.provisioning_command(record.device_integration_id, record.command_id),
        "entity_type": PROVISIONING_COMMAND_ENTITY_TYPE,
        "command_id": record.command_id,
        "tenant_id": record.tenant_id,
        "device_integration_id": record.device_integration_id,
        "kind": record.kind.value,
        "request_sha256": record.request_sha256,
        "command_json": record.command_json,
        "status": record.status.value,
        **_stamped(record.created_at, record.updated_at),
        "version": record.version,
        "schema_version": record.schema_version,
    }
    if record.credential_id is not None:
        item["credential_id"] = record.credential_id
    if record.replaces_credential_id is not None:
        item["replaces_credential_id"] = record.replaces_credential_id
    return item


def provisioning_command_from_item(item: Mapping[str, object]) -> ProvisioningCommandRecord:
    return ProvisioningCommandRecord.model_validate(
        {
            "command_id": item["command_id"],
            "tenant_id": item["tenant_id"],
            "device_integration_id": item["device_integration_id"],
            "kind": item["kind"],
            "credential_id": item.get("credential_id"),
            "replaces_credential_id": item.get("replaces_credential_id"),
            "request_sha256": item["request_sha256"],
            "command_json": item["command_json"],
            "status": item["status"],
            "created_at": parse_canonical_timestamp(_text(item["created_at"])),
            "updated_at": parse_canonical_timestamp(_text(item["updated_at"])),
            "version": item["version"],
        }
    )


def provider_audit_event_to_item(event: ProviderAuditEvent, keys: DynamoV2KeyBuilder) -> Item:
    item: Item = {
        **keys.provider_audit_event(event.device_integration_id, event.occurred_at, event.event_id),
        "entity_type": PROVIDER_AUDIT_ENTITY_TYPE,
        "event_id": event.event_id,
        "action": event.action.value,
        "actor_kind": event.actor.kind.value,
        "actor_id": event.actor.id,
        "tenant_id": event.tenant_id,
        "device_id": event.device_id,
        "device_integration_id": event.device_integration_id,
        "outcome": event.outcome.value,
        "occurred_at": canonical_timestamp_key(event.occurred_at),
    }
    if event.provider_evidence:
        item["provider_evidence"] = dict(event.provider_evidence)
    return item


def provider_audit_event_from_item(item: Mapping[str, object]) -> ProviderAuditEvent:
    return ProviderAuditEvent.model_validate(
        {
            "event_id": item["event_id"],
            "action": item["action"],
            "actor": {"kind": item["actor_kind"], "id": item["actor_id"]},
            "tenant_id": item["tenant_id"],
            "device_id": item["device_id"],
            "device_integration_id": item["device_integration_id"],
            "outcome": item["outcome"],
            "occurred_at": parse_canonical_timestamp(_text(item["occurred_at"])),
            "provider_evidence": item.get("provider_evidence", {}),
        }
    )


def _status_values(prefix: str, statuses: Sequence[str]) -> dict[str, object]:
    return {f":{prefix}{index}": status for index, status in enumerate(statuses)}


class DynamoDeviceProvisioningRepository(DynamoV2RepositoryBase):
    def __init__(
        self,
        table_name: str,
        client: object,
        *,
        audit_table_name: str,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(table_name, client, clock=clock)
        self.audit_table_name = audit_table_name

    async def get_device_integration(
        self, tenant_id: str, device_integration_id: str
    ) -> DeviceIntegration | None:
        item = await self.get_item(
            self.keys.device_integration(tenant_id, device_integration_id), consistent=True
        )
        if (
            item is None
            or item.get("entity_type") != DEVICE_INTEGRATION_ENTITY_TYPE
            or item.get("tenant_id") != tenant_id
        ):
            return None
        return device_integration_from_item(item)

    async def get_device_credential(
        self, device_integration_id: str, credential_id: str
    ) -> DeviceCredential | None:
        item = await self.get_item(
            self.keys.device_credential(device_integration_id, credential_id), consistent=True
        )
        if item is None or item.get("entity_type") != DEVICE_CREDENTIAL_ENTITY_TYPE:
            return None
        return device_credential_from_item(item)

    async def list_device_credentials(self, device_integration_id: str) -> list[DeviceCredential]:
        items = await self.query_prefix(
            self.keys.device_integration_partition(device_integration_id),
            self.keys.DEVICE_CREDENTIAL_PREFIX,
            consistent=True,
        )
        return [
            device_credential_from_item(item)
            for item in items
            if item.get("entity_type") == DEVICE_CREDENTIAL_ENTITY_TYPE
        ]

    async def get_provisioning_state(self, device_integration_id: str) -> ProvisioningState | None:
        item = await self.get_item(
            self.keys.provisioning_state(device_integration_id), consistent=True
        )
        if item is None or item.get("entity_type") != PROVISIONING_STATE_ENTITY_TYPE:
            return None
        return provisioning_state_from_item(item)

    async def get_certificate_binding(
        self, provider_key: str, certificate_fingerprint: str
    ) -> CertificateBinding | None:
        item = await self.get_item(
            self.keys.certificate_binding(provider_key, certificate_fingerprint), consistent=True
        )
        if item is None or item.get("entity_type") != CERTIFICATE_BINDING_ENTITY_TYPE:
            return None
        return certificate_binding_from_item(item)

    async def get_provisioning_command(
        self, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord | None:
        item = await self.get_item(
            self.keys.provisioning_command(device_integration_id, command_id), consistent=True
        )
        if item is None or item.get("entity_type") != PROVISIONING_COMMAND_ENTITY_TYPE:
            return None
        return provisioning_command_from_item(item)

    async def list_provider_audit_events(
        self, device_integration_id: str, *, after_sk: str | None, limit: int
    ) -> ProviderAuditPage:
        require_provider_audit_limit(limit)
        items = await to_thread(self._audit_rows_sync, device_integration_id, after_sk, limit + 1)
        events = tuple(
            provider_audit_event_from_item(item)
            for item in items[:limit]
            if item.get("entity_type") == PROVIDER_AUDIT_ENTITY_TYPE
        )
        remaining = len(items) > limit and bool(events)
        return ProviderAuditPage(
            events=events,
            next_after_sk=provider_audit_sort_key(events[-1]) if remaining else None,
        )

    async def get_reconcile_cursor(self, provider_key: str) -> ReconcileCursor | None:
        item = await self.get_item(self.keys.reconcile_cursor(provider_key), consistent=True)
        if item is None or item.get("entity_type") != RECONCILE_CURSOR_ENTITY_TYPE:
            return None
        return reconcile_cursor_from_item(item)

    async def advance_reconcile_cursor(self, cursor: ReconcileCursor) -> None:
        values: dict[str, object] = {
            ":entity_type": RECONCILE_CURSOR_ENTITY_TYPE,
            ":provider_key": cursor.provider_key,
            ":device_integration_id": cursor.device_integration_id,
            ":next_version": cursor.version,
        }
        condition = "attribute_not_exists(PK)"
        if cursor.version > 1:
            condition = "attribute_exists(PK) AND #version = :version"
            values[":version"] = cursor.version - 1
        request = self.update_request(
            self.keys.reconcile_cursor(cursor.provider_key),
            update_expression="SET #entity_type = :entity_type, #provider_key = :provider_key,"
            " #device_integration_id = :device_integration_id, #version = :next_version",
            condition=condition,
            names={
                "#entity_type": "entity_type",
                "#provider_key": "provider_key",
                "#device_integration_id": "device_integration_id",
                "#version": "version",
            },
            values=values,
        )
        try:
            await self.update_item(request)
        except DynamoConditionalConflict as exc:
            raise ConflictError("reconcile cursor moved") from exc

    async def list_pending_provisioning(self, provider_key: str) -> tuple[PendingProvisioning, ...]:
        items = await self.query_prefix(
            self.keys.reconcile_partition(provider_key),
            self.keys.PENDING_PROVISIONING_PREFIX,
            consistent=True,
        )
        return tuple(
            pending_provisioning_from_item(item)
            for item in items
            if item.get("entity_type") == PENDING_PROVISIONING_ENTITY_TYPE
        )

    async def record_credential_intent(self, intent: CredentialIntent) -> None:
        credential = intent.credential
        owner = credential.device_integration_id
        enrolling = intent.replaced is None
        allowed = sorted(status.value for status in intent.allowed_integration_statuses)
        names = {
            "#tenant": "tenant_id",
            "#owner": "device_integration_id",
            "#entity": "entity_type",
            "#in_flight": "in_flight_credential_id",
            "#live": "live_credential_count",
            "#version": "version",
            "#fenced_at": "fenced_at",
        }
        actions: list[Action] = [
            (
                {
                    "Put": self.put_new_request(
                        provisioning_command_to_item(intent.command, self.keys)
                    )
                },
                Reason.COMMAND_REUSED,
            ),
            (
                {
                    "ConditionCheck": self.condition_check_request(
                        self.keys.device_integration(credential.tenant_id, owner),
                        condition="attribute_exists(PK) AND #status IN ("
                        + ", ".join(_status_values("allowed", allowed))
                        + ")",
                        names={"#status": "status"},
                        values=_status_values("allowed", allowed),
                    )
                },
                Reason.INTEGRATION_STATUS,
            ),
            (
                {
                    "Update": self.update_request(
                        self.keys.provisioning_state(owner),
                        update_expression=(
                            "SET #tenant = :tenant, #owner = :owner, #entity = :entity,"
                            " #in_flight = :credential,"
                            " #live = if_not_exists(#live, :zero) + :one,"
                            " #version = if_not_exists(#version, :zero) + :one"
                        ),
                        condition=(
                            "attribute_not_exists(#fenced_at) AND attribute_not_exists(#in_flight)"
                            " AND (attribute_not_exists(#live) OR #live < :cap)"
                        ),
                        names=names,
                        values={
                            ":tenant": credential.tenant_id,
                            ":owner": owner,
                            ":entity": PROVISIONING_STATE_ENTITY_TYPE,
                            ":credential": credential.credential_id,
                            ":zero": 0,
                            ":one": 1,
                            ":cap": 1 if enrolling else MAX_LIVE_CREDENTIALS,
                        },
                    )
                },
                lambda: self._intent_state_failure(owner, enrolling),
            ),
            (
                {"Put": self.put_new_request(device_credential_to_item(credential, self.keys))},
                Reason.CREDENTIAL_STATUS,
            ),
            (
                {"Put": self.put_new_request(public_key_claim_to_item(credential, self.keys))},
                Reason.PUBLIC_KEY_REUSED,
            ),
            (
                {
                    "Put": self.put_request(
                        pending_provisioning_to_item(
                            PendingProvisioning(
                                provider_key=intent.integration.provider_key,
                                device_integration_id=owner,
                                credential_id=credential.credential_id,
                                requested_at=credential.created_at,
                            ),
                            self.keys,
                        )
                    )
                },
                Reason.CREDENTIAL_STATUS,
            ),
        ]
        if intent.replaced is not None:
            actions.append(
                (
                    {
                        "ConditionCheck": self.condition_check_request(
                            self.keys.device_credential(owner, intent.replaced.credential_id),
                            condition=(
                                "attribute_exists(PK) AND #status = :enabled"
                                " AND #version = :version AND attribute_not_exists(#fenced_at)"
                            ),
                            names={**_CREDENTIAL_NAMES, "#fenced_at": "fenced_at"},
                            values={
                                ":enabled": CredentialStatus.ENABLED.value,
                                ":version": intent.replaced.version,
                            },
                        )
                    },
                    Reason.CREDENTIAL_STATUS,
                )
            )
        await self._transact(actions)

    async def apply_credential_transition(self, transition: CredentialTransition) -> None:
        target = transition.integration
        owner = target.device_integration_id
        actions: list[Action] = []
        if transition.integration_change is not None:
            actions.extend(
                (action, Reason.INTEGRATION_STATUS)
                for action in self._integration_updates(
                    transition.integration_change.current,
                    transition.integration_change.updated,
                )
            )
        elif transition.integration_guard:
            guard = sorted(status.value for status in transition.integration_guard)
            actions.append(
                (
                    {
                        "ConditionCheck": self.condition_check_request(
                            self.keys.device_integration(target.tenant_id, owner),
                            condition="attribute_exists(PK) AND #status IN ("
                            + ", ".join(_status_values("guard", guard))
                            + ")",
                            names={"#status": "status"},
                            values=_status_values("guard", guard),
                        )
                    },
                    Reason.INTEGRATION_STATUS,
                )
            )
        actions.extend(self._credential_update(change) for change in transition.changes)
        actions.extend(
            binding
            for change in transition.changes
            if (binding := self._binding_write(target.provider_key, change)) is not None
        )
        actions.extend(
            (
                {
                    "ConditionCheck": self.condition_check_request(
                        self.keys.device_credential(owner, held.credential_id),
                        condition="attribute_exists(PK) AND #status = :status"
                        " AND #version = :version",
                        names=_CREDENTIAL_NAMES,
                        values={":status": held.status.value, ":version": held.version},
                    )
                },
                Reason.CREDENTIAL_STATUS,
            )
            for held in transition.held
        )
        delta = transition.live_delta()
        if transition.released_marker is not None or delta:
            actions.append(self._state_release(owner, transition.released_marker, delta))
        if transition.released_marker is not None:
            actions.append(self._pending_release(target.provider_key, owner))
        actions.extend(
            ({"Put": self._audit_put(event)}, Reason.AUDIT_EVENT_REUSED)
            for event in transition.events
        )
        await self._transact(actions)

    async def commit_decommission(self, commit: DecommissionCommit) -> None:
        current = commit.integration_change.current
        owner = current.device_integration_id
        fenced_at = canonical_timestamp_key(commit.integration_change.updated.updated_at)
        state_condition = (
            "attribute_not_exists(PK)"
            if commit.state is None
            else "attribute_exists(PK) AND #version = :version AND attribute_not_exists(#fenced_at)"
        )
        state_values: dict[str, object] = {
            ":tenant": current.tenant_id,
            ":owner": owner,
            ":entity": PROVISIONING_STATE_ENTITY_TYPE,
            ":fenced_at": fenced_at,
            ":fenced_ids": sorted(item.credential_id for item in commit.fenced),
            ":zero": 0,
            ":one": 1,
        }
        if commit.state is not None:
            state_values[":version"] = commit.state.version
        actions: list[Action] = [
            (
                {
                    "Put": self.put_new_request(
                        provisioning_command_to_item(commit.command, self.keys)
                    )
                },
                Reason.COMMAND_REUSED,
            ),
            *(
                (action, Reason.INTEGRATION_VERSION)
                for action in self._integration_updates(current, commit.integration_change.updated)
            ),
            (
                {
                    "Update": self.update_request(
                        self.keys.provisioning_state(owner),
                        update_expression=(
                            "SET #tenant = :tenant, #owner = :owner, #entity = :entity,"
                            " #fenced_at = :fenced_at, #fenced_ids = :fenced_ids,"
                            " #live = if_not_exists(#live, :zero),"
                            " #version = if_not_exists(#version, :zero) + :one"
                        ),
                        condition=state_condition,
                        names={
                            "#tenant": "tenant_id",
                            "#owner": "device_integration_id",
                            "#entity": "entity_type",
                            "#fenced_at": "fenced_at",
                            "#fenced_ids": "fenced_credential_ids",
                            "#live": "live_credential_count",
                            "#version": "version",
                        },
                        values=state_values,
                    )
                },
                lambda: self._decommission_state_failure(owner),
            ),
            *(self._fence_mark(owner, fenced.credential_id, fenced_at) for fenced in commit.fenced),
            ({"Put": self._audit_put(commit.event)}, Reason.AUDIT_EVENT_REUSED),
        ]
        await self._transact(actions)

    async def settle_provisioning_command(
        self,
        device_integration_id: str,
        command_id: str,
        target: ProvisioningCommandStatus,
        *,
        at: datetime,
    ) -> ProvisioningCommandRecord:
        record = await self.get_provisioning_command(device_integration_id, command_id)
        if record is None:
            raise NotFoundError("provisioning command not found")
        if record.status == target:
            return record
        ensure_provisioning_command_transition(record.status, target)
        settled = ProvisioningCommandRecord.model_validate(
            {
                **record.model_dump(),
                "status": target,
                "updated_at": at,
                "version": record.version + 1,
            }
        )
        request = self.update_request(
            self.keys.provisioning_command(device_integration_id, command_id),
            update_expression="SET #status = :status, #updated_at = :updated_at,"
            " #version = :next_version",
            condition="attribute_exists(PK) AND #status = :current AND #version = :version",
            names={"#status": "status", "#updated_at": "updated_at", "#version": "version"},
            values={
                ":status": target.value,
                ":updated_at": canonical_timestamp_key(at),
                ":next_version": settled.version,
                ":current": record.status.value,
                ":version": record.version,
            },
        )
        try:
            await self.update_item(request)
        except DynamoConditionalConflict as exc:
            raise ConflictError("provisioning command version conflict") from exc
        return settled

    def _integration_updates(
        self, current: DeviceIntegration, updated: DeviceIntegration
    ) -> list[Item]:
        names = {"#status": "status", "#version": "version"}
        return [
            {
                "Update": self.update_request(
                    self.keys.device_integration(current.tenant_id, current.device_integration_id),
                    update_expression=(
                        "SET #status = :status, #updated_at = :updated_at, #version = :next_version"
                    ),
                    condition="attribute_exists(PK) AND #version = :version AND #status = :current",
                    names={**names, "#updated_at": "updated_at"},
                    values={
                        ":status": updated.status.value,
                        ":updated_at": canonical_timestamp_key(updated.updated_at),
                        ":next_version": updated.version,
                        ":version": current.version,
                        ":current": current.status.value,
                    },
                )
            },
            {
                "Update": self.update_request(
                    self.keys.external_identity(
                        current.provider_key, current.external_identity_hash
                    ),
                    update_expression="SET #status = :status, #version = :next_version",
                    condition="attribute_exists(PK) AND #version = :version AND #owner = :owner",
                    names={**names, "#owner": "device_integration_id"},
                    values={
                        ":status": updated.status.value,
                        ":next_version": updated.version,
                        ":version": current.version,
                        ":owner": current.device_integration_id,
                    },
                )
            },
        ]

    def _credential_update(self, change: CredentialChange) -> Action:
        current, updated = change.current, change.updated
        item = device_credential_to_item(updated, self.keys)
        assigned = {
            name: value
            for name, value in item.items()
            if name not in {"PK", "SK", "created_at", "entity_type"}
        }
        removed = [name for name in _OPTIONAL_CREDENTIAL_FIELDS if name not in item]
        placeholders = {name: f"#a{index}" for index, name in enumerate(assigned)}
        names = {placeholder: name for name, placeholder in placeholders.items()}
        names.update({f"#r{index}": name for index, name in enumerate(removed)})
        values: dict[str, object] = {
            f":a{index}": value for index, value in enumerate(assigned.values())
        }
        values.update(
            {":current_status": current.status.value, ":current_version": current.version}
        )
        expression = "SET " + ", ".join(
            f"{placeholder} = :a{index}" for index, placeholder in enumerate(placeholders.values())
        )
        if removed:
            expression += " REMOVE " + ", ".join(f"#r{index}" for index in range(len(removed)))
        condition = (
            f"attribute_exists(PK) AND {placeholders['status']} = :current_status"
            f" AND {placeholders['version']} = :current_version"
        )
        entering_backing = (
            updated.status in BACKING_CREDENTIAL_STATUSES and updated.status != current.status
        )
        if entering_backing:
            condition += " AND attribute_not_exists(#fenced_at)"
            names["#fenced_at"] = "fenced_at"
        owner = current.device_integration_id
        credential_id = current.credential_id

        async def classify() -> ProvisioningConflictReason:
            stored = await self.get_item(
                self.keys.device_credential(owner, credential_id), consistent=True
            )
            if entering_backing and stored is not None and "fenced_at" in stored:
                return Reason.FENCED
            return Reason.CREDENTIAL_STATUS

        return (
            {
                "Update": self.update_request(
                    self.keys.device_credential(owner, credential_id),
                    update_expression=expression,
                    condition=condition,
                    names=names,
                    values=values,
                )
            },
            classify,
        )

    def _fence_mark(self, owner: str, credential_id: str, fenced_at: str) -> Action:
        live = _status_values("live", sorted(status.value for status in LIVE_CREDENTIAL_STATUSES))
        return (
            {
                "Update": self.update_request(
                    self.keys.device_credential(owner, credential_id),
                    update_expression="SET #fenced_at = :fenced_at",
                    condition=f"attribute_exists(PK) AND #status IN ({', '.join(live)})",
                    names={"#status": "status", "#fenced_at": "fenced_at"},
                    values={":fenced_at": fenced_at, **live},
                )
            },
            Reason.CREDENTIAL_STATUS,
        )

    def _binding_write(self, provider_key: str, change: CredentialChange) -> Action | None:
        updated = change.updated
        if updated.certificate_fingerprint is None:
            return None
        if change.current.certificate_fingerprint is None:
            binding = CertificateBinding(
                provider_key=provider_key,
                certificate_fingerprint=updated.certificate_fingerprint,
                tenant_id=updated.tenant_id,
                device_integration_id=updated.device_integration_id,
                credential_id=updated.credential_id,
                status=updated.status,
            )
            return (
                {"Put": self.put_new_request(certificate_binding_to_item(binding, self.keys))},
                Reason.CERTIFICATE_CLAIMED,
            )
        return (
            {
                "Update": self.update_request(
                    self.keys.certificate_binding(provider_key, updated.certificate_fingerprint),
                    update_expression="SET #status = :status",
                    condition="attribute_exists(PK) AND #credential = :credential",
                    names={"#status": "status", "#credential": "credential_id"},
                    values={":status": updated.status.value, ":credential": updated.credential_id},
                )
            },
            Reason.CREDENTIAL_STATUS,
        )

    def _state_release(self, owner: str, released: str | None, delta: int) -> Action:
        names = {"#live": "live_credential_count", "#version": "version"}
        values: dict[str, object] = {":zero": 0, ":one": 1, ":delta": delta}
        expression = (
            "SET #live = if_not_exists(#live, :zero) + :delta,"
            " #version = if_not_exists(#version, :zero) + :one"
        )
        condition = "attribute_exists(PK)"
        if released is not None:
            names["#in_flight"] = "in_flight_credential_id"
            values[":released"] = released
            expression += " REMOVE #in_flight"
            condition += " AND #in_flight = :released"
        return (
            {
                "Update": self.update_request(
                    self.keys.provisioning_state(owner),
                    update_expression=expression,
                    condition=condition,
                    names=names,
                    values=values,
                )
            },
            Reason.CREDENTIAL_STATUS,
        )

    def _pending_release(self, provider_key: str, owner: str) -> Action:
        return (
            {
                "Delete": {
                    "TableName": self.table_name,
                    "Key": self.serialize_item(self.keys.pending_provisioning(provider_key, owner)),
                }
            },
            Reason.CREDENTIAL_STATUS,
        )

    def _audit_put(self, event: ProviderAuditEvent) -> Item:
        return {
            "TableName": self.audit_table_name,
            "Item": self.serialize_item(provider_audit_event_to_item(event, self.keys)),
            "ConditionExpression": AUDIT_PUT_CONDITION,
        }

    async def _intent_state_failure(
        self, owner: str, enrolling: bool
    ) -> ProvisioningConflictReason:
        state = await self.get_provisioning_state(owner)
        if state is None:
            return Reason.CREDENTIAL_STATUS
        if state.fenced_at is not None:
            return Reason.FENCED
        if state.in_flight_credential_id is not None:
            return Reason.ROTATION_IN_FLIGHT
        cap = 1 if enrolling else MAX_LIVE_CREDENTIALS
        if state.live_credential_count >= cap:
            return Reason.LIVE_CREDENTIAL_CAP
        return Reason.CREDENTIAL_STATUS

    async def _decommission_state_failure(self, owner: str) -> ProvisioningConflictReason:
        state = await self.get_provisioning_state(owner)
        if state is not None and state.fenced_at is not None:
            return Reason.FENCED
        return Reason.CREDENTIAL_STATUS

    async def _transact(self, actions: Sequence[Action]) -> None:
        try:
            await self.transact_write([action for action, _ in actions])
        except DynamoConditionalConflict as exc:
            failed = actions[min(exc.failed_indexes)][1]
            reason = failed if isinstance(failed, ProvisioningConflictReason) else await failed()
            raise ProvisioningConflict(reason) from exc

    def _audit_rows_sync(
        self, device_integration_id: str, after_sk: str | None, wanted: int
    ) -> list[dict[str, object]]:
        values: dict[str, object] = {
            ":pk": self.keys.provider_audit_partition(device_integration_id)
        }
        condition = "PK = :pk"
        if after_sk is not None:
            condition += " AND SK > :sk_lower"
            values[":sk_lower"] = after_sk
        rows: list[dict[str, object]] = []
        start: object = None
        while len(rows) < wanted:
            request: dict[str, object] = {
                "TableName": self.audit_table_name,
                "KeyConditionExpression": condition,
                "ExpressionAttributeValues": self.serialize_values(values),
                "ConsistentRead": True,
                "ScanIndexForward": True,
                "Limit": wanted - len(rows),
            }
            if start is not None:
                request["ExclusiveStartKey"] = start
            response = self.client.query(**request)
            rows.extend(self.deserialize_item(item) for item in response.get("Items", []))
            start = response.get("LastEvaluatedKey")
            if start is None:
                break
        return rows[:wanted]

    async def record_integration_details(self, change: IntegrationDetailsChange) -> None:
        current, updated = change.current, change.updated
        names = {"#updated_at": "updated_at", "#version": "version", "#status": "status"}
        values: dict[str, object] = {
            ":updated_at": canonical_timestamp_key(updated.updated_at),
            ":next_version": updated.version,
            ":version": current.version,
            ":status": current.status.value,
        }
        expression = "SET #updated_at = :updated_at, #version = :next_version"
        names["#details"] = "provider_details"
        if updated.provider_details:
            values[":details"] = dict(updated.provider_details)
            expression += ", #details = :details"
        else:
            expression += " REMOVE #details"
        await self._transact(
            [
                (
                    {
                        "Update": self.update_request(
                            self.keys.device_integration(
                                current.tenant_id, current.device_integration_id
                            ),
                            update_expression=expression,
                            condition=(
                                "attribute_exists(PK) AND #version = :version AND #status = :status"
                            ),
                            names=names,
                            values=values,
                        )
                    },
                    Reason.INTEGRATION_VERSION,
                ),
                (
                    {
                        "Update": self.update_request(
                            self.keys.external_identity(
                                current.provider_key, current.external_identity_hash
                            ),
                            update_expression="SET #version = :next_version",
                            condition=(
                                "attribute_exists(PK) AND #version = :version AND #owner = :owner"
                            ),
                            names={"#version": "version", "#owner": "device_integration_id"},
                            values={
                                ":next_version": updated.version,
                                ":version": current.version,
                                ":owner": current.device_integration_id,
                            },
                        )
                    },
                    Reason.INTEGRATION_VERSION,
                ),
            ]
        )
