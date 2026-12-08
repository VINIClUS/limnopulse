from datetime import datetime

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

Reason = ProvisioningConflictReason


def _first(failures: list[ProvisioningConflictReason | None]) -> None:
    for reason in failures:
        if reason is not None:
            raise ProvisioningConflict(reason)


def _same(stored: DeviceCredential | None, expected: DeviceCredential) -> bool:
    return (
        stored is not None
        and stored.status == expected.status
        and stored.version == expected.version
    )


class FakeProvisioningStore:
    def __init__(self) -> None:
        self.integrations: dict[tuple[str, str], DeviceIntegration] = {}
        self.credentials: dict[tuple[str, str], DeviceCredential] = {}
        self.fenced: set[tuple[str, str]] = set()
        self.bindings: dict[tuple[str, str], CertificateBinding] = {}
        self.public_keys: dict[str, tuple[str, str]] = {}
        self.states: dict[str, ProvisioningState] = {}
        self.commands: dict[tuple[str, str], ProvisioningCommandRecord] = {}
        self.audit: dict[str, dict[str, ProviderAuditEvent]] = {}
        self.cursors: dict[str, ReconcileCursor] = {}
        self.pending: dict[tuple[str, str], PendingProvisioning] = {}
        self.writes = 0
        self._faults: dict[str, list[BaseException]] = {}

    def fail_next(self, operation: str, exc: BaseException) -> None:
        self._faults.setdefault(operation, []).append(exc)

    def _check(self, operation: str) -> None:
        pending = self._faults.get(operation)
        if pending:
            raise pending.pop(0)

    async def seed_device_integration(self, integration: DeviceIntegration) -> None:
        self.integrations[(integration.tenant_id, integration.device_integration_id)] = integration

    async def get_device_integration(
        self, tenant_id: str, device_integration_id: str
    ) -> DeviceIntegration | None:
        self._check("get_device_integration")
        return self.integrations.get((tenant_id, device_integration_id))

    async def get_device_credential(
        self, device_integration_id: str, credential_id: str
    ) -> DeviceCredential | None:
        self._check("get_device_credential")
        return self.credentials.get((device_integration_id, credential_id))

    async def list_device_credentials(self, device_integration_id: str) -> list[DeviceCredential]:
        self._check("list_device_credentials")
        return [
            stored
            for (owner, _), stored in sorted(self.credentials.items())
            if owner == device_integration_id
        ]

    async def get_provisioning_state(self, device_integration_id: str) -> ProvisioningState | None:
        self._check("get_provisioning_state")
        return self.states.get(device_integration_id)

    async def get_certificate_binding(
        self, provider_key: str, certificate_fingerprint: str
    ) -> CertificateBinding | None:
        self._check("get_certificate_binding")
        return self.bindings.get((provider_key, certificate_fingerprint))

    async def get_provisioning_command(
        self, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord | None:
        self._check("get_provisioning_command")
        return self.commands.get((device_integration_id, command_id))

    async def list_provider_audit_events(
        self, device_integration_id: str, *, after_sk: str | None, limit: int
    ) -> ProviderAuditPage:
        self._check("list_provider_audit_events")
        require_provider_audit_limit(limit)
        rows = sorted(self.audit.get(device_integration_id, {}).items())
        following = [event for key, event in rows if after_sk is None or key > after_sk]
        page = tuple(following[:limit])
        remaining = len(following) > limit
        return ProviderAuditPage(
            events=page,
            next_after_sk=provider_audit_sort_key(page[-1]) if remaining else None,
        )

    async def record_credential_intent(self, intent: CredentialIntent) -> None:
        self._check("record_credential_intent")
        credential = intent.credential
        owner = credential.device_integration_id
        stored = self.integrations.get((credential.tenant_id, owner))
        state = self.states.get(owner)
        replaced = intent.replaced
        _first(
            [
                Reason.COMMAND_REUSED
                if (owner, intent.command.command_id) in self.commands
                else None,
                Reason.INTEGRATION_STATUS
                if stored is None or stored.status not in intent.allowed_integration_statuses
                else None,
                self._intent_state_failure(state, replaced is None),
                Reason.CREDENTIAL_STATUS
                if (owner, credential.credential_id) in self.credentials
                else None,
                Reason.PUBLIC_KEY_REUSED
                if credential.public_key_sha256 in self.public_keys
                else None,
                None
                if replaced is None
                or (
                    _same(self.credentials.get((owner, replaced.credential_id)), replaced)
                    and replaced.status is CredentialStatus.ENABLED
                    and (owner, replaced.credential_id) not in self.fenced
                )
                else Reason.CREDENTIAL_STATUS,
            ]
        )
        self.writes += 1
        self.commands[(owner, intent.command.command_id)] = intent.command
        self.credentials[(owner, credential.credential_id)] = credential
        self.public_keys[credential.public_key_sha256] = (owner, credential.credential_id)
        self.pending[(intent.integration.provider_key, owner)] = PendingProvisioning(
            provider_key=intent.integration.provider_key,
            device_integration_id=owner,
            credential_id=credential.credential_id,
            requested_at=credential.created_at,
        )
        self.states[owner] = ProvisioningState(
            tenant_id=credential.tenant_id,
            device_integration_id=owner,
            in_flight_credential_id=credential.credential_id,
            live_credential_count=(0 if state is None else state.live_credential_count) + 1,
            fenced_at=None,
            fenced_credential_ids=(),
            version=(0 if state is None else state.version) + 1,
        )

    @staticmethod
    def _intent_state_failure(
        state: ProvisioningState | None, enrolling: bool
    ) -> ProvisioningConflictReason | None:
        if state is None:
            return None
        if state.fenced_at is not None:
            return Reason.FENCED
        if state.in_flight_credential_id is not None:
            return Reason.ROTATION_IN_FLIGHT
        cap = 1 if enrolling else MAX_LIVE_CREDENTIALS
        if state.live_credential_count >= cap:
            return Reason.LIVE_CREDENTIAL_CAP
        return None

    async def apply_credential_transition(self, transition: CredentialTransition) -> None:
        self._check("apply_credential_transition")
        target = transition.integration
        owner = target.device_integration_id
        stored_integration = self.integrations.get((target.tenant_id, owner))
        failures: list[ProvisioningConflictReason | None] = []
        if transition.integration_change is not None:
            current = transition.integration_change.current
            failures.append(
                None
                if stored_integration is not None
                and stored_integration.status == current.status
                and stored_integration.version == current.version
                else Reason.INTEGRATION_STATUS
            )
        elif transition.integration_guard:
            failures.append(
                None
                if stored_integration is not None
                and stored_integration.status in transition.integration_guard
                else Reason.INTEGRATION_STATUS
            )
        for change in transition.changes:
            key = (owner, change.current.credential_id)
            entering_backing = (
                change.updated.status in BACKING_CREDENTIAL_STATUSES
                and change.updated.status != change.current.status
            )
            if entering_backing and key in self.fenced:
                failures.append(Reason.FENCED)
            elif not _same(self.credentials.get(key), change.current):
                failures.append(Reason.CREDENTIAL_STATUS)
        for change in transition.changes:
            failures.append(
                self._binding_failure(target.provider_key, change.current, change.updated)
            )
        for held in transition.held:
            failures.append(
                None
                if _same(self.credentials.get((owner, held.credential_id)), held)
                else Reason.CREDENTIAL_STATUS
            )
        state = self.states.get(owner)
        delta = transition.live_delta()
        if transition.released_marker is not None or delta:
            failures.append(
                None
                if state is not None
                and (
                    transition.released_marker is None
                    or state.in_flight_credential_id == transition.released_marker
                )
                else Reason.CREDENTIAL_STATUS
            )
        audit = self.audit.get(owner, {})
        for event in transition.events:
            failures.append(
                Reason.AUDIT_EVENT_REUSED if provider_audit_sort_key(event) in audit else None
            )
        _first(failures)
        self.writes += 1
        if transition.integration_change is not None:
            self.integrations[(target.tenant_id, owner)] = transition.integration_change.updated
        for change in transition.changes:
            updated = change.updated
            self.credentials[(owner, updated.credential_id)] = updated
            if updated.certificate_fingerprint is not None:
                self.bindings[(target.provider_key, updated.certificate_fingerprint)] = (
                    CertificateBinding(
                        provider_key=target.provider_key,
                        certificate_fingerprint=updated.certificate_fingerprint,
                        tenant_id=updated.tenant_id,
                        device_integration_id=owner,
                        credential_id=updated.credential_id,
                        status=updated.status,
                    )
                )
        if state is not None and (transition.released_marker is not None or delta):
            self.states[owner] = ProvisioningState.model_validate(
                {
                    **state.model_dump(),
                    "in_flight_credential_id": None
                    if transition.released_marker is not None
                    else state.in_flight_credential_id,
                    "live_credential_count": state.live_credential_count + delta,
                    "version": state.version + 1,
                }
            )
        if transition.released_marker is not None:
            self.pending.pop((target.provider_key, owner), None)
        for event in transition.events:
            self.audit.setdefault(owner, {})[provider_audit_sort_key(event)] = event

    def _binding_failure(
        self, provider_key: str, current: DeviceCredential, updated: DeviceCredential
    ) -> ProvisioningConflictReason | None:
        if updated.certificate_fingerprint is None:
            return None
        binding = self.bindings.get((provider_key, updated.certificate_fingerprint))
        if current.certificate_fingerprint is None:
            return None if binding is None else Reason.CERTIFICATE_CLAIMED
        if binding is None or binding.credential_id != current.credential_id:
            return Reason.CREDENTIAL_STATUS
        return None

    async def commit_decommission(self, commit: DecommissionCommit) -> None:
        self._check("commit_decommission")
        current = commit.integration_change.current
        updated = commit.integration_change.updated
        owner = current.device_integration_id
        stored_integration = self.integrations.get((current.tenant_id, owner))
        state = self.states.get(owner)
        if state is not None and state.fenced_at is not None:
            state_failure: ProvisioningConflictReason | None = Reason.FENCED
        elif (commit.state is None) != (state is None) or (
            state is not None and commit.state is not None and state.version != commit.state.version
        ):
            state_failure = Reason.CREDENTIAL_STATUS
        else:
            state_failure = None
        failures: list[ProvisioningConflictReason | None] = [
            Reason.COMMAND_REUSED if (owner, commit.command.command_id) in self.commands else None,
            None
            if stored_integration is not None
            and stored_integration.status == current.status
            and stored_integration.version == current.version
            else Reason.INTEGRATION_VERSION,
            state_failure,
        ]
        for fenced in commit.fenced:
            stored = self.credentials.get((owner, fenced.credential_id))
            failures.append(
                None
                if stored is not None and stored.status in LIVE_CREDENTIAL_STATUSES
                else Reason.CREDENTIAL_STATUS
            )
        failures.append(
            Reason.AUDIT_EVENT_REUSED
            if provider_audit_sort_key(commit.event) in self.audit.get(owner, {})
            else None
        )
        _first(failures)
        self.writes += 1
        self.integrations[(current.tenant_id, owner)] = updated
        self.states[owner] = ProvisioningState(
            tenant_id=current.tenant_id,
            device_integration_id=owner,
            in_flight_credential_id=None if state is None else state.in_flight_credential_id,
            live_credential_count=0 if state is None else state.live_credential_count,
            fenced_at=updated.updated_at,
            fenced_credential_ids=tuple(sorted(item.credential_id for item in commit.fenced)),
            version=(0 if state is None else state.version) + 1,
        )
        self.fenced.update((owner, item.credential_id) for item in commit.fenced)
        self.commands[(owner, commit.command.command_id)] = commit.command
        self.audit.setdefault(owner, {})[provider_audit_sort_key(commit.event)] = commit.event

    async def settle_provisioning_command(
        self,
        device_integration_id: str,
        command_id: str,
        target: ProvisioningCommandStatus,
        *,
        at: datetime,
    ) -> ProvisioningCommandRecord:
        self._check("settle_provisioning_command")
        record = self.commands.get((device_integration_id, command_id))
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
        self.writes += 1
        self.commands[(device_integration_id, command_id)] = settled
        return settled

    async def record_integration_details(self, change: IntegrationDetailsChange) -> None:
        self._check("record_integration_details")
        current = change.current
        key = (current.tenant_id, current.device_integration_id)
        stored = self.integrations.get(key)
        if stored is None or stored.version != current.version or stored.status != current.status:
            raise ProvisioningConflict(Reason.INTEGRATION_VERSION)
        self.writes += 1
        self.integrations[key] = change.updated

    async def get_reconcile_cursor(self, provider_key: str) -> ReconcileCursor | None:
        self._check("get_reconcile_cursor")
        return self.cursors.get(provider_key)

    async def advance_reconcile_cursor(self, cursor: ReconcileCursor) -> None:
        self._check("advance_reconcile_cursor")
        stored = self.cursors.get(cursor.provider_key)
        if (0 if stored is None else stored.version) != cursor.version - 1:
            raise ConflictError("reconcile cursor moved")
        self.writes += 1
        self.cursors[cursor.provider_key] = cursor

    async def list_pending_provisioning(self, provider_key: str) -> tuple[PendingProvisioning, ...]:
        self._check("list_pending_provisioning")
        return tuple(
            pending for (key, _), pending in sorted(self.pending.items()) if key == provider_key
        )


class FakeProvisioningSubject:
    def __init__(self) -> None:
        self.repository = FakeProvisioningStore()

    async def seed_device_integration(self, integration: DeviceIntegration) -> None:
        await self.repository.seed_device_integration(integration)

    def fail_next(self, operation: str, exc: BaseException) -> None:
        self.repository.fail_next(operation, exc)


def fake_provisioning_subject() -> FakeProvisioningSubject:
    return FakeProvisioningSubject()
