from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from functools import cache
from hashlib import sha256
from typing import Any, Protocol

import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.device_credentials import CredentialStatus, DeviceCredential
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import (
    ProviderAuditAction,
    ProviderAuditActor,
    ProviderAuditActorKind,
    ProviderAuditEvent,
    ProviderAuditOutcome,
)
from limnopulse_core.domain.provisioning import (
    DecommissionCommand,
    EnrollCommand,
    RotateCommand,
)
from limnopulse_core.repositories.device_credentials import (
    MAX_LIVE_CREDENTIALS,
    CertificateBinding,
    CredentialChange,
    CredentialIntent,
    CredentialTransition,
    DecommissionCommit,
    IntegrationChange,
    IntegrationDetailsChange,
    PendingProvisioning,
    ProvisioningConflict,
    ProvisioningConflictReason,
    ProvisioningState,
    ReconcileCursor,
)
from limnopulse_core.repositories.provider_audit import provider_audit_sort_key
from limnopulse_core.repositories.provisioning_commands import (
    ProvisioningCommandRecord,
    ProvisioningCommandStatus,
)
from tests.support.ingestion_contract_kits import kit_ids, store_errors
from tests.support.provider_certificates import (
    certificate_pem,
    csr_pem,
    ec_key,
    pem_der,
    rsa_key,
    spki_sha256,
)

Reason = ProvisioningConflictReason
S = CredentialStatus
DI = DeviceIntegrationStatus

TENANT = "tenant-a"
OTHER_TENANT = "tenant-b"
INTEGRATION = "di_" + "2" * 32
OTHER_INTEGRATION = "di_" + "7" * 32
DEVICE = "dev-1"
OTHER_DEVICE = "dev-2"
ACCOUNT = "ia_" + "1" * 32
PROVIDER_KEY = "mqtt_direct"
OTHER_PROVIDER_KEY = "https_direct"
CREATED = datetime(2026, 12, 1, tzinfo=UTC)
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
USER = ProviderAuditActor(kind=ProviderAuditActorKind.USER, id="user-1")
WORKER = ProviderAuditActor(kind=ProviderAuditActorKind.WORKER, id="provisioning-worker")
ALL_INTEGRATION_STATUSES = frozenset(DeviceIntegrationStatus)
ISSUABLE = frozenset({DI.PROVISIONING, DI.ACTIVE, DI.ERROR})
ENROLLABLE = frozenset({DI.PROVISIONING, DI.ERROR})
ROTATABLE = frozenset({DI.ACTIVE})
LIVE = frozenset({S.REQUESTED, S.ISSUED, S.ENABLED})


@cache
def signer(index: int) -> Any:
    if index < 3:
        return ec_key(("secp256r1", "secp384r1", "secp521r1")[index])
    if index == 3:
        return rsa_key(2048)
    return ec.generate_private_key(ec.SECP256R1())


@cache
def request_pem(index: int) -> str:
    return csr_pem(signer(index))


@cache
def public_key(index: int) -> str:
    return spki_sha256(signer(index))


@cache
def certificate(index: int) -> str:
    return certificate_pem(signer(index))


@cache
def fingerprint(index: int) -> str:
    return sha256(pem_der(certificate(index))).hexdigest()


def credential_id(number: int) -> str:
    return f"cred_{number:032x}"


def command_id(number: int) -> str:
    return f"cmd_{number:032x}"


def event_id(number: int) -> str:
    return f"audit_{number:032x}"


def integration(**overrides: Any) -> DeviceIntegration:
    payload: dict[str, Any] = {
        "tenant_id": TENANT,
        "device_integration_id": INTEGRATION,
        "device_id": DEVICE,
        "integration_account_id": ACCOUNT,
        "provider_key": PROVIDER_KEY,
        "external_identity_hash": "a" * 64,
        "status": DI.PROVISIONING,
        "created_at": CREATED,
        "updated_at": CREATED,
        "version": 1,
    }
    payload.update(overrides)
    return DeviceIntegration.model_validate(payload)


def other_integration(**overrides: Any) -> DeviceIntegration:
    return integration(
        **{
            "tenant_id": OTHER_TENANT,
            "device_integration_id": OTHER_INTEGRATION,
            "device_id": OTHER_DEVICE,
            "external_identity_hash": "b" * 64,
            **overrides,
        }
    )


def credential(number: int = 1, key: int = 0, **overrides: Any) -> DeviceCredential:
    payload: dict[str, Any] = {
        "credential_id": credential_id(number),
        "tenant_id": TENANT,
        "device_integration_id": INTEGRATION,
        "status": S.REQUESTED,
        "public_key_sha256": public_key(key),
        "created_at": NOW,
        "updated_at": NOW,
        "version": 1,
    }
    payload.update(overrides)
    return DeviceCredential.model_validate(payload)


def moved(current: DeviceCredential, status: CredentialStatus, **changes: Any) -> DeviceCredential:
    return DeviceCredential.model_validate(
        {
            **current.model_dump(),
            "status": status,
            "updated_at": NOW,
            "version": current.version + 1,
            **changes,
        }
    )


def certified(current: DeviceCredential, key: int, status: CredentialStatus) -> DeviceCredential:
    return moved(
        current,
        status,
        certificate_fingerprint=fingerprint(key),
        certificate_pem=certificate(key),
        provider_details={"certificate_reference": f"certificate-{key}"},
    )


def moved_integration(
    current: DeviceIntegration, status: DeviceIntegrationStatus
) -> IntegrationChange:
    updated = DeviceIntegration.model_validate(
        {
            **current.model_dump(),
            "status": status,
            "updated_at": NOW,
            "version": current.version + 1,
        }
    )
    return IntegrationChange(current=current, updated=updated)


def enroll_command(number: int = 1, *, credential_number: int = 1, key: int = 0) -> EnrollCommand:
    return EnrollCommand(
        command_id=command_id(number),
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        requested_by=USER,
        requested_at=NOW,
        credential_id=credential_id(credential_number),
        csr_pem=request_pem(key),
    )


def rotate_command(number: int, *, credential_number: int, key: int) -> RotateCommand:
    return RotateCommand(
        command_id=command_id(number),
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        requested_by=USER,
        requested_at=NOW,
        credential_id=credential_id(credential_number),
        csr_pem=request_pem(key),
    )


def decommission_command(number: int = 9) -> DecommissionCommand:
    return DecommissionCommand(
        command_id=command_id(number),
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        requested_by=USER,
        requested_at=NOW,
    )


def command_record(
    command: EnrollCommand | RotateCommand | DecommissionCommand,
    *,
    replaces_credential_id: str | None = None,
    request_sha256: str = "d" * 64,
) -> ProvisioningCommandRecord:
    credential = None if isinstance(command, DecommissionCommand) else command.credential_id
    return ProvisioningCommandRecord(
        command_id=command.command_id,
        tenant_id=command.tenant_id,
        device_integration_id=command.device_integration_id,
        kind=command.kind,
        credential_id=credential,
        replaces_credential_id=replaces_credential_id,
        request_sha256=request_sha256,
        command_json=command.to_json(),
        created_at=NOW,
        updated_at=NOW,
        version=1,
    )


def audit_event(
    number: int,
    action: ProviderAuditAction = ProviderAuditAction.CREDENTIAL_LINKED,
    *,
    occurred_at: datetime = NOW,
    device_integration_id: str = INTEGRATION,
    tenant_id: str = TENANT,
    device_id: str = DEVICE,
) -> ProviderAuditEvent:
    return ProviderAuditEvent(
        event_id=event_id(number),
        action=action,
        actor=WORKER,
        tenant_id=tenant_id,
        device_id=device_id,
        device_integration_id=device_integration_id,
        outcome=ProviderAuditOutcome.SUCCEEDED,
        occurred_at=occurred_at,
        provider_evidence={"credential_id": credential_id(number)},
    )


def enroll_intent(
    target: DeviceIntegration,
    number: int = 1,
    *,
    key: int = 0,
    command_number: int | None = None,
    allowed: frozenset[DeviceIntegrationStatus] = ENROLLABLE,
) -> CredentialIntent:
    command = enroll_command(command_number or number, credential_number=number, key=key)
    return CredentialIntent(
        integration=target,
        allowed_integration_statuses=allowed,
        credential=credential(
            number,
            key,
            tenant_id=target.tenant_id,
            device_integration_id=target.device_integration_id,
        ),
        command=command_record(
            command.model_copy(
                update={
                    "tenant_id": target.tenant_id,
                    "device_integration_id": target.device_integration_id,
                }
            )
        ),
    )


def rotation_intent(
    target: DeviceIntegration,
    replaced: DeviceCredential,
    number: int,
    *,
    key: int,
    allowed: frozenset[DeviceIntegrationStatus] = ROTATABLE,
) -> CredentialIntent:
    command = rotate_command(number, credential_number=number, key=key)
    return CredentialIntent(
        integration=target,
        allowed_integration_statuses=allowed,
        credential=credential(number, key, replaces_credential_id=replaced.credential_id),
        command=command_record(command, replaces_credential_id=replaced.credential_id),
        replaced=replaced,
    )


def transition(
    target: DeviceIntegration,
    *changes: tuple[DeviceCredential, DeviceCredential],
    events: Sequence[ProviderAuditEvent] = (),
    guard: frozenset[DeviceIntegrationStatus] = frozenset(),
    integration_change: IntegrationChange | None = None,
    held: Sequence[DeviceCredential] = (),
    released_marker: str | None = None,
) -> CredentialTransition:
    return CredentialTransition(
        integration=target,
        changes=tuple(
            CredentialChange(current=current, updated=updated) for current, updated in changes
        ),
        events=tuple(events),
        integration_guard=guard,
        integration_change=integration_change,
        held=tuple(held),
        released_marker=released_marker,
    )


class ProvisioningKitSubject(Protocol):
    repository: Any

    async def seed_device_integration(self, integration: DeviceIntegration) -> None: ...

    def fail_next(self, operation: str, exc: BaseException) -> None: ...


async def _conflict(reason: ProvisioningConflictReason, call: Awaitable[Any]) -> None:
    with pytest.raises(ProvisioningConflict) as caught:
        await call
    assert caught.value.reason is reason
    assert isinstance(caught.value, ConflictError)


async def _issue(
    subject: ProvisioningKitSubject,
    target: DeviceIntegration,
    current: DeviceCredential,
    key: int,
    *,
    number: int,
    release: bool = False,
) -> DeviceCredential:
    updated = certified(current, key, S.ISSUED)
    await subject.repository.apply_credential_transition(
        transition(
            target,
            (current, updated),
            events=[audit_event(number)],
            guard=ISSUABLE,
            released_marker=current.credential_id if release else None,
        )
    )
    return updated


async def _enabled_credential(
    subject: ProvisioningKitSubject, number: int = 1, key: int = 0
) -> tuple[DeviceIntegration, DeviceCredential]:
    provisioning = integration()
    await subject.seed_device_integration(provisioning)
    intent = enroll_intent(provisioning, number, key=key)
    await subject.repository.record_credential_intent(intent)
    issued = await _issue(subject, provisioning, intent.credential, key, number=100 + number)
    enabled = moved(issued, S.ENABLED)
    change = moved_integration(provisioning, DI.ACTIVE)
    await subject.repository.apply_credential_transition(
        transition(
            provisioning,
            (issued, enabled),
            events=[audit_event(200 + number, ProviderAuditAction.CREDENTIAL_ACTIVATED)],
            integration_change=change,
            released_marker=enabled.credential_id,
        )
    )
    return change.updated, enabled


async def intent_records_the_credential_command_and_marker(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)

    await subject.repository.record_credential_intent(intent)

    repository = subject.repository
    assert await repository.get_device_integration(TENANT, INTEGRATION) == target
    assert (
        await repository.get_device_credential(INTEGRATION, credential_id(1)) == intent.credential
    )
    assert await repository.list_device_credentials(INTEGRATION) == [intent.credential]
    assert await repository.get_provisioning_command(INTEGRATION, command_id(1)) == intent.command
    assert await repository.get_provisioning_state(INTEGRATION) == ProvisioningState(
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        in_flight_credential_id=credential_id(1),
        live_credential_count=1,
        version=1,
    )


async def _assert_no_intent(subject: ProvisioningKitSubject, intent: CredentialIntent) -> None:
    repository = subject.repository
    target = intent.credential.device_integration_id
    assert await repository.get_device_credential(target, intent.credential.credential_id) is None
    assert await repository.get_provisioning_command(target, intent.command.command_id) is None


async def intent_requires_an_allowed_integration_status(subject: ProvisioningKitSubject) -> None:
    active = integration(status=DI.ACTIVE)
    await subject.seed_device_integration(active)
    intent = enroll_intent(active)

    await _conflict(Reason.INTEGRATION_STATUS, subject.repository.record_credential_intent(intent))

    await _assert_no_intent(subject, intent)
    assert await subject.repository.get_provisioning_state(INTEGRATION) is None


async def intent_requires_the_integration_row(subject: ProvisioningKitSubject) -> None:
    intent = enroll_intent(integration())

    await _conflict(Reason.INTEGRATION_STATUS, subject.repository.record_credential_intent(intent))
    await _assert_no_intent(subject, intent)


async def intent_rejects_a_reused_command_id(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    first = enroll_intent(target, 1, key=0)
    await subject.repository.record_credential_intent(first)
    second = enroll_intent(target, 2, key=1, command_number=1)

    await _conflict(Reason.COMMAND_REUSED, subject.repository.record_credential_intent(second))

    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(2)) is None
    assert await subject.repository.get_provisioning_command(INTEGRATION, command_id(1)) == (
        first.command
    )


async def intent_rejects_a_second_in_flight_credential(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    await subject.repository.record_credential_intent(enroll_intent(target, 1, key=0))
    second = enroll_intent(target, 2, key=1)

    await _conflict(Reason.ROTATION_IN_FLIGHT, subject.repository.record_credential_intent(second))

    await _assert_no_intent(subject, second)
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert (state.in_flight_credential_id, state.live_credential_count) == (credential_id(1), 1)


async def intent_enforces_the_live_credential_cap(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    blocked_enroll = enroll_intent(active, 2, key=1, allowed=ALL_INTEGRATION_STATUSES)

    await _conflict(
        Reason.LIVE_CREDENTIAL_CAP, subject.repository.record_credential_intent(blocked_enroll)
    )

    rotation = rotation_intent(active, enabled, 3, key=2)
    await subject.repository.record_credential_intent(rotation)
    await _issue(subject, active, rotation.credential, 2, number=300, release=True)
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert (state.in_flight_credential_id, state.live_credential_count) == (
        None,
        MAX_LIVE_CREDENTIALS,
    )
    over_cap = rotation_intent(active, enabled, 4, key=3)

    await _conflict(
        Reason.LIVE_CREDENTIAL_CAP, subject.repository.record_credential_intent(over_cap)
    )
    await _assert_no_intent(subject, over_cap)


async def intent_rejects_a_reused_public_key(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    first = enroll_intent(target, 1, key=0)
    await subject.repository.record_credential_intent(first)
    await subject.repository.apply_credential_transition(
        transition(
            target,
            (first.credential, moved(first.credential, S.FAILED)),
            events=[audit_event(1)],
            released_marker=first.credential.credential_id,
        )
    )
    reused = enroll_intent(target, 2, key=0)

    await _conflict(Reason.PUBLIC_KEY_REUSED, subject.repository.record_credential_intent(reused))
    await _assert_no_intent(subject, reused)

    foreign = other_integration()
    await subject.seed_device_integration(foreign)
    elsewhere = enroll_intent(foreign, 3, key=0)
    await _conflict(
        Reason.PUBLIC_KEY_REUSED, subject.repository.record_credential_intent(elsewhere)
    )
    await subject.repository.record_credential_intent(enroll_intent(target, 4, key=1))


async def rotation_intent_records_the_replacement(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    rotation = rotation_intent(active, enabled, 2, key=1)

    await subject.repository.record_credential_intent(rotation)

    stored = await subject.repository.get_device_credential(INTEGRATION, credential_id(2))
    assert stored == rotation.credential
    assert stored is not None and stored.replaces_credential_id == enabled.credential_id
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert (state.in_flight_credential_id, state.live_credential_count) == (credential_id(2), 2)
    assert await subject.repository.get_provisioning_command(INTEGRATION, command_id(2)) == (
        rotation.command
    )


async def rotation_intent_requires_the_replaced_credential_enabled(
    subject: ProvisioningKitSubject,
) -> None:
    active, enabled = await _enabled_credential(subject)
    stale = moved(enabled, S.ENABLED)
    rotation = rotation_intent(active, stale, 2, key=1)

    await _conflict(Reason.CREDENTIAL_STATUS, subject.repository.record_credential_intent(rotation))
    await _assert_no_intent(subject, rotation)


async def issue_writes_the_certificate_binding(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)

    issued = await _issue(subject, target, intent.credential, 0, number=1)

    repository = subject.repository
    assert await repository.get_device_credential(INTEGRATION, credential_id(1)) == issued
    assert await repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0)) == (
        CertificateBinding(
            provider_key=PROVIDER_KEY,
            certificate_fingerprint=fingerprint(0),
            tenant_id=TENANT,
            device_integration_id=INTEGRATION,
            credential_id=credential_id(1),
            status=S.ISSUED,
        )
    )
    assert await repository.get_certificate_binding(OTHER_PROVIDER_KEY, fingerprint(0)) is None
    page = await repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=10)
    assert page.events == (audit_event(1),)
    assert page.next_after_sk is None


async def issue_rejects_a_claimed_certificate(subject: ProvisioningKitSubject) -> None:
    target = integration()
    foreign = other_integration()
    await subject.seed_device_integration(target)
    await subject.seed_device_integration(foreign)
    mine = enroll_intent(target, 1, key=0)
    theirs = enroll_intent(foreign, 2, key=1)
    await subject.repository.record_credential_intent(mine)
    await subject.repository.record_credential_intent(theirs)
    await _issue(subject, target, mine.credential, 0, number=1)
    stolen = moved(
        theirs.credential,
        S.ISSUED,
        certificate_fingerprint=fingerprint(0),
        certificate_pem=certificate(0),
    )

    await _conflict(
        Reason.CERTIFICATE_CLAIMED,
        subject.repository.apply_credential_transition(
            transition(
                foreign,
                (theirs.credential, stolen),
                events=[
                    audit_event(
                        2,
                        device_integration_id=OTHER_INTEGRATION,
                        tenant_id=OTHER_TENANT,
                        device_id=OTHER_DEVICE,
                    )
                ],
                guard=ISSUABLE,
            )
        ),
    )

    assert await subject.repository.get_device_credential(OTHER_INTEGRATION, credential_id(2)) == (
        theirs.credential
    )
    binding = await subject.repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0))
    assert binding is not None and binding.device_integration_id == INTEGRATION
    page = await subject.repository.list_provider_audit_events(
        OTHER_INTEGRATION, after_sk=None, limit=10
    )
    assert page.events == ()


async def transition_rejects_a_stale_credential(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    issued = await _issue(subject, target, intent.credential, 0, number=1)

    await _conflict(
        Reason.CREDENTIAL_STATUS,
        subject.repository.apply_credential_transition(
            transition(
                target,
                (intent.credential, moved(intent.credential, S.FAILED)),
                events=[audit_event(2)],
            )
        ),
    )

    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(1)) == issued
    page = await subject.repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=10)
    assert [event.event_id for event in page.events] == [event_id(1)]


async def transition_honours_the_integration_guard(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    await subject.seed_device_integration(integration(status=DI.ERROR, version=2))

    await _conflict(
        Reason.INTEGRATION_STATUS,
        subject.repository.apply_credential_transition(
            transition(
                target,
                (intent.credential, certified(intent.credential, 0, S.ISSUED)),
                events=[audit_event(1)],
                guard=frozenset({DI.PROVISIONING}),
            )
        ),
    )

    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(1)) == (
        intent.credential
    )
    assert await subject.repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0)) is None


async def transition_moves_the_integration_and_releases_the_marker(
    subject: ProvisioningKitSubject,
) -> None:
    active, enabled = await _enabled_credential(subject)

    repository = subject.repository
    assert await repository.get_device_integration(TENANT, INTEGRATION) == active
    assert active.status is DI.ACTIVE and active.version == 2
    assert await repository.get_device_credential(INTEGRATION, credential_id(1)) == enabled
    binding = await repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0))
    assert binding is not None and binding.status is S.ENABLED
    state = await repository.get_provisioning_state(INTEGRATION)
    assert state == ProvisioningState(
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        in_flight_credential_id=None,
        live_credential_count=1,
        version=2,
    )


async def transition_rejects_a_stale_integration(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    issued = await _issue(subject, target, intent.credential, 0, number=1)
    await subject.seed_device_integration(integration(version=5))

    await _conflict(
        Reason.INTEGRATION_STATUS,
        subject.repository.apply_credential_transition(
            transition(
                target,
                (issued, moved(issued, S.ENABLED)),
                events=[audit_event(2)],
                integration_change=moved_integration(target, DI.ACTIVE),
                released_marker=issued.credential_id,
            )
        ),
    )

    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(1)) == issued
    assert await subject.repository.get_device_integration(TENANT, INTEGRATION) == integration(
        version=5
    )
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None and state.in_flight_credential_id == credential_id(1)


async def transition_counts_live_credentials(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    revoked = moved(enabled, S.REVOKED)

    await subject.repository.apply_credential_transition(
        transition(
            active,
            (enabled, revoked),
            events=[audit_event(9, ProviderAuditAction.CREDENTIAL_REVOKED)],
            integration_change=moved_integration(active, DI.ERROR),
        )
    )

    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert (state.live_credential_count, state.version) == (0, 3)
    binding = await subject.repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0))
    assert binding is not None and binding.status is S.REVOKED
    errored = await subject.repository.get_device_integration(TENANT, INTEGRATION)
    assert errored is not None and (errored.status, errored.version) == (DI.ERROR, 3)


async def transition_checks_held_credentials(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    rotation = rotation_intent(active, enabled, 2, key=1)
    await subject.repository.record_credential_intent(rotation)

    await _conflict(
        Reason.CREDENTIAL_STATUS,
        subject.repository.apply_credential_transition(
            transition(
                active,
                (rotation.credential, moved(rotation.credential, S.REVOKED)),
                events=[audit_event(9)],
                held=[moved(enabled, S.ENABLED)],
                released_marker=rotation.credential.credential_id,
            )
        ),
    )
    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(2)) == (
        rotation.credential
    )

    await subject.repository.apply_credential_transition(
        transition(
            active,
            (rotation.credential, moved(rotation.credential, S.REVOKED)),
            events=[audit_event(10)],
            held=[enabled],
            released_marker=rotation.credential.credential_id,
        )
    )
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert (state.in_flight_credential_id, state.live_credential_count) == (None, 1)


async def transition_rejects_a_foreign_marker_release(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    rotation = rotation_intent(active, enabled, 2, key=1)
    await subject.repository.record_credential_intent(rotation)

    await _conflict(
        Reason.CREDENTIAL_STATUS,
        subject.repository.apply_credential_transition(
            transition(
                active,
                (enabled, moved(enabled, S.REVOKED)),
                events=[audit_event(1, ProviderAuditAction.CREDENTIAL_REVOKED)],
                released_marker=enabled.credential_id,
            )
        ),
    )
    assert await subject.repository.get_device_credential(INTEGRATION, enabled.credential_id) == (
        enabled
    )
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None
    assert state.in_flight_credential_id == rotation.credential.credential_id


async def transition_rejects_a_duplicate_audit_event(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    issued = await _issue(subject, target, intent.credential, 0, number=1)

    await _conflict(
        Reason.AUDIT_EVENT_REUSED,
        subject.repository.apply_credential_transition(
            transition(target, (issued, moved(issued, S.REVOKED)), events=[audit_event(1)])
        ),
    )

    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(1)) == issued
    page = await subject.repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=10)
    assert page.events == (audit_event(1),)


async def decommission_commits_the_fence(subject: ProvisioningKitSubject) -> None:
    active, enabled = await _enabled_credential(subject)
    rotation = rotation_intent(active, enabled, 2, key=1)
    await subject.repository.record_credential_intent(rotation)
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    change = moved_integration(active, DI.DECOMMISSIONED)
    record = command_record(decommission_command())
    event = audit_event(50, ProviderAuditAction.DEVICE_DECOMMISSIONED)

    await subject.repository.commit_decommission(
        DecommissionCommit(
            integration_change=change,
            state=state,
            fenced=(enabled, rotation.credential),
            command=record,
            event=event,
        )
    )

    repository = subject.repository
    assert await repository.get_device_integration(TENANT, INTEGRATION) == change.updated
    assert await repository.get_provisioning_command(INTEGRATION, record.command_id) == record
    fenced = await repository.get_provisioning_state(INTEGRATION)
    assert fenced == ProvisioningState(
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        in_flight_credential_id=credential_id(2),
        live_credential_count=2,
        fenced_at=NOW,
        fenced_credential_ids=(credential_id(1), credential_id(2)),
        version=4,
    )
    assert await repository.get_device_credential(INTEGRATION, credential_id(1)) == enabled
    page = await repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=10)
    assert event in page.events


async def decommission_fences_later_transitions(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    change = moved_integration(target, DI.DECOMMISSIONED)
    await subject.repository.commit_decommission(
        DecommissionCommit(
            integration_change=change,
            state=state,
            fenced=(intent.credential,),
            command=command_record(decommission_command()),
            event=audit_event(50, ProviderAuditAction.DEVICE_DECOMMISSIONED),
        )
    )

    await _conflict(
        Reason.FENCED,
        subject.repository.apply_credential_transition(
            transition(
                change.updated,
                (intent.credential, certified(intent.credential, 0, S.ISSUED)),
                events=[audit_event(1)],
                guard=ALL_INTEGRATION_STATUSES,
            )
        ),
    )
    await _conflict(
        Reason.FENCED,
        subject.repository.record_credential_intent(
            enroll_intent(change.updated, 2, key=1, allowed=ALL_INTEGRATION_STATUSES)
        ),
    )
    await _conflict(
        Reason.FENCED,
        subject.repository.commit_decommission(
            DecommissionCommit(
                integration_change=moved_integration(change.updated, DI.DECOMMISSIONED),
                state=await subject.repository.get_provisioning_state(INTEGRATION),
                fenced=(),
                command=command_record(decommission_command(10)),
                event=audit_event(51, ProviderAuditAction.DEVICE_DECOMMISSIONED),
            )
        ),
    )

    revoked = moved(intent.credential, S.REVOKED)
    await subject.repository.apply_credential_transition(
        transition(
            change.updated,
            (intent.credential, revoked),
            events=[audit_event(2, ProviderAuditAction.CREDENTIAL_REVOKED)],
            released_marker=intent.credential.credential_id,
        )
    )
    assert await subject.repository.get_device_credential(INTEGRATION, credential_id(1)) == revoked


async def decommission_without_credentials_creates_the_fence(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration(status=DI.ERROR)
    await subject.seed_device_integration(target)
    change = moved_integration(target, DI.DECOMMISSIONED)

    await subject.repository.commit_decommission(
        DecommissionCommit(
            integration_change=change,
            state=None,
            fenced=(),
            command=command_record(decommission_command()),
            event=audit_event(50, ProviderAuditAction.DEVICE_DECOMMISSIONED),
        )
    )

    assert await subject.repository.get_provisioning_state(INTEGRATION) == ProvisioningState(
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        live_credential_count=0,
        fenced_at=NOW,
        version=1,
    )


async def decommission_rejects_a_stale_integration(subject: ProvisioningKitSubject) -> None:
    target = integration(status=DI.ACTIVE)
    await subject.seed_device_integration(target)
    await subject.seed_device_integration(integration(status=DI.ACTIVE, version=2))
    record = command_record(decommission_command())

    await _conflict(
        Reason.INTEGRATION_VERSION,
        subject.repository.commit_decommission(
            DecommissionCommit(
                integration_change=moved_integration(target, DI.DECOMMISSIONED),
                state=None,
                fenced=(),
                command=record,
                event=audit_event(50, ProviderAuditAction.DEVICE_DECOMMISSIONED),
            )
        ),
    )

    assert await subject.repository.get_provisioning_command(INTEGRATION, record.command_id) is None
    assert await subject.repository.get_provisioning_state(INTEGRATION) is None
    current = await subject.repository.get_device_integration(TENANT, INTEGRATION)
    assert current is not None and current.status is DI.ACTIVE


async def decommission_rejects_a_stale_live_set(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    absent = await subject.repository.get_provisioning_state(INTEGRATION)
    await subject.repository.record_credential_intent(enroll_intent(target))

    await _conflict(
        Reason.CREDENTIAL_STATUS,
        subject.repository.commit_decommission(
            DecommissionCommit(
                integration_change=moved_integration(target, DI.DECOMMISSIONED),
                state=absent,
                fenced=(),
                command=command_record(decommission_command()),
                event=audit_event(50, ProviderAuditAction.DEVICE_DECOMMISSIONED),
            )
        ),
    )

    current = await subject.repository.get_device_integration(TENANT, INTEGRATION)
    assert current == target
    state = await subject.repository.get_provisioning_state(INTEGRATION)
    assert state is not None and state.fenced_at is None


async def commands_settle_once(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    repository = subject.repository
    later = NOW + timedelta(minutes=1)

    settled = await repository.settle_provisioning_command(
        INTEGRATION, command_id(1), ProvisioningCommandStatus.SUCCEEDED, at=later
    )

    assert settled == ProvisioningCommandRecord.model_validate(
        {
            **intent.command.model_dump(),
            "status": ProvisioningCommandStatus.SUCCEEDED,
            "updated_at": later,
            "version": 2,
        }
    )
    assert await repository.get_provisioning_command(INTEGRATION, command_id(1)) == settled
    again = await repository.settle_provisioning_command(
        INTEGRATION, command_id(1), ProvisioningCommandStatus.SUCCEEDED, at=later
    )
    assert again == settled
    with pytest.raises(ConflictError):
        await repository.settle_provisioning_command(
            INTEGRATION, command_id(1), ProvisioningCommandStatus.FAILED, at=later
        )
    with pytest.raises(NotFoundError):
        await repository.settle_provisioning_command(
            INTEGRATION, command_id(2), ProvisioningCommandStatus.FAILED, at=later
        )
    assert settled.command() == intent.command.command()


async def audit_pages_by_sort_key(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    events = [
        audit_event(number, occurred_at=NOW + timedelta(seconds=5 - number)) for number in range(5)
    ]
    await subject.repository.apply_credential_transition(
        transition(target, (intent.credential, moved(intent.credential, S.FAILED)), events=events)
    )
    foreign = other_integration()
    await subject.seed_device_integration(foreign)
    other = enroll_intent(foreign, 2, key=1)
    await subject.repository.record_credential_intent(other)
    await subject.repository.apply_credential_transition(
        transition(
            foreign,
            (other.credential, moved(other.credential, S.FAILED)),
            events=[
                audit_event(
                    9,
                    device_integration_id=OTHER_INTEGRATION,
                    tenant_id=OTHER_TENANT,
                    device_id=OTHER_DEVICE,
                )
            ],
        )
    )
    expected = sorted(events, key=provider_audit_sort_key)

    first = await subject.repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=2)
    second = await subject.repository.list_provider_audit_events(
        INTEGRATION, after_sk=first.next_after_sk, limit=2
    )
    third = await subject.repository.list_provider_audit_events(
        INTEGRATION, after_sk=second.next_after_sk, limit=2
    )

    assert first.events == tuple(expected[:2])
    assert first.next_after_sk == provider_audit_sort_key(expected[1])
    assert second.events == tuple(expected[2:4])
    assert third.events == tuple(expected[4:])
    assert third.next_after_sk is None
    with pytest.raises(ValueError):
        await subject.repository.list_provider_audit_events(INTEGRATION, after_sk=None, limit=0)


async def reads_are_scoped(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)
    await _issue(subject, target, intent.credential, 0, number=1)
    repository = subject.repository

    assert await repository.get_device_integration(OTHER_TENANT, INTEGRATION) is None
    assert await repository.get_device_integration(TENANT, OTHER_INTEGRATION) is None
    assert await repository.get_device_credential(OTHER_INTEGRATION, credential_id(1)) is None
    assert await repository.list_device_credentials(OTHER_INTEGRATION) == []
    assert await repository.get_provisioning_command(OTHER_INTEGRATION, command_id(1)) is None
    assert await repository.get_provisioning_state(OTHER_INTEGRATION) is None
    assert await repository.get_certificate_binding(PROVIDER_KEY, fingerprint(1)) is None
    page = await repository.list_provider_audit_events(OTHER_INTEGRATION, after_sk=None, limit=10)
    assert page.events == ()


async def _seed_requested(subject: Any) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    await subject.repository.record_credential_intent(enroll_intent(target))


def _fault_scenario(
    operation: str, invoke: Callable[[Any], Awaitable[Any]]
) -> Callable[[Any], Awaitable[None]]:
    async def scenario(subject: Any) -> None:
        await _seed_requested(subject)
        for error in store_errors():
            subject.fail_next(operation, error)
            with pytest.raises(type(error)) as caught:
                await invoke(subject)
            assert caught.value is error
        await invoke(subject)

    scenario.__name__ = f"{operation}_propagates_store_failures"
    return scenario


FAULT_SCENARIOS = (
    _fault_scenario(
        "get_device_integration",
        lambda subject: subject.repository.get_device_integration(TENANT, INTEGRATION),
    ),
    _fault_scenario(
        "get_device_credential",
        lambda subject: subject.repository.get_device_credential(INTEGRATION, credential_id(1)),
    ),
    _fault_scenario(
        "get_provisioning_state",
        lambda subject: subject.repository.get_provisioning_state(INTEGRATION),
    ),
    _fault_scenario(
        "get_certificate_binding",
        lambda subject: subject.repository.get_certificate_binding(PROVIDER_KEY, fingerprint(0)),
    ),
    _fault_scenario(
        "get_provisioning_command",
        lambda subject: subject.repository.get_provisioning_command(INTEGRATION, command_id(1)),
    ),
)


def details_change(current: DeviceIntegration, details: dict[str, str]) -> IntegrationDetailsChange:
    updated = DeviceIntegration.model_validate(
        {
            **current.model_dump(),
            "provider_details": details,
            "updated_at": NOW,
            "version": current.version + 1,
        }
    )
    return IntegrationDetailsChange(current=current, updated=updated)


async def integration_details_are_recorded_in_step_with_the_lookup(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    change = details_change(target, {"identity_name": "device-a"})

    await subject.repository.record_integration_details(change)

    repository = subject.repository
    assert await repository.get_device_integration(TENANT, INTEGRATION) == change.updated
    intent = enroll_intent(change.updated)
    await repository.record_credential_intent(intent)
    issued = await _issue(subject, change.updated, intent.credential, 0, number=101)
    enabled = moved(issued, S.ENABLED)
    activation = moved_integration(change.updated, DI.ACTIVE)
    await repository.apply_credential_transition(
        transition(
            change.updated,
            (issued, enabled),
            events=[audit_event(201, ProviderAuditAction.CREDENTIAL_ACTIVATED)],
            integration_change=activation,
            released_marker=enabled.credential_id,
        )
    )
    stored = await repository.get_device_integration(TENANT, INTEGRATION)
    assert stored == activation.updated
    assert stored.provider_details == {"identity_name": "device-a"}


async def integration_details_reject_a_stale_version(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    await subject.repository.record_integration_details(
        details_change(target, {"identity_name": "first"})
    )

    await _conflict(
        Reason.INTEGRATION_VERSION,
        subject.repository.record_integration_details(
            details_change(target, {"identity_name": "second"})
        ),
    )

    stored = await subject.repository.get_device_integration(TENANT, INTEGRATION)
    assert stored is not None
    assert stored.provider_details == {"identity_name": "first"}
    assert stored.version == 2


async def integration_details_require_the_integration_row(
    subject: ProvisioningKitSubject,
) -> None:
    await _conflict(
        Reason.INTEGRATION_VERSION,
        subject.repository.record_integration_details(
            details_change(integration(), {"identity_name": "missing"})
        ),
    )

    assert await subject.repository.get_device_integration(TENANT, INTEGRATION) is None


async def integration_details_reject_a_status_moved_underneath(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration(status=DI.ERROR)
    await subject.seed_device_integration(target)
    stale = integration(status=DI.PROVISIONING)

    await _conflict(
        Reason.INTEGRATION_VERSION,
        subject.repository.record_integration_details(
            details_change(stale, {"identity_name": "device-a"})
        ),
    )

    assert await subject.repository.get_device_integration(TENANT, INTEGRATION) == target


INTEGRATION_DETAILS_SCENARIOS = (
    integration_details_are_recorded_in_step_with_the_lookup,
    integration_details_reject_a_stale_version,
    integration_details_require_the_integration_row,
    integration_details_reject_a_status_moved_underneath,
)


def reconcile_cursor(
    device_integration_id: str, version: int, *, provider_key: str = PROVIDER_KEY
) -> ReconcileCursor:
    return ReconcileCursor(
        provider_key=provider_key, device_integration_id=device_integration_id, version=version
    )


async def reconcile_cursor_starts_empty_and_advances(subject: ProvisioningKitSubject) -> None:
    repository = subject.repository
    assert await repository.get_reconcile_cursor(PROVIDER_KEY) is None

    first = reconcile_cursor(INTEGRATION, 1)
    await repository.advance_reconcile_cursor(first)
    assert await repository.get_reconcile_cursor(PROVIDER_KEY) == first

    second = reconcile_cursor(OTHER_INTEGRATION, 2)
    await repository.advance_reconcile_cursor(second)
    assert await repository.get_reconcile_cursor(PROVIDER_KEY) == second


async def reconcile_cursor_rejects_a_stale_or_skipped_version(
    subject: ProvisioningKitSubject,
) -> None:
    repository = subject.repository
    first = reconcile_cursor(INTEGRATION, 1)
    await repository.advance_reconcile_cursor(first)

    for moved in (reconcile_cursor(OTHER_INTEGRATION, 1), reconcile_cursor(OTHER_INTEGRATION, 3)):
        with pytest.raises(ConflictError):
            await repository.advance_reconcile_cursor(moved)

    assert await repository.get_reconcile_cursor(PROVIDER_KEY) == first


async def reconcile_cursor_needs_its_predecessor(subject: ProvisioningKitSubject) -> None:
    with pytest.raises(ConflictError):
        await subject.repository.advance_reconcile_cursor(reconcile_cursor(INTEGRATION, 2))

    assert await subject.repository.get_reconcile_cursor(PROVIDER_KEY) is None


async def reconcile_cursors_are_scoped_by_provider(subject: ProvisioningKitSubject) -> None:
    repository = subject.repository
    mine = reconcile_cursor(INTEGRATION, 1)
    theirs = reconcile_cursor(OTHER_INTEGRATION, 1, provider_key="https_direct")

    await repository.advance_reconcile_cursor(mine)
    await repository.advance_reconcile_cursor(theirs)

    assert await repository.get_reconcile_cursor(PROVIDER_KEY) == mine
    assert await repository.get_reconcile_cursor("https_direct") == theirs


RECONCILE_CURSOR_SCENARIOS = (
    reconcile_cursor_starts_empty_and_advances,
    reconcile_cursor_rejects_a_stale_or_skipped_version,
    reconcile_cursor_needs_its_predecessor,
    reconcile_cursors_are_scoped_by_provider,
)


def pending(target: DeviceIntegration, number: int = 1) -> PendingProvisioning:
    return PendingProvisioning(
        provider_key=target.provider_key,
        device_integration_id=target.device_integration_id,
        credential_id=credential_id(number),
        requested_at=NOW,
    )


async def _pending(subject: ProvisioningKitSubject, provider_key: str = PROVIDER_KEY) -> Any:
    return await subject.repository.list_pending_provisioning(provider_key)


async def pending_provisioning_is_recorded_with_the_intent(subject: ProvisioningKitSubject) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    assert await _pending(subject) == ()

    await subject.repository.record_credential_intent(enroll_intent(target))

    assert await _pending(subject) == (pending(target),)


async def pending_provisioning_outlives_an_issue_that_keeps_the_marker(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)

    await _issue(subject, target, intent.credential, 0, number=100)

    assert await _pending(subject) == (pending(target),)


async def pending_provisioning_ends_when_activation_releases_the_marker(
    subject: ProvisioningKitSubject,
) -> None:
    await _enabled_credential(subject)

    assert await _pending(subject) == ()


async def pending_provisioning_ends_when_the_credential_fails(
    subject: ProvisioningKitSubject,
) -> None:
    target = integration()
    await subject.seed_device_integration(target)
    intent = enroll_intent(target)
    await subject.repository.record_credential_intent(intent)

    await subject.repository.apply_credential_transition(
        transition(
            target,
            (intent.credential, moved(intent.credential, S.FAILED)),
            events=[audit_event(1)],
            released_marker=intent.credential.credential_id,
        )
    )

    assert await _pending(subject) == ()
    await subject.repository.record_credential_intent(enroll_intent(target, 2, key=1))
    assert await _pending(subject) == (pending(target, 2),)


async def pending_provisioning_is_absent_when_the_intent_is_refused(
    subject: ProvisioningKitSubject,
) -> None:
    active = integration(status=DI.ACTIVE)
    await subject.seed_device_integration(active)

    await _conflict(
        Reason.INTEGRATION_STATUS,
        subject.repository.record_credential_intent(enroll_intent(active)),
    )

    assert await _pending(subject) == ()


async def pending_provisioning_is_scoped_by_provider(subject: ProvisioningKitSubject) -> None:
    mine = integration()
    theirs = other_integration(provider_key=OTHER_PROVIDER_KEY)
    await subject.seed_device_integration(mine)
    await subject.seed_device_integration(theirs)

    await subject.repository.record_credential_intent(enroll_intent(mine, 1, key=0))
    await subject.repository.record_credential_intent(enroll_intent(theirs, 2, key=1))

    assert await _pending(subject) == (pending(mine, 1),)
    assert await _pending(subject, OTHER_PROVIDER_KEY) == (pending(theirs, 2),)


PENDING_PROVISIONING_SCENARIOS = (
    pending_provisioning_is_recorded_with_the_intent,
    pending_provisioning_outlives_an_issue_that_keeps_the_marker,
    pending_provisioning_ends_when_activation_releases_the_marker,
    pending_provisioning_ends_when_the_credential_fails,
    pending_provisioning_is_absent_when_the_intent_is_refused,
    pending_provisioning_is_scoped_by_provider,
)


DEVICE_PROVISIONING_CONTRACT: tuple[Callable[[Any], Awaitable[None]], ...] = (
    intent_records_the_credential_command_and_marker,
    intent_requires_an_allowed_integration_status,
    intent_requires_the_integration_row,
    intent_rejects_a_reused_command_id,
    intent_rejects_a_second_in_flight_credential,
    intent_enforces_the_live_credential_cap,
    intent_rejects_a_reused_public_key,
    rotation_intent_records_the_replacement,
    rotation_intent_requires_the_replaced_credential_enabled,
    issue_writes_the_certificate_binding,
    issue_rejects_a_claimed_certificate,
    transition_rejects_a_stale_credential,
    transition_honours_the_integration_guard,
    transition_moves_the_integration_and_releases_the_marker,
    transition_rejects_a_stale_integration,
    transition_counts_live_credentials,
    transition_checks_held_credentials,
    transition_rejects_a_foreign_marker_release,
    transition_rejects_a_duplicate_audit_event,
    decommission_commits_the_fence,
    decommission_fences_later_transitions,
    decommission_without_credentials_creates_the_fence,
    decommission_rejects_a_stale_integration,
    decommission_rejects_a_stale_live_set,
    commands_settle_once,
    audit_pages_by_sort_key,
    reads_are_scoped,
    *FAULT_SCENARIOS,
    *INTEGRATION_DETAILS_SCENARIOS,
    *RECONCILE_CURSOR_SCENARIOS,
    *PENDING_PROVISIONING_SCENARIOS,
)

__all__ = ["DEVICE_PROVISIONING_CONTRACT", "kit_ids"]
