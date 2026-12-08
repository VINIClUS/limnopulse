import itertools
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.core.errors import ConflictError, NotFoundError
from limnopulse_core.domain.device_credentials import (
    CERTIFIED_CREDENTIAL_STATUSES,
    LIVE_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
    CredentialStatus,
    DeviceCredential,
)
from limnopulse_core.domain.integrations import DeviceIntegration, DeviceIntegrationStatus
from limnopulse_core.domain.provider_audit import (
    ProviderAuditAction,
    ProviderAuditActorKind,
    ProviderAuditOutcome,
)
from limnopulse_core.domain.provisioning import (
    ConnectionEvent,
    DecommissionCommand,
    EnrollCommand,
    ProvisioningCommandKind,
    RotateCommand,
)
from limnopulse_core.repositories.device_credentials import (
    MAX_LIVE_CREDENTIALS,
    CertificateBinding,
    ProvisioningConflict,
    ProvisioningConflictReason,
    ProvisioningState,
)
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandStatus
from limnopulse_core.services.device_provisioning import (
    CredentialTransitionResult,
    DeviceProvisioningService,
    IssuedCertificate,
    TransitionOutcome,
)
from tests.formal.test_tla_conformance_credentials import CREDENTIAL_SPEC, pair_set
from tests.support import device_provisioning_contract_kits as kits
from tests.support.device_provisioning_fakes import FakeProvisioningStore

pytestmark = pytest.mark.asyncio

S = CredentialStatus
DI = DeviceIntegrationStatus
Reason = ProvisioningConflictReason
Outcome = TransitionOutcome
NAMING = AwsIotThingNaming("cloud")
SPEC = pair_set(CREDENTIAL_SPEC, "CredentialTransitions")
INTEGRATION_SPEC = pair_set(CREDENTIAL_SPEC, "IntegrationTransitions")
TENANT = kits.TENANT
INTEGRATION = kits.INTEGRATION
NOW = kits.NOW


def event_ids() -> Callable[[], str]:
    counter = itertools.count(1)
    return lambda: f"audit_{next(counter):032x}"


def service_over(store: FakeProvisioningStore) -> DeviceProvisioningService:
    return DeviceProvisioningService(store, clock=lambda: NOW, event_id_factory=event_ids())


def made() -> tuple[FakeProvisioningStore, DeviceProvisioningService]:
    store = FakeProvisioningStore()
    return store, service_over(store)


def stored_credential(
    number: int, key: int, status: CredentialStatus, *, certified: bool | None = None, **extra: Any
) -> DeviceCredential:
    with_certificate = status in CERTIFIED_CREDENTIAL_STATUSES if certified is None else certified
    certificate = (
        {"certificate_fingerprint": kits.fingerprint(key), "certificate_pem": kits.certificate(key)}
        if with_certificate
        else {}
    )
    return kits.credential(number, key, status=status, **certificate, **extra)


def seed(
    store: FakeProvisioningStore,
    *credentials: DeviceCredential,
    status: DeviceIntegrationStatus = DI.ACTIVE,
    in_flight: str | None = None,
) -> DeviceIntegration:
    target = kits.integration(status=status)
    store.integrations[(TENANT, INTEGRATION)] = target
    for stored in credentials:
        store.credentials[(INTEGRATION, stored.credential_id)] = stored
        store.public_keys[stored.public_key_sha256] = (INTEGRATION, stored.credential_id)
        if stored.certificate_fingerprint is not None:
            store.bindings[(kits.PROVIDER_KEY, stored.certificate_fingerprint)] = (
                CertificateBinding(
                    provider_key=kits.PROVIDER_KEY,
                    certificate_fingerprint=stored.certificate_fingerprint,
                    tenant_id=TENANT,
                    device_integration_id=INTEGRATION,
                    credential_id=stored.credential_id,
                    status=stored.status,
                )
            )
    store.states[INTEGRATION] = ProvisioningState(
        tenant_id=TENANT,
        device_integration_id=INTEGRATION,
        in_flight_credential_id=in_flight,
        live_credential_count=sum(item.status in LIVE_CREDENTIAL_STATUSES for item in credentials),
        version=1,
    )
    return target


def connected(
    key: int, *, client: str | None = None, principal: str | None = None, kind: str = "connected"
) -> ConnectionEvent:
    return ConnectionEvent.model_validate(
        {
            "schema": "connection-event@1",
            "client_id": client or NAMING.identity_name(INTEGRATION),
            "principal_id": principal or kits.fingerprint(key),
            "event_type": kind,
            "occurred_at_ms": 1_796_644_800_000,
            "session_id": "session-1",
        }
    )


def issued_certificate(key: int) -> IssuedCertificate:
    return IssuedCertificate(
        certificate_fingerprint=kits.fingerprint(key),
        certificate_pem=kits.certificate(key),
        provider_details={"certificate_reference": f"certificate-{key}"},
    )


def status_of(store: FakeProvisioningStore, number: int) -> CredentialStatus:
    return store.credentials[(INTEGRATION, kits.credential_id(number))].status


def audit_actions(store: FakeProvisioningStore) -> list[tuple[str, str]]:
    return [
        (event.action.value, event.outcome.value)
        for _, event in sorted(store.audit.get(INTEGRATION, {}).items())
    ]


async def drive(
    store: FakeProvisioningStore,
    service: DeviceProvisioningService,
    current: CredentialStatus,
    target: CredentialStatus,
) -> tuple[CredentialTransitionResult, CredentialStatus]:
    pending = current in PENDING_CREDENTIAL_STATUSES
    certified = current is not S.REQUESTED
    if target is S.DISABLED:
        old = stored_credential(1, 0, current, certified=certified)
        new = stored_credential(2, 1, S.ISSUED, replaces_credential_id=old.credential_id)
        seed(store, old, new, in_flight=new.credential_id)
        result = await service.activate_on_connection(connected(1), NAMING, actor=kits.WORKER)
        assert result.outcome is Outcome.APPLIED
        return result, status_of(store, 1)
    subject = stored_credential(1, 0, current, certified=certified)
    seed(store, subject, in_flight=subject.credential_id if pending else None)
    if target is S.ISSUED:
        result = await service.record_issued(
            INTEGRATION, subject.credential_id, issued_certificate(0), actor=kits.WORKER
        )
    elif target is S.ENABLED:
        result = await service.activate_on_connection(connected(0), NAMING, actor=kits.WORKER)
    elif target is S.REVOKED:
        result = await service.revoke_credential(
            INTEGRATION, subject.credential_id, actor=kits.WORKER
        )
    else:
        result = await service.fail_credential(
            INTEGRATION, subject.credential_id, actor=kits.WORKER
        )
    return result, status_of(store, 1)


@pytest.mark.parametrize(
    ("current", "target"),
    list(itertools.product(CredentialStatus, repeat=2)),
    ids=lambda status: status.value,
)
async def test_every_credential_pair_follows_the_tla_relation(
    current: CredentialStatus, target: CredentialStatus
) -> None:
    allowed = (current.value, target.value) in SPEC
    if target is S.REQUESTED:
        assert not allowed
        return
    store, service = made()

    result, after = await drive(store, service, current, target)

    if target is S.DISABLED:
        assert after is (target if allowed else current)
        assert (result.retired is not None) is allowed
        return
    if current is target:
        assert result.outcome is Outcome.UNCHANGED
        assert after is current
    elif allowed:
        assert result.outcome is Outcome.APPLIED
        assert after is target
        assert result.credential is not None and result.credential.status is target
    else:
        assert result.outcome is not Outcome.APPLIED
        assert after is current


async def test_enrollment_records_the_intent_and_replays_by_command_id() -> None:
    store, service = made()
    seed_integration = kits.integration()
    store.integrations[(TENANT, INTEGRATION)] = seed_integration
    command = kits.enroll_command()

    record = await service.record_enrollment(command)

    assert record.command() == command
    assert (record.kind, record.status, record.credential_id) == (
        ProvisioningCommandKind.ENROLL,
        ProvisioningCommandStatus.ACCEPTED,
        kits.credential_id(1),
    )
    stored = store.credentials[(INTEGRATION, kits.credential_id(1))]
    assert stored.status is S.REQUESTED
    assert stored.public_key_sha256 == kits.public_key(0)
    assert store.states[INTEGRATION].in_flight_credential_id == kits.credential_id(1)
    writes = store.writes
    retried = command.model_copy(
        update={"credential_id": kits.credential_id(5), "requested_at": NOW + timedelta(seconds=3)}
    )
    assert await service.record_enrollment(retried) == record
    assert store.writes == writes
    assert audit_actions(store) == []


async def test_a_reused_command_id_with_another_body_is_a_conflict() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    await service.record_enrollment(kits.enroll_command(key=0))

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_enrollment(kits.enroll_command(credential_number=2, key=1))

    assert caught.value.reason is Reason.COMMAND_REUSED


async def test_a_concurrent_identical_intent_replays_the_winner() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    command = kits.enroll_command()
    winner = await service_over(store).record_enrollment(command)
    store.commands.pop((INTEGRATION, command.command_id))
    original = store.get_provisioning_command

    async def first_read_misses(device_integration_id: str, command_id: str) -> Any:
        store.get_provisioning_command = original
        store.commands[(INTEGRATION, command.command_id)] = winner
        return None

    store.get_provisioning_command = first_read_misses

    assert await service.record_enrollment(command) == winner


async def test_enrollment_requires_the_tenants_integration() -> None:
    store, service = made()
    store.integrations[(kits.OTHER_TENANT, INTEGRATION)] = kits.integration(
        tenant_id=kits.OTHER_TENANT
    )

    with pytest.raises(NotFoundError):
        await service.record_enrollment(kits.enroll_command())
    assert store.credentials == {}


@pytest.mark.parametrize("status", list(DeviceIntegrationStatus), ids=lambda status: status.value)
async def test_enrollment_follows_the_enroll_guard(status: DeviceIntegrationStatus) -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration(status=status)

    if status in {DI.PROVISIONING, DI.ERROR}:
        await service.record_enrollment(kits.enroll_command())
        assert status_of(store, 1) is S.REQUESTED
    else:
        with pytest.raises(ProvisioningConflict) as caught:
            await service.record_enrollment(kits.enroll_command())
        assert caught.value.reason is Reason.INTEGRATION_STATUS


async def test_a_second_concurrent_intent_is_a_conflict() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    seed(store, enabled)
    await service.record_rotation(
        kits.rotate_command(2, credential_number=2, key=1),
        replaces_credential_id=enabled.credential_id,
    )

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_rotation(
            kits.rotate_command(3, credential_number=3, key=2),
            replaces_credential_id=enabled.credential_id,
        )

    assert caught.value.reason is Reason.ROTATION_IN_FLIGHT
    assert (INTEGRATION, kits.credential_id(3)) not in store.credentials


async def test_a_reused_public_key_is_a_conflict() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    seed(store, enabled)

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_rotation(
            kits.rotate_command(2, credential_number=2, key=0),
            replaces_credential_id=enabled.credential_id,
        )

    assert caught.value.reason is Reason.PUBLIC_KEY_REUSED


async def test_rotation_requires_an_enabled_credential_of_the_tenant() -> None:
    store, service = made()
    disabled = stored_credential(1, 0, S.DISABLED)
    seed(store, disabled)
    foreign = stored_credential(4, 3, S.ENABLED, tenant_id=kits.OTHER_TENANT)
    store.credentials[(INTEGRATION, foreign.credential_id)] = foreign

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_rotation(
            kits.rotate_command(2, credential_number=2, key=1),
            replaces_credential_id=disabled.credential_id,
        )
    assert caught.value.reason is Reason.CREDENTIAL_STATUS
    for missing in (kits.credential_id(9), foreign.credential_id):
        with pytest.raises(NotFoundError):
            await service.record_rotation(
                kits.rotate_command(3, credential_number=3, key=2),
                replaces_credential_id=missing,
            )


async def test_rotation_requires_an_active_integration() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    seed(store, enabled, status=DI.ERROR)

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_rotation(
            kits.rotate_command(2, credential_number=2, key=1),
            replaces_credential_id=enabled.credential_id,
        )

    assert caught.value.reason is Reason.INTEGRATION_STATUS


async def test_enrollment_while_a_credential_is_live_hits_the_cap() -> None:
    store, service = made()
    seed(store, stored_credential(1, 0, S.ENABLED), status=DI.ERROR)

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_enrollment(kits.enroll_command(credential_number=2, key=1))

    assert caught.value.reason is Reason.LIVE_CREDENTIAL_CAP
    assert MAX_LIVE_CREDENTIALS == 2


async def test_the_full_enrollment_lifecycle_activates_the_integration() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    await service.record_enrollment(kits.enroll_command())

    issued = await service.record_issued(
        INTEGRATION, kits.credential_id(1), issued_certificate(0), actor=kits.WORKER
    )
    activated = await service.activate_on_connection(connected(0), NAMING, actor=kits.WORKER)

    assert issued.outcome is Outcome.APPLIED
    assert issued.credential is not None
    assert dict(issued.credential.provider_details) == {"certificate_reference": "certificate-0"}
    assert activated.outcome is Outcome.APPLIED
    assert activated.integration is not None and activated.integration.status is DI.ACTIVE
    assert store.integrations[(TENANT, INTEGRATION)].status is DI.ACTIVE
    assert status_of(store, 1) is S.ENABLED
    assert store.states[INTEGRATION].in_flight_credential_id is None
    binding = store.bindings[(kits.PROVIDER_KEY, kits.fingerprint(0))]
    assert binding.status is S.ENABLED
    assert audit_actions(store) == [
        ("credential_linked", "succeeded"),
        ("credential_activated", "succeeded"),
        ("device_provisioned", "succeeded"),
    ]
    events = list(store.audit[INTEGRATION].values())
    assert {event.actor.kind for event in events} == {ProviderAuditActorKind.WORKER}
    assert {event.device_id for event in events} == {kits.DEVICE}
    duplicate = await service.activate_on_connection(connected(0), NAMING, actor=kits.WORKER)
    assert duplicate.outcome is Outcome.UNCHANGED
    assert len(store.audit[INTEGRATION]) == 3


async def test_rotation_disables_the_old_credential_only_after_the_new_one_connects() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    seed(store, enabled)
    await service.record_rotation(
        kits.rotate_command(2, credential_number=2, key=1),
        replaces_credential_id=enabled.credential_id,
    )
    await service.record_issued(
        INTEGRATION, kits.credential_id(2), issued_certificate(1), actor=kits.WORKER
    )
    stale = await service.activate_on_connection(connected(0), NAMING, actor=kits.WORKER)
    assert stale.outcome is Outcome.UNCHANGED
    assert status_of(store, 1) is S.ENABLED

    result = await service.activate_on_connection(connected(1), NAMING, actor=kits.WORKER)

    assert result.outcome is Outcome.APPLIED
    assert result.retired is not None and result.retired.status is S.DISABLED
    assert (status_of(store, 1), status_of(store, 2)) == (S.DISABLED, S.ENABLED)
    assert store.states[INTEGRATION].live_credential_count == 1
    assert store.states[INTEGRATION].in_flight_credential_id is None
    assert ("credential_rotated", "succeeded") in audit_actions(store)
    assert store.bindings[(kits.PROVIDER_KEY, kits.fingerprint(0))].status is S.DISABLED


async def test_a_failed_replacement_keeps_the_old_credential() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    seed(store, enabled)
    await service.record_rotation(
        kits.rotate_command(2, credential_number=2, key=1),
        replaces_credential_id=enabled.credential_id,
    )

    result = await service.fail_credential(INTEGRATION, kits.credential_id(2), actor=kits.WORKER)

    assert result.outcome is Outcome.APPLIED
    assert (status_of(store, 1), status_of(store, 2)) == (S.ENABLED, S.FAILED)
    assert store.integrations[(TENANT, INTEGRATION)].status is DI.ACTIVE
    assert store.states[INTEGRATION].in_flight_credential_id is None
    assert audit_actions(store) == [("credential_rotated", "failed")]
    await service.record_rotation(
        kits.rotate_command(3, credential_number=3, key=2),
        replaces_credential_id=enabled.credential_id,
    )


async def test_a_failed_enrollment_is_audited_as_a_failed_link() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    await service.record_enrollment(kits.enroll_command())

    await service.fail_credential(INTEGRATION, kits.credential_id(1), actor=kits.WORKER)

    assert audit_actions(store) == [("credential_linked", "failed")]
    events = list(store.audit[INTEGRATION].values())
    assert events[0].outcome is ProviderAuditOutcome.FAILED
    await service.record_enrollment(kits.enroll_command(2, credential_number=2, key=1))


async def test_revoking_the_last_enabled_credential_errors_the_integration() -> None:
    store, service = made()
    seed(store, stored_credential(1, 0, S.ENABLED))

    result = await service.revoke_credential(INTEGRATION, kits.credential_id(1), actor=kits.USER)

    assert result.outcome is Outcome.APPLIED
    assert result.integration is not None and result.integration.status is DI.ERROR
    assert store.integrations[(TENANT, INTEGRATION)].status is DI.ERROR
    assert store.bindings[(kits.PROVIDER_KEY, kits.fingerprint(0))].status is S.REVOKED
    assert audit_actions(store) == [("credential_revoked", "succeeded")]
    event = next(iter(store.audit[INTEGRATION].values()))
    assert event.actor == kits.USER


async def test_revoking_one_of_two_enabled_credentials_keeps_the_integration_active() -> None:
    store, service = made()
    first = stored_credential(1, 0, S.ENABLED)
    second = stored_credential(2, 1, S.ENABLED, replaces_credential_id=first.credential_id)
    seed(store, first, second)

    await service.revoke_credential(INTEGRATION, first.credential_id, actor=kits.WORKER)

    assert store.integrations[(TENANT, INTEGRATION)].status is DI.ACTIVE
    assert (status_of(store, 1), status_of(store, 2)) == (S.REVOKED, S.ENABLED)


async def test_revoking_the_in_flight_credential_releases_the_marker() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    pending = stored_credential(2, 1, S.ISSUED, replaces_credential_id=enabled.credential_id)
    seed(store, enabled, pending, in_flight=pending.credential_id)

    await service.revoke_credential(INTEGRATION, pending.credential_id, actor=kits.WORKER)

    assert store.states[INTEGRATION].in_flight_credential_id is None
    assert store.states[INTEGRATION].live_credential_count == 1
    assert status_of(store, 1) is S.ENABLED


@pytest.mark.parametrize(
    "event",
    [
        connected(0, client=NAMING.identity_name(kits.OTHER_INTEGRATION)),
        connected(0, client="lp-other-" + INTEGRATION),
        connected(0, principal="arn-like-principal"),
        connected(0, principal=" " + kits.fingerprint(0)),
        connected(5),
    ],
    ids=["other-integration", "foreign-prefix", "malformed-principal", "padded", "unknown"],
)
async def test_activation_requires_a_matching_client_and_principal(event: ConnectionEvent) -> None:
    store, service = made()
    seed(
        store,
        stored_credential(1, 0, S.ISSUED),
        status=DI.PROVISIONING,
        in_flight=kits.credential_id(1),
    )

    result = await service.activate_on_connection(event, NAMING, actor=kits.WORKER)

    assert result.outcome is Outcome.MISMATCH
    assert status_of(store, 1) is S.ISSUED
    assert store.writes == 0


async def test_activation_matches_the_principal_case_insensitively() -> None:
    store, service = made()
    seed(store, stored_credential(1, 0, S.ISSUED), status=DI.PROVISIONING)

    result = await service.activate_on_connection(
        connected(0, principal=kits.fingerprint(0).upper()), NAMING, actor=kits.WORKER
    )

    assert result.outcome is Outcome.APPLIED


async def test_a_principal_bound_to_another_integration_never_activates() -> None:
    store, service = made()
    seed(store, stored_credential(1, 0, S.ISSUED), status=DI.PROVISIONING)
    store.integrations[(kits.OTHER_TENANT, kits.OTHER_INTEGRATION)] = kits.other_integration()

    result = await service.activate_on_connection(
        connected(0, client=NAMING.identity_name(kits.OTHER_INTEGRATION)),
        NAMING,
        actor=kits.WORKER,
    )

    assert result.outcome is Outcome.MISMATCH
    assert status_of(store, 1) is S.ISSUED


async def test_a_disconnect_never_activates() -> None:
    store, service = made()
    seed(store, stored_credential(1, 0, S.ISSUED), status=DI.PROVISIONING)

    result = await service.activate_on_connection(
        connected(0, kind="disconnected"), NAMING, actor=kits.WORKER
    )

    assert result.outcome is Outcome.STALE
    assert status_of(store, 1) is S.ISSUED


async def test_record_issued_is_idempotent_and_rejects_a_second_certificate() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    await service.record_enrollment(kits.enroll_command())
    first = await service.record_issued(
        INTEGRATION, kits.credential_id(1), issued_certificate(0), actor=kits.WORKER
    )

    again = await service.record_issued(
        INTEGRATION, kits.credential_id(1), issued_certificate(0), actor=kits.WORKER
    )
    other = await service.record_issued(
        INTEGRATION, kits.credential_id(1), issued_certificate(1), actor=kits.WORKER
    )

    assert (first.outcome, again.outcome, other.outcome) == (
        Outcome.APPLIED,
        Outcome.UNCHANGED,
        Outcome.STALE,
    )
    assert (kits.PROVIDER_KEY, kits.fingerprint(1)) not in store.bindings
    with pytest.raises(NotFoundError):
        await service.record_issued(
            INTEGRATION, kits.credential_id(8), issued_certificate(2), actor=kits.WORKER
        )


async def test_a_certificate_claimed_by_another_integration_is_a_conflict() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    await service.record_enrollment(kits.enroll_command())
    store.bindings[(kits.PROVIDER_KEY, kits.fingerprint(0))] = CertificateBinding(
        provider_key=kits.PROVIDER_KEY,
        certificate_fingerprint=kits.fingerprint(0),
        tenant_id=kits.OTHER_TENANT,
        device_integration_id=kits.OTHER_INTEGRATION,
        credential_id=kits.credential_id(9),
        status=S.ENABLED,
    )

    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_issued(
            INTEGRATION, kits.credential_id(1), issued_certificate(0), actor=kits.WORKER
        )

    assert caught.value.reason is Reason.CERTIFICATE_CLAIMED
    assert status_of(store, 1) is S.REQUESTED


async def test_decommission_commits_the_fence_and_fences_queued_provisioning() -> None:
    store, service = made()
    enabled = stored_credential(1, 0, S.ENABLED)
    target = seed(store, enabled)
    rotation = await service.record_rotation(
        kits.rotate_command(2, credential_number=2, key=1),
        replaces_credential_id=enabled.credential_id,
    )
    assert await service.may_call_provider(rotation)
    command = kits.decommission_command()

    record = await service.commit_decommission(command, expected_version=target.version)

    assert record.command() == command
    assert record.kind is ProvisioningCommandKind.DECOMMISSION
    decommissioned = store.integrations[(TENANT, INTEGRATION)]
    assert (decommissioned.status, decommissioned.version) == (DI.DECOMMISSIONED, 2)
    state = store.states[INTEGRATION]
    assert state.fenced_at == NOW
    assert state.fenced_credential_ids == (kits.credential_id(1), kits.credential_id(2))
    assert audit_actions(store) == [("device_decommissioned", "succeeded")]
    assert next(iter(store.audit[INTEGRATION].values())).actor == kits.USER
    assert not await service.may_call_provider(rotation)
    assert await service.may_call_provider(record)
    fenced = await service.record_issued(
        INTEGRATION, kits.credential_id(2), issued_certificate(1), actor=kits.WORKER
    )
    assert fenced.outcome is Outcome.FENCED
    assert status_of(store, 2) is S.REQUESTED
    assert await service.commit_decommission(command, expected_version=1) == record
    with pytest.raises(ProvisioningConflict) as caught:
        await service.record_rotation(
            kits.rotate_command(3, credential_number=3, key=2),
            replaces_credential_id=enabled.credential_id,
        )
    assert caught.value.reason is Reason.INTEGRATION_STATUS
    for number in (1, 2):
        swept = await service.revoke_credential(
            INTEGRATION, kits.credential_id(number), actor=kits.WORKER
        )
        assert swept.outcome is Outcome.APPLIED
    assert store.integrations[(TENANT, INTEGRATION)].status is DI.DECOMMISSIONED
    assert store.states[INTEGRATION].live_credential_count == 0


async def test_activation_after_decommission_is_fenced() -> None:
    store, service = made()
    target = seed(
        store,
        stored_credential(1, 0, S.ISSUED),
        status=DI.PROVISIONING,
        in_flight=kits.credential_id(1),
    )
    await service.commit_decommission(kits.decommission_command(), expected_version=target.version)

    result = await service.activate_on_connection(connected(0), NAMING, actor=kits.WORKER)

    assert result.outcome is Outcome.FENCED
    assert status_of(store, 1) is S.ISSUED


async def test_decommission_rejects_a_stale_version_and_a_second_command() -> None:
    store, service = made()
    target = seed(store, stored_credential(1, 0, S.ENABLED))

    with pytest.raises(ProvisioningConflict) as stale:
        await service.commit_decommission(kits.decommission_command(), expected_version=7)
    assert stale.value.reason is Reason.INTEGRATION_VERSION
    await service.commit_decommission(kits.decommission_command(), expected_version=target.version)
    with pytest.raises(ProvisioningConflict) as again:
        await service.commit_decommission(kits.decommission_command(10), expected_version=2)
    assert again.value.reason is Reason.INTEGRATION_STATUS


async def test_commands_settle_and_gate_provider_calls() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    record = await service.record_enrollment(kits.enroll_command())

    assert await service.resolve_command(INTEGRATION, record.command_id) == record
    assert await service.may_call_provider(record)
    settled = await service.settle_command(
        INTEGRATION, record.command_id, ProvisioningCommandStatus.SUCCEEDED
    )
    assert settled.status is ProvisioningCommandStatus.SUCCEEDED
    assert not await service.may_call_provider(settled)
    with pytest.raises(ConflictError):
        await service.settle_command(
            INTEGRATION, record.command_id, ProvisioningCommandStatus.FENCED
        )
    with pytest.raises(NotFoundError):
        await service.resolve_command(INTEGRATION, kits.command_id(7))


async def test_reads_are_tenant_scoped() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    record = await service.record_enrollment(kits.enroll_command())

    assert [item.credential_id for item in await service.list_credentials(TENANT, INTEGRATION)] == [
        kits.credential_id(1)
    ]
    assert await service.get_command(TENANT, INTEGRATION, record.command_id) == record
    page = await service.list_audit_events(TENANT, INTEGRATION)
    assert page.events == ()
    for call in (
        service.list_credentials(kits.OTHER_TENANT, INTEGRATION),
        service.get_command(kits.OTHER_TENANT, INTEGRATION, record.command_id),
        service.list_audit_events(kits.OTHER_TENANT, INTEGRATION),
        service.get_command(TENANT, INTEGRATION, kits.command_id(5)),
    ):
        with pytest.raises(NotFoundError):
            await call


@dataclass
class Walk:
    store: FakeProvisioningStore
    service: DeviceProvisioningService
    rng: random.Random
    keys: itertools.count = field(default_factory=lambda: itertools.count(10))
    numbers: itertools.count = field(default_factory=lambda: itertools.count(1))
    key_of: dict[str, int] = field(default_factory=dict)
    connected: set[str] = field(default_factory=set)
    verified: set[str] = field(default_factory=set)

    def credentials(self) -> list[DeviceCredential]:
        return [item for (owner, _), item in self.store.credentials.items() if owner == INTEGRATION]

    def integration(self) -> DeviceIntegration:
        return self.store.integrations[(TENANT, INTEGRATION)]

    async def step(self) -> None:
        choice = self.rng.choice(
            ["enroll", "rotate", "issue", "fail", "connect", "revoke", "decommission"]
        )
        credentials = self.credentials()
        number = next(self.numbers)
        try:
            if choice == "enroll":
                key = next(self.keys)
                self.key_of[kits.credential_id(number)] = key
                await self.service.record_enrollment(
                    kits.enroll_command(number, credential_number=number, key=key)
                )
            elif choice == "rotate" and credentials:
                key = next(self.keys)
                self.key_of[kits.credential_id(number)] = key
                await self.service.record_rotation(
                    kits.rotate_command(number, credential_number=number, key=key),
                    replaces_credential_id=self.rng.choice(credentials).credential_id,
                )
            elif choice == "issue" and credentials:
                target = self.rng.choice(credentials)
                await self.service.record_issued(
                    INTEGRATION,
                    target.credential_id,
                    issued_certificate(self.key_of[target.credential_id]),
                    actor=kits.WORKER,
                )
            elif choice == "fail" and credentials:
                await self.service.fail_credential(
                    INTEGRATION, self.rng.choice(credentials).credential_id, actor=kits.WORKER
                )
            elif choice == "connect" and credentials:
                target = self.rng.choice(credentials)
                key = self.key_of[target.credential_id]
                self.connected.add(kits.fingerprint(key))
                await self.service.activate_on_connection(connected(key), NAMING, actor=kits.WORKER)
            elif choice == "revoke" and credentials:
                await self.service.revoke_credential(
                    INTEGRATION, self.rng.choice(credentials).credential_id, actor=kits.WORKER
                )
            elif choice == "decommission" and self.rng.random() < 0.3:
                await self.service.commit_decommission(
                    kits.decommission_command(number), expected_version=self.integration().version
                )
        except ProvisioningConflict:
            pass


def assert_invariants(walk: Walk, before: dict[str, CredentialStatus], was: DeviceIntegration) -> None:
    credentials = {item.credential_id: item for item in walk.credentials()}
    enabled = {cid for cid, item in credentials.items() if item.status is S.ENABLED}
    live = {cid for cid, item in credentials.items() if item.status in LIVE_CREDENTIAL_STATUSES}
    walk.verified |= enabled
    integration = walk.integration()
    state = walk.store.states.get(INTEGRATION)
    assert integration.status is not DI.ACTIVE or enabled, "ActiveHasEnabled"
    assert len(live) <= 2, "AtMostTwoLiveCredentials"
    assert len(enabled) <= 2, "AtMostTwoEnabled"
    for cid, item in credentials.items():
        if item.status is S.ENABLED:
            assert item.certificate_fingerprint in walk.connected, "NoEnableOfUnverified"
        if item.status is S.DISABLED:
            assert any(
                other.replaces_credential_id == cid and other.credential_id in walk.verified
                for other in credentials.values()
            ), "OldDisabledOnlyAfterNewVerified"
        if item.status is S.FAILED and item.replaces_credential_id is not None:
            old = credentials[item.replaces_credential_id]
            assert old.status in {S.ENABLED, S.REVOKED} or any(
                other.replaces_credential_id == old.credential_id
                and other.credential_id in walk.verified
                for other in credentials.values()
            ), "FailedReplacementKeepsOld"
        previous = before.get(cid)
        if previous is not None and previous is not item.status:
            assert (previous.value, item.status.value) in SPEC, "TransitionsFollowTables"
        if was.status is DI.DECOMMISSIONED and item.status is S.ENABLED:
            assert previous is S.ENABLED, "NoCredentialEnabledAfterDecommission"
    if was.status is not integration.status:
        assert (was.status.value, integration.status.value) in INTEGRATION_SPEC
    assert was.status is not DI.DECOMMISSIONED or integration.status is DI.DECOMMISSIONED
    if state is not None:
        assert state.live_credential_count == len(live)
        if state.in_flight_credential_id is not None:
            assert credentials[state.in_flight_credential_id].status in (
                PENDING_CREDENTIAL_STATUSES
            )


@pytest.mark.parametrize("seed_value", range(40))
async def test_random_walks_keep_the_credential_lifecycle_invariants(seed_value: int) -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()
    walk = Walk(store, service, random.Random(seed_value))
    for _ in range(18):
        before = {item.credential_id: item.status for item in walk.credentials()}
        was = walk.integration()
        await walk.step()
        assert_invariants(walk, before, was)


async def test_commands_carry_the_requesting_user() -> None:
    store, service = made()
    store.integrations[(TENANT, INTEGRATION)] = kits.integration()

    record = await service.record_enrollment(kits.enroll_command())

    command = record.command()
    assert isinstance(command, EnrollCommand)
    assert command.requested_by == kits.USER
    assert not isinstance(command, RotateCommand | DecommissionCommand)
