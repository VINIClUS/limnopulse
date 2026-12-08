import re
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from pydantic import ValidationError

from limnopulse_core.domain.provider_audit import (
    ProviderAuditAction,
    ProviderAuditActor,
    ProviderAuditActorKind,
    ProviderAuditEvent,
    ProviderAuditOutcome,
    new_provider_audit_event_id,
)
from tests.support.provider_certificates import ec_key, private_key_pem

OCCURRED = datetime(2026, 12, 8, 12, 0, 0, 123456, tzinfo=UTC)
EVENT = "audit_" + "5" * 32
INTEGRATION = "di_" + "3" * 32


def event(**overrides: Any) -> ProviderAuditEvent:
    payload: dict[str, Any] = {
        "event_id": EVENT,
        "action": ProviderAuditAction.CREDENTIAL_ACTIVATED,
        "actor": {"kind": "worker", "id": "aws-iot-provisioning"},
        "tenant_id": "tenant-a",
        "device_id": "dev-1",
        "device_integration_id": INTEGRATION,
        "outcome": ProviderAuditOutcome.SUCCEEDED,
        "occurred_at": OCCURRED,
        "provider_evidence": {"certificate_id": "f" * 64},
    }
    payload.update(overrides)
    return ProviderAuditEvent.model_validate(payload)


def test_the_actions_are_exactly_the_adr_001_lifecycle_events() -> None:
    assert {action.value for action in ProviderAuditAction} == {
        "credential_linked",
        "credential_activated",
        "credential_rotated",
        "credential_revoked",
        "device_provisioned",
        "device_decommissioned",
    }


def test_actors_are_users_or_workers() -> None:
    assert {kind.value for kind in ProviderAuditActorKind} == {"user", "worker"}
    assert event(actor={"kind": "user", "id": "sub-1"}).actor == ProviderAuditActor(
        kind=ProviderAuditActorKind.USER, id="sub-1"
    )
    with pytest.raises(ValidationError):
        event(actor={"kind": "system", "id": "x"})
    with pytest.raises(ValidationError):
        event(actor={"kind": "user", "id": "has#hash"})


def test_outcomes_are_succeeded_or_failed() -> None:
    assert {outcome.value for outcome in ProviderAuditOutcome} == {"succeeded", "failed"}


def test_the_event_records_every_adr_001_field() -> None:
    assert set(ProviderAuditEvent.model_fields) == {
        "event_id",
        "action",
        "actor",
        "tenant_id",
        "device_id",
        "device_integration_id",
        "outcome",
        "occurred_at",
        "provider_evidence",
    }


def test_event_ids_are_canonical_and_fresh() -> None:
    first, second = new_provider_audit_event_id(), new_provider_audit_event_id()

    assert re.fullmatch(r"audit_[0-9a-f]{32}", first)
    assert first != second
    with pytest.raises(ValidationError):
        event(event_id="audit_1")


def test_an_event_cannot_be_reassigned() -> None:
    recorded = event()

    for field, value in (
        ("outcome", ProviderAuditOutcome.FAILED),
        ("action", ProviderAuditAction.CREDENTIAL_REVOKED),
        ("provider_evidence", {}),
    ):
        with pytest.raises(ValidationError):
            setattr(recorded, field, value)
    with pytest.raises(ValidationError):
        setattr(recorded.actor, "id", "someone-else")


def test_the_evidence_cannot_be_mutated_in_place() -> None:
    recorded = event()
    evidence: Any = recorded.provider_evidence

    with pytest.raises(TypeError):
        evidence["certificate_id"] = "0" * 64
    with pytest.raises((TypeError, AttributeError)):
        evidence.clear()
    assert dict(recorded.provider_evidence) == {"certificate_id": "f" * 64}


def test_the_evidence_is_copied_away_from_the_caller() -> None:
    supplied = {"certificate_id": "f" * 64}
    recorded = event(provider_evidence=supplied)

    supplied["certificate_id"] = "0" * 64

    assert recorded.provider_evidence["certificate_id"] == "f" * 64


def test_events_are_hashable_and_round_trip() -> None:
    recorded = event()

    assert ProviderAuditEvent.model_validate(recorded.model_dump()) == recorded
    assert ProviderAuditEvent.model_validate_json(recorded.model_dump_json()) == recorded
    assert hash(recorded) == hash(ProviderAuditEvent.model_validate(recorded.model_dump()))
    assert recorded.model_dump(mode="json")["provider_evidence"] == {"certificate_id": "f" * 64}


@pytest.mark.parametrize(
    "occurred_at",
    [
        datetime(2026, 12, 8, 12, 0),
        datetime(2026, 12, 8, 12, 0, tzinfo=timezone(timedelta(hours=-3))),
    ],
    ids=["naive", "not utc"],
)
def test_the_timestamp_is_utc(occurred_at: datetime) -> None:
    with pytest.raises(ValidationError):
        event(occurred_at=occurred_at)


@pytest.mark.parametrize(
    "evidence",
    [
        {"Certificate": "x"},
        {"1st": "x"},
        {"_hidden": "x"},
        {"a" * 65: "x"},
        {f"key_{index}": "x" for index in range(17)},
        {"detail": "x" * 513},
        {"detail": "line\nbreak"},
        {"detail": "nul\x00"},
        {"detail": "del\x7f"},
        {"detail": private_key_pem(ec_key("secp256r1"))},
        {"detail": "-----BEGIN CERTIFICATE-----"},
        {"detail": "RSA PRIVATE KEY"},
        {"detail": 7},
    ],
    ids=[
        "uppercase key",
        "leading digit",
        "leading underscore",
        "long key",
        "seventeen entries",
        "long value",
        "newline",
        "nul",
        "delete",
        "private key",
        "pem block",
        "private key label",
        "non string",
    ],
)
def test_the_evidence_is_bounded_and_sanitized(evidence: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        event(provider_evidence=evidence)


def test_the_evidence_accepts_its_exact_bounds() -> None:
    widest = {f"k{index:0>63}"[:64]: "v" * 512 for index in range(16)}

    assert len(event(provider_evidence=widest).provider_evidence) == 16
    assert dict(event(provider_evidence={}).provider_evidence) == {}


def test_unknown_fields_are_refused() -> None:
    with pytest.raises(ValidationError):
        event(tenant_override="tenant-b")
    with pytest.raises(ValidationError):
        event(device_integration_id="di_1")
