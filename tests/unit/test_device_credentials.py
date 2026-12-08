import itertools
import re
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any

import pytest
from pydantic import ValidationError

from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.certificate_requests import (
    MAX_CSR_PEM_BYTES,
    CertificateRequestRejected,
    CsrRejection,
    verify_certificate_request,
)
from limnopulse_core.domain.device_credentials import (
    BACKING_CREDENTIAL_STATUSES,
    CREDENTIAL_TRANSITIONS,
    LIVE_CREDENTIAL_STATUSES,
    PENDING_CREDENTIAL_STATUSES,
    TERMINAL_CREDENTIAL_STATUSES,
    CredentialStatus,
    DeviceCredential,
    credential_transition_allowed,
    ensure_credential_transition,
    new_credential_id,
)
from tests.support.provider_certificates import (
    certificate_pem,
    csr_pem,
    der_pem,
    ec_key,
    ed25519_key,
    pem_der,
    private_key_pem,
    rsa_key,
    spki_sha256,
    with_tampered_signature,
)

S = CredentialStatus
EXPECTED_TRANSITIONS = {
    (S.REQUESTED, S.ISSUED),
    (S.REQUESTED, S.FAILED),
    (S.REQUESTED, S.REVOKED),
    (S.ISSUED, S.ENABLED),
    (S.ISSUED, S.FAILED),
    (S.ISSUED, S.REVOKED),
    (S.ENABLED, S.DISABLED),
    (S.ENABLED, S.REVOKED),
    (S.DISABLED, S.REVOKED),
}
CREATED = datetime(2026, 12, 1, tzinfo=UTC)
CREDENTIAL = "cred_" + "1" * 32
OTHER_CREDENTIAL = "cred_" + "2" * 32
INTEGRATION = "di_" + "3" * 32
SPKI = "a" * 64


def certificate() -> str:
    return certificate_pem(ec_key("secp256r1"))


def fingerprint() -> str:
    return sha256(pem_der(certificate())).hexdigest()


def credential(**overrides: Any) -> DeviceCredential:
    payload: dict[str, Any] = {
        "credential_id": CREDENTIAL,
        "tenant_id": "tenant-a",
        "device_integration_id": INTEGRATION,
        "status": CredentialStatus.REQUESTED,
        "public_key_sha256": SPKI,
        "created_at": CREATED,
        "updated_at": CREATED,
        "version": 1,
    }
    payload.update(overrides)
    return DeviceCredential.model_validate(payload)


def issued(**overrides: Any) -> DeviceCredential:
    return credential(
        status=CredentialStatus.ISSUED,
        certificate_fingerprint=fingerprint(),
        certificate_pem=certificate(),
        **overrides,
    )


def test_credential_statuses_are_exactly_the_six_lifecycle_states() -> None:
    assert [status.value for status in CredentialStatus] == [
        "requested",
        "issued",
        "enabled",
        "disabled",
        "revoked",
        "failed",
    ]


def test_the_transition_table_is_exactly_the_lifecycle_relation() -> None:
    table = {
        (current, target)
        for current, targets in CREDENTIAL_TRANSITIONS.items()
        for target in targets
    }

    assert table == EXPECTED_TRANSITIONS


@pytest.mark.parametrize(
    ("current", "target"),
    list(itertools.product(CredentialStatus, repeat=2)),
    ids=lambda status: status.value,
)
def test_every_status_pair_is_allowed_exactly_when_the_relation_holds(
    current: CredentialStatus, target: CredentialStatus
) -> None:
    expected = (current, target) in EXPECTED_TRANSITIONS

    assert credential_transition_allowed(current, target) is expected
    if expected or current == target:
        ensure_credential_transition(current, target)
    else:
        with pytest.raises(ConflictError):
            ensure_credential_transition(current, target)


def test_terminal_statuses_have_no_way_out() -> None:
    assert TERMINAL_CREDENTIAL_STATUSES == frozenset({S.REVOKED, S.FAILED})
    for current in TERMINAL_CREDENTIAL_STATUSES:
        assert not any(credential_transition_allowed(current, target) for target in S)


def test_every_non_terminal_status_can_still_be_revoked() -> None:
    for current in set(S) - TERMINAL_CREDENTIAL_STATUSES:
        assert credential_transition_allowed(current, S.REVOKED)


def test_only_a_verified_credential_becomes_enabled_or_disabled() -> None:
    assert {current for current in S if credential_transition_allowed(current, S.ENABLED)} == {
        S.ISSUED
    }
    assert {current for current in S if credential_transition_allowed(current, S.DISABLED)} == {
        S.ENABLED
    }


def test_status_groups() -> None:
    assert LIVE_CREDENTIAL_STATUSES == frozenset({S.REQUESTED, S.ISSUED, S.ENABLED})
    assert PENDING_CREDENTIAL_STATUSES == frozenset({S.REQUESTED, S.ISSUED})
    assert BACKING_CREDENTIAL_STATUSES == frozenset({S.ISSUED, S.ENABLED})


def test_new_credential_ids_are_canonical() -> None:
    first, second = new_credential_id(), new_credential_id()

    assert re.fullmatch(r"cred_[0-9a-f]{32}", first)
    assert first != second


def test_a_requested_credential_has_no_certificate() -> None:
    requested = credential()

    assert requested.certificate_pem is None
    assert requested.certificate_fingerprint is None
    assert requested.replaces_credential_id is None
    assert dict(requested.provider_details) == {}


@pytest.mark.parametrize("status", [S.ISSUED, S.ENABLED, S.DISABLED])
def test_a_backing_or_parked_credential_carries_its_public_certificate(
    status: CredentialStatus,
) -> None:
    assert issued().model_copy(update={"status": status}).certificate_pem == certificate()
    with pytest.raises(ValidationError):
        credential(status=status)


def test_the_fingerprint_and_the_certificate_travel_together() -> None:
    with pytest.raises(ValidationError):
        credential(certificate_fingerprint=fingerprint())
    with pytest.raises(ValidationError):
        credential(certificate_pem=certificate())


def test_the_fingerprint_is_a_lowercase_sha256_thumbprint() -> None:
    with pytest.raises(ValidationError):
        DeviceCredential.model_validate(
            {**issued().model_dump(), "certificate_fingerprint": fingerprint().upper()}
        )
    with pytest.raises(ValidationError):
        DeviceCredential.model_validate(
            {**issued().model_dump(), "certificate_fingerprint": "ab" * 31}
        )


@pytest.mark.parametrize(
    "pem",
    [
        certificate() + private_key_pem(ec_key("secp256r1")),
        private_key_pem(ec_key("secp256r1")) + certificate(),
        private_key_pem(rsa_key(2048)),
        certificate().replace("CERTIFICATE", "RSA PRIVATE KEY"),
        certificate() + certificate(),
        csr_pem(ec_key("secp256r1")),
        certificate() + "trailing",
        "not a certificate",
    ],
    ids=[
        "certificate then private key",
        "private key then certificate",
        "private key alone",
        "relabelled private key",
        "two certificates",
        "a request, not a certificate",
        "trailing data",
        "garbage",
    ],
)
def test_the_certificate_field_holds_exactly_one_public_certificate(pem: str) -> None:
    with pytest.raises(ValidationError):
        credential(status=S.ISSUED, certificate_fingerprint=fingerprint(), certificate_pem=pem)


def test_key_material_never_hides_in_provider_details() -> None:
    with pytest.raises(ValidationError):
        credential(provider_details={"note": private_key_pem(ec_key("secp256r1"))})
    with pytest.raises(ValidationError):
        credential(provider_details={"note": "-----BEGIN CERTIFICATE-----"})


def test_a_credential_never_replaces_itself() -> None:
    assert credential(replaces_credential_id=OTHER_CREDENTIAL).replaces_credential_id == (
        OTHER_CREDENTIAL
    )
    with pytest.raises(ValidationError):
        credential(replaces_credential_id=CREDENTIAL)


@pytest.mark.parametrize(
    "field", ["private_key", "private_key_pem", "key_pem", "thing_name", "certificate_arn"]
)
def test_the_credential_holds_no_key_material_or_provider_fields(field: str) -> None:
    with pytest.raises(ValidationError):
        credential(**{field: "value"})


def test_the_credential_fields_are_frozen() -> None:
    assert set(DeviceCredential.model_fields) == {
        "credential_id",
        "tenant_id",
        "device_integration_id",
        "status",
        "public_key_sha256",
        "certificate_fingerprint",
        "certificate_pem",
        "provider_details",
        "replaces_credential_id",
        "created_at",
        "updated_at",
        "version",
        "schema_version",
    }
    with pytest.raises(ValidationError):
        setattr(credential(), "status", S.ISSUED)


@pytest.mark.parametrize(
    "integration", ["di_1", "di_" + "A" * 32, "dev_" + "3" * 32, "lp-cloud-di_" + "3" * 32]
)
def test_credentials_bind_only_canonical_device_integration_ids(integration: str) -> None:
    with pytest.raises(ValidationError):
        credential(device_integration_id=integration)


def test_the_credential_round_trips_through_its_dump() -> None:
    original = issued(provider_details={"region": "sa-east-1"})

    assert DeviceCredential.model_validate(original.model_dump()) == original
    assert DeviceCredential.model_validate_json(original.model_dump_json()) == original
    assert hash(original) == hash(DeviceCredential.model_validate(original.model_dump()))


@pytest.mark.parametrize(
    "key",
    [rsa_key(2048), rsa_key(3072), ec_key("secp256r1"), ec_key("secp384r1"), ec_key("secp521r1")],
    ids=["rsa-2048", "rsa-3072", "p-256", "p-384", "p-521"],
)
def test_supported_requests_verify_and_expose_their_public_key_digest(key: Any) -> None:
    pem = csr_pem(key)

    verified = verify_certificate_request(pem)

    assert verified.pem == pem
    assert verified.public_key_sha256 == spki_sha256(key)


def test_crlf_line_endings_are_accepted() -> None:
    pem = csr_pem(ec_key("secp256r1")).replace("\n", "\r\n")

    assert verify_certificate_request(pem).public_key_sha256 == spki_sha256(ec_key("secp256r1"))


def test_a_request_without_its_final_newline_is_accepted() -> None:
    pem = csr_pem(ec_key("secp256r1")).rstrip("\n")

    assert verify_certificate_request(pem).public_key_sha256 == spki_sha256(ec_key("secp256r1"))


def _rejection(pem: str) -> CsrRejection:
    with pytest.raises(CertificateRequestRejected) as caught:
        verify_certificate_request(pem)
    assert str(caught.value) == caught.value.reason.value
    return caught.value.reason


@pytest.mark.parametrize(
    "key",
    [rsa_key(1024), rsa_key(2040), ec_key("secp256k1"), ed25519_key()],
    ids=["rsa-1024", "rsa-2040", "secp256k1", "ed25519"],
)
def test_weak_or_unlisted_keys_are_refused(key: Any) -> None:
    assert _rejection(csr_pem(key)) is CsrRejection.KEY_NOT_ALLOWED


@pytest.mark.parametrize("key", [rsa_key(2048), ec_key("secp256r1")], ids=["rsa-2048", "p-256"])
def test_a_request_whose_signature_does_not_verify_is_refused(key: Any) -> None:
    assert _rejection(with_tampered_signature(csr_pem(key))) is CsrRejection.SIGNATURE_INVALID


def test_the_size_bound_is_checked_first_and_counts_utf8_bytes() -> None:
    pem = csr_pem(ec_key("secp256r1"))
    at_limit = pem + " " * (MAX_CSR_PEM_BYTES - len(pem))
    over_limit = pem + " " * (MAX_CSR_PEM_BYTES + 1 - len(pem))
    multibyte = pem + "é" * ((MAX_CSR_PEM_BYTES - len(pem)) // 2 + 1)

    assert MAX_CSR_PEM_BYTES == 4096
    assert _rejection(at_limit) is CsrRejection.NOT_A_SINGLE_REQUEST
    assert _rejection(over_limit) is CsrRejection.TOO_LARGE
    assert _rejection(multibyte) is CsrRejection.TOO_LARGE


@pytest.mark.parametrize(
    "pem",
    [
        csr_pem(ec_key("secp256r1")) + private_key_pem(ec_key("secp256r1")),
        private_key_pem(ec_key("secp256r1")) + csr_pem(ec_key("secp256r1")),
        private_key_pem(ec_key("secp384r1")),
        csr_pem(ec_key("secp256r1")).replace("CERTIFICATE REQUEST", "EC PRIVATE KEY"),
        csr_pem(ec_key("secp256r1")).replace("CERTIFICATE REQUEST", "ENCRYPTED PRIVATE KEY"),
        csr_pem(ec_key("secp256r1")).replace("CERTIFICATE REQUEST", "private key"),
    ],
    ids=[
        "request then key",
        "key then request",
        "key alone",
        "ec label",
        "encrypted label",
        "lowercase label",
    ],
)
def test_any_private_key_block_is_refused(pem: str) -> None:
    assert _rejection(pem) is CsrRejection.PRIVATE_KEY


@pytest.mark.parametrize(
    "pem",
    [
        csr_pem(ec_key("secp256r1")) + csr_pem(ec_key("secp384r1")),
        csr_pem(ec_key("secp256r1")) + "trailing",
        csr_pem(ec_key("secp256r1")) + "\n",
        " " + csr_pem(ec_key("secp256r1")),
        "leading\n" + csr_pem(ec_key("secp256r1")),
        csr_pem(ec_key("secp256r1")).replace("CERTIFICATE REQUEST", "NEW CERTIFICATE REQUEST"),
        certificate_pem(ec_key("secp256r1")),
        "",
        "-----BEGIN CERTIFICATE REQUEST-----\n-----END CERTIFICATE REQUEST-----\n",
    ],
    ids=[
        "two requests",
        "trailing text",
        "blank trailing line",
        "leading space",
        "leading text",
        "legacy label",
        "a certificate",
        "empty",
        "empty body",
    ],
)
def test_exactly_one_request_block_with_nothing_around_it(pem: str) -> None:
    assert _rejection(pem) is CsrRejection.NOT_A_SINGLE_REQUEST


@pytest.mark.parametrize(
    "body",
    [b"\x30\x03\x02\x01\x01", b"not der at all", pem_der(certificate_pem(ec_key("secp256r1")))],
    ids=["short der", "garbage", "certificate der"],
)
def test_a_framed_body_that_is_not_a_request_is_malformed(body: bytes) -> None:
    assert _rejection(der_pem(body, "CERTIFICATE REQUEST")) is CsrRejection.MALFORMED


def test_a_body_that_is_not_strict_base64_is_malformed() -> None:
    pem = csr_pem(ec_key("secp256r1"))
    lines = pem.splitlines()
    lines[1] = "!" + lines[1][1:]

    assert _rejection("\n".join(lines) + "\n") is CsrRejection.MALFORMED


def test_der_with_trailing_bytes_is_malformed() -> None:
    der = pem_der(csr_pem(ec_key("secp256r1"))) + b"\x00"

    assert _rejection(der_pem(der, "CERTIFICATE REQUEST")) is CsrRejection.MALFORMED
