from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from functools import cache
from hashlib import sha256

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.services.device_identity import (
    DeviceIdentityFailure,
    DeviceIdentityFailureReason,
)
from limnopulse_core.services.device_provisioning import (
    IssuedCertificate,
    ProviderCertificateStatus,
)
from tests.support.provider_certificates import pem_der

Status = ProviderCertificateStatus
_AUTHORITY = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "fake-provider-authority")])
_NOT_BEFORE = datetime(2026, 1, 1, tzinfo=UTC)


@cache
def authority_key() -> ec.EllipticCurvePrivateKey:
    return ec.generate_private_key(ec.SECP256R1())


def sign_request(csr_pem: str, serial: int) -> str:
    request = x509.load_pem_x509_csr(csr_pem.encode("ascii"))
    certificate = (
        x509.CertificateBuilder()
        .subject_name(request.subject)
        .issuer_name(_AUTHORITY)
        .public_key(request.public_key())
        .serial_number(serial)
        .not_valid_before(_NOT_BEFORE)
        .not_valid_after(_NOT_BEFORE + timedelta(days=3650))
        .sign(authority_key(), hashes.SHA256())
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def pem_fingerprint(pem: str) -> str:
    return sha256(pem_der(pem)).hexdigest()


def conflict(message: str = "conflict") -> DeviceIdentityFailure:
    return DeviceIdentityFailure(DeviceIdentityFailureReason.CONFLICT, message)


def unavailable(message: str = "unavailable") -> DeviceIdentityFailure:
    return DeviceIdentityFailure(DeviceIdentityFailureReason.UNAVAILABLE, message)


def rejected(message: str = "rejected") -> DeviceIdentityFailure:
    return DeviceIdentityFailure(DeviceIdentityFailureReason.REJECTED, message)


class FakeIdentityProvider:
    def __init__(self, environment: str = "test", journal: list[str] | None = None) -> None:
        self.naming = AwsIotThingNaming(environment)
        self.identities: dict[str, dict[str, str]] = {}
        self.status: dict[str, ProviderCertificateStatus] = {}
        self.pems: dict[str, str] = {}
        self.attached: dict[str, str] = {}
        self.policies: set[str] = set()
        self.deleted: set[str] = set()
        self.calls: list[tuple[str, ...]] = []
        self.journal = journal if journal is not None else []
        self._faults: dict[str, list[BaseException]] = {}
        self._serial = 100

    @property
    def provider_key(self) -> str:
        return self.naming.provider_key

    def fail_next(self, method: str, exc: BaseException) -> None:
        self._faults.setdefault(method, []).append(exc)

    def _enter(self, method: str, *arguments: str) -> None:
        self.calls.append((method, *arguments))
        self.journal.append(":".join(("provider", method, *arguments)))
        pending = self._faults.get(method)
        if pending:
            raise pending.pop(0)

    def provider_calls(self) -> list[str]:
        return [call[0] for call in self.calls]

    def adopt(self, device_integration_id: str, csr_pem: str) -> str:
        self._serial += 1
        pem = sign_request(csr_pem, self._serial)
        fingerprint = pem_fingerprint(pem)
        self.pems[fingerprint] = pem
        self.status[fingerprint] = Status.ACTIVE
        self.attached[fingerprint] = device_integration_id
        self.policies.add(fingerprint)
        return fingerprint

    async def create_identity(self, device_integration_id: str) -> Mapping[str, str]:
        self._enter("create_identity", device_integration_id)
        name = self.naming.identity_name(device_integration_id)
        details = {"thing_name": name}
        self.identities.setdefault(device_integration_id, details)
        return dict(self.identities[device_integration_id])

    async def create_certificate(
        self, device_integration_id: str, csr_pem: str
    ) -> IssuedCertificate:
        self._enter("create_certificate", device_integration_id)
        self._serial += 1
        pem = sign_request(csr_pem, self._serial)
        fingerprint = pem_fingerprint(pem)
        self.pems[fingerprint] = pem
        self.status[fingerprint] = Status.INACTIVE
        return IssuedCertificate(
            certificate_fingerprint=fingerprint,
            certificate_pem=pem,
            provider_details={
                "certificate_arn": f"arn:aws:iot:us-east-1:123456789012:cert/{fingerprint}",
                "thing_name": self.naming.identity_name(device_integration_id),
            },
        )

    async def attach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None:
        self._enter("attach_certificate", device_integration_id, certificate_fingerprint)
        owner = self.attached.get(certificate_fingerprint)
        if owner is not None and owner != device_integration_id:
            raise conflict("the certificate is attached to another identity")
        if device_integration_id not in self.identities:
            raise DeviceIdentityFailure(DeviceIdentityFailureReason.NOT_FOUND, "no identity")
        self.policies.add(certificate_fingerprint)
        self.attached[certificate_fingerprint] = device_integration_id

    async def set_certificate_status(
        self, certificate_fingerprint: str, status: ProviderCertificateStatus
    ) -> None:
        self._enter("set_certificate_status", certificate_fingerprint, status.value)
        current = self.status.get(certificate_fingerprint)
        if current is None:
            raise DeviceIdentityFailure(DeviceIdentityFailureReason.NOT_FOUND, "no certificate")
        if current is Status.REVOKED:
            if status is Status.ACTIVE:
                raise conflict("a revoked certificate stays revoked")
            return
        self.status[certificate_fingerprint] = status

    async def detach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None:
        self._enter("detach_certificate", device_integration_id, certificate_fingerprint)
        self.policies.discard(certificate_fingerprint)
        if self.attached.get(certificate_fingerprint) == device_integration_id:
            del self.attached[certificate_fingerprint]

    async def delete_certificate(self, certificate_fingerprint: str) -> None:
        self._enter("delete_certificate", certificate_fingerprint)
        if self.status.get(certificate_fingerprint) is Status.ACTIVE:
            raise conflict("an active certificate cannot be deleted")
        if certificate_fingerprint in self.attached or certificate_fingerprint in self.policies:
            raise conflict("an attached certificate cannot be deleted")
        self.status.pop(certificate_fingerprint, None)
        self.deleted.add(certificate_fingerprint)

    async def delete_identity(self, device_integration_id: str) -> None:
        self._enter("delete_identity", device_integration_id)
        if device_integration_id in self.attached.values():
            raise conflict("principals are still attached")
        self.identities.pop(device_integration_id, None)

    async def list_identity_certificates(self, device_integration_id: str) -> frozenset[str]:
        self._enter("list_identity_certificates", device_integration_id)
        return frozenset(
            fingerprint
            for fingerprint, owner in self.attached.items()
            if owner == device_integration_id
        )

    async def list_certificate_identities(self, certificate_fingerprint: str) -> frozenset[str]:
        self._enter("list_certificate_identities", certificate_fingerprint)
        owner = self.attached.get(certificate_fingerprint)
        return frozenset() if owner is None else frozenset({self.naming.identity_name(owner)})

    async def list_device_integration_ids(self) -> frozenset[str]:
        self._enter("list_device_integration_ids")
        return frozenset(self.identities)
