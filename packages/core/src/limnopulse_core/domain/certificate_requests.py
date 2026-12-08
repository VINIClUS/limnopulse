import base64
import binascii
import re
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256

from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from limnopulse_core.domain.provider_details import names_private_key

MAX_CSR_PEM_BYTES = 4096
MAX_CERTIFICATE_PEM_BYTES = 8192
MIN_RSA_KEY_BITS = 2048
ALLOWED_EC_CURVES = frozenset({"secp256r1", "secp384r1", "secp521r1"})

_REQUEST_LABEL = "CERTIFICATE REQUEST"
_CERTIFICATE_LABEL = "CERTIFICATE"


class CsrRejection(StrEnum):
    TOO_LARGE = "too_large"
    PRIVATE_KEY = "private_key"
    NOT_A_SINGLE_REQUEST = "not_a_single_request"
    MALFORMED = "malformed"
    SIGNATURE_INVALID = "signature_invalid"
    KEY_NOT_ALLOWED = "key_not_allowed"


class CertificateRequestRejected(ValueError):
    def __init__(self, reason: CsrRejection) -> None:
        super().__init__(reason.value)
        self.reason = reason


@dataclass(frozen=True)
class VerifiedCertificateRequest:
    pem: str
    public_key_sha256: str


def _framing(label: str) -> re.Pattern[str]:
    return re.compile(
        rf"-----BEGIN {label}-----\r?\n(?P<body>[^-]+\n)-----END {label}-----(?:\r?\n)?"
    )


_REQUEST_FRAME = _framing(_REQUEST_LABEL)
_CERTIFICATE_FRAME = _framing(_CERTIFICATE_LABEL)


def _single_block(text: str, frame: re.Pattern[str]) -> str | None:
    match = frame.fullmatch(text)
    return None if match is None else match.group("body")


def _strict_der(body: str) -> bytes | None:
    try:
        return base64.b64decode("".join(body.split()), validate=True)
    except (binascii.Error, ValueError):
        return None


def _key_allowed(public_key: object) -> bool:
    if isinstance(public_key, rsa.RSAPublicKey):
        return public_key.key_size >= MIN_RSA_KEY_BITS
    if isinstance(public_key, ec.EllipticCurvePublicKey):
        return public_key.curve.name in ALLOWED_EC_CURVES
    return False


def _spki_sha256(public_key: rsa.RSAPublicKey | ec.EllipticCurvePublicKey) -> str:
    spki = public_key.public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return sha256(spki).hexdigest()


def _parse_request(der: bytes) -> x509.CertificateSigningRequest:
    try:
        request = x509.load_der_x509_csr(der)
    except ValueError as exc:
        raise CertificateRequestRejected(CsrRejection.MALFORMED) from exc
    if request.public_bytes(serialization.Encoding.DER) != der:
        raise CertificateRequestRejected(CsrRejection.MALFORMED)
    return request


def verify_certificate_request(pem: str) -> VerifiedCertificateRequest:
    if len(pem.encode("utf-8")) > MAX_CSR_PEM_BYTES:
        raise CertificateRequestRejected(CsrRejection.TOO_LARGE)
    if names_private_key(pem):
        raise CertificateRequestRejected(CsrRejection.PRIVATE_KEY)
    body = _single_block(pem, _REQUEST_FRAME)
    if body is None:
        raise CertificateRequestRejected(CsrRejection.NOT_A_SINGLE_REQUEST)
    der = _strict_der(body)
    if der is None:
        raise CertificateRequestRejected(CsrRejection.MALFORMED)
    request = _parse_request(der)
    try:
        public_key = request.public_key()
    except (ValueError, UnsupportedAlgorithm) as exc:
        raise CertificateRequestRejected(CsrRejection.KEY_NOT_ALLOWED) from exc
    if not isinstance(public_key, rsa.RSAPublicKey | ec.EllipticCurvePublicKey) or not (
        _key_allowed(public_key)
    ):
        raise CertificateRequestRejected(CsrRejection.KEY_NOT_ALLOWED)
    if not request.is_signature_valid:
        raise CertificateRequestRejected(CsrRejection.SIGNATURE_INVALID)
    return VerifiedCertificateRequest(pem=pem, public_key_sha256=_spki_sha256(public_key))


def require_public_certificate(pem: str) -> str:
    if len(pem.encode("utf-8")) > MAX_CERTIFICATE_PEM_BYTES:
        raise ValueError(f"certificate_pem must be at most {MAX_CERTIFICATE_PEM_BYTES} bytes")
    if names_private_key(pem):
        raise ValueError("certificate_pem must not hold key material")
    body = _single_block(pem, _CERTIFICATE_FRAME)
    der = None if body is None else _strict_der(body)
    if der is None:
        raise ValueError("certificate_pem must be exactly one PEM CERTIFICATE block")
    try:
        certificate = x509.load_der_x509_certificate(der)
    except ValueError as exc:
        raise ValueError("certificate_pem must hold a valid X.509 certificate") from exc
    if certificate.public_bytes(serialization.Encoding.DER) != der:
        raise ValueError("certificate_pem must hold a valid X.509 certificate")
    return pem
