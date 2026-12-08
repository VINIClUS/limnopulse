import base64
import re
from datetime import UTC, datetime, timedelta
from functools import cache
from hashlib import sha256

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, rsa
from cryptography.x509.oid import NameOID

PrivateKey = rsa.RSAPrivateKey | ec.EllipticCurvePrivateKey | ed25519.Ed25519PrivateKey

_CURVES: dict[str, ec.EllipticCurve] = {
    "secp256r1": ec.SECP256R1(),
    "secp384r1": ec.SECP384R1(),
    "secp521r1": ec.SECP521R1(),
    "secp256k1": ec.SECP256K1(),
}
_SUBJECT = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "limnopulse-device")])
_NOT_BEFORE = datetime(2026, 1, 1, tzinfo=UTC)


@cache
def rsa_key(bits: int) -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=bits)


@cache
def ec_key(curve: str) -> ec.EllipticCurvePrivateKey:
    return ec.generate_private_key(_CURVES[curve])


@cache
def ed25519_key() -> ed25519.Ed25519PrivateKey:
    return ed25519.Ed25519PrivateKey.generate()


def _algorithm(key: PrivateKey) -> hashes.SHA256 | None:
    return None if isinstance(key, ed25519.Ed25519PrivateKey) else hashes.SHA256()


@cache
def csr_pem(key: PrivateKey) -> str:
    request = (
        x509.CertificateSigningRequestBuilder().subject_name(_SUBJECT).sign(key, _algorithm(key))
    )
    return request.public_bytes(serialization.Encoding.PEM).decode("ascii")


@cache
def csr_pem_with_names(key: PrivateKey, count: int) -> str:
    names = [x509.DNSName(f"device-{index:04d}.example.invalid") for index in range(count)]
    request = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(_SUBJECT)
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .sign(key, _algorithm(key))
    )
    return request.public_bytes(serialization.Encoding.PEM).decode("ascii")


@cache
def certificate_pem(key: PrivateKey) -> str:
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_SUBJECT)
        .issuer_name(_SUBJECT)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(_NOT_BEFORE)
        .not_valid_after(_NOT_BEFORE + timedelta(days=365))
        .sign(key, _algorithm(key))
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def private_key_pem(key: PrivateKey) -> str:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("ascii")


def spki_sha256(key: PrivateKey) -> str:
    spki = key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return sha256(spki).hexdigest()


def pem_der(pem: str) -> bytes:
    body = re.sub(r"-----[A-Z ]+-----", "", pem)
    return base64.b64decode("".join(body.split()))


def der_pem(der: bytes, label: str) -> str:
    encoded = base64.b64encode(der).decode("ascii")
    lines = [encoded[index : index + 64] for index in range(0, len(encoded), 64)]
    return f"-----BEGIN {label}-----\n" + "\n".join(lines) + f"\n-----END {label}-----\n"


def with_tampered_signature(pem: str) -> str:
    der = bytearray(pem_der(pem))
    der[-1] ^= 0x01
    return der_pem(bytes(der), "CERTIFICATE REQUEST")
