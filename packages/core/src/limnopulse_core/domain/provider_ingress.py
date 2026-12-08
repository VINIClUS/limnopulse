import base64
import binascii
import re
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from typing import Annotated, Final, Literal
from uuid import NAMESPACE_URL, uuid5

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from limnopulse_core.domain.ids import require_canonical_id
from limnopulse_core.domain.ingestion import MAX_INGEST_BODY_BYTES, IngressAdmissionDenied
from limnopulse_core.domain.telemetry_v2 import IntegrationId
from limnopulse_core.domain.v2_common import PROVIDER_KEY_PATTERN

PROVIDER_INGRESS_SCHEMA: Final = "provider-ingress@1"
PROVIDER_INGRESS_NAMESPACE = uuid5(NAMESPACE_URL, "limnopulse:provider-ingress@1")
MAX_CLIENT_ID_LENGTH = 128
MAX_PRINCIPAL_ID_LENGTH = 256
MAX_EPOCH_MILLISECONDS = 253_402_300_799_999
MAX_PAYLOAD_B64_LENGTH = 4 * -(-MAX_INGEST_BODY_BYTES // 3)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_THUMBPRINT = re.compile(r"[0-9a-f]{64}")
_PROVIDER_KEY = re.compile(PROVIDER_KEY_PATTERN)

ClientId = Annotated[str, Field(min_length=1, max_length=MAX_CLIENT_ID_LENGTH)]
PrincipalId = Annotated[str, Field(min_length=1, max_length=MAX_PRINCIPAL_ID_LENGTH)]
EpochMilliseconds = Annotated[int, Field(strict=True, ge=0, le=MAX_EPOCH_MILLISECONDS)]


class ProviderWireModel(BaseModel):
    model_config = ConfigDict(
        frozen=True, extra="forbid", validate_by_name=True, serialize_by_alias=True
    )


class ProviderStream(StrEnum):
    TELEMETRY = "telemetry"
    HEALTH = "health"


def epoch_milliseconds_to_datetime(value: int) -> datetime:
    return _EPOCH + timedelta(milliseconds=value)


def _decode_payload(value: str) -> bytes:
    try:
        decoded = base64.b64decode(value, validate=True)
    except binascii.Error as exc:
        raise ValueError("payload_b64 must be standard base64") from exc
    if base64.b64encode(decoded).decode("ascii") != value:
        raise ValueError("payload_b64 must be canonical base64")
    return decoded


def _require_payload(value: str) -> str:
    decoded = _decode_payload(value)
    if not decoded:
        raise ValueError("payload_b64 must not be empty")
    if len(decoded) > MAX_INGEST_BODY_BYTES:
        raise ValueError(f"the payload must be at most {MAX_INGEST_BODY_BYTES} bytes")
    return value


PayloadBase64 = Annotated[
    str, Field(min_length=4, max_length=MAX_PAYLOAD_B64_LENGTH), AfterValidator(_require_payload)
]


class ProviderIngressMessage(ProviderWireModel):
    schema_: Literal["provider-ingress@1"] = Field(default=PROVIDER_INGRESS_SCHEMA, alias="schema")
    payload_b64: PayloadBase64
    device_integration_id: IntegrationId
    stream: ProviderStream
    client_id: ClientId
    principal_id: PrincipalId
    received_at_ms: EpochMilliseconds

    def payload(self) -> bytes:
        return _decode_payload(self.payload_b64)

    def received_at(self) -> datetime:
        return epoch_milliseconds_to_datetime(self.received_at_ms)


def normalize_principal(principal_id: str) -> str | IngressAdmissionDenied:
    lowered = principal_id.lower()
    if principal_id.isascii() and _THUMBPRINT.fullmatch(lowered) is not None:
        return lowered
    return IngressAdmissionDenied.CREDENTIAL_MISMATCH


def provider_ingress_id(
    provider_key: str, device_integration_id: str, stream: ProviderStream, payload: bytes
) -> str:
    if _PROVIDER_KEY.fullmatch(provider_key) is None:
        raise ValueError("provider_key must match " + PROVIDER_KEY_PATTERN)
    require_canonical_id(device_integration_id, "di")
    name = f"{provider_key}:{device_integration_id}:{stream.value}:{sha256(payload).hexdigest()}"
    return f"ing_{uuid5(PROVIDER_INGRESS_NAMESPACE, name).hex}"
