import json
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Final, Literal, Self
from uuid import uuid4

from pydantic import AfterValidator, Field, TypeAdapter, model_validator

from limnopulse_core.domain.certificate_requests import verify_certificate_request
from limnopulse_core.domain.device_credentials import CredentialId
from limnopulse_core.domain.provider_audit import ProviderAuditActor, UtcDatetime
from limnopulse_core.domain.provider_ingress import (
    ClientId,
    EpochMilliseconds,
    PrincipalId,
    ProviderWireModel,
    epoch_milliseconds_to_datetime,
)
from limnopulse_core.domain.telemetry_v2 import IntegrationId, canonical_id_validator
from limnopulse_core.domain.v2_common import SafeId, format_utc_timestamp

PROVISIONING_COMMAND_SCHEMA: Final = "provisioning-command@1"
CONNECTION_EVENT_SCHEMA: Final = "connection-event@1"
MAX_PROVISIONING_COMMAND_BYTES = 4096
MAX_SESSION_ID_LENGTH = 128
COMMAND_ID_PREFIX = "cmd"

ProvisioningCommandId = Annotated[str, canonical_id_validator(COMMAND_ID_PREFIX)]
SessionId = Annotated[str, Field(min_length=1, max_length=MAX_SESSION_ID_LENGTH)]


def _verified_request(pem: str) -> str:
    return verify_certificate_request(pem).pem


CertificateRequestPem = Annotated[str, AfterValidator(_verified_request)]


class ProvisioningCommandKind(StrEnum):
    ENROLL = "enroll"
    ROTATE = "rotate"
    DECOMMISSION = "decommission"


class ProvisioningCommandBase(ProviderWireModel):
    schema_: Literal["provisioning-command@1"] = Field(
        default=PROVISIONING_COMMAND_SCHEMA, alias="schema"
    )
    command_id: ProvisioningCommandId
    tenant_id: SafeId
    device_integration_id: IntegrationId
    requested_by: ProviderAuditActor
    requested_at: UtcDatetime

    def to_json(self) -> str:
        payload = self.model_dump(mode="json", by_alias=True)
        payload["requested_at"] = format_utc_timestamp(self.requested_at)
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False)

    @model_validator(mode="after")
    def validate_wire_size(self) -> Self:
        if len(self.to_json().encode("utf-8")) > MAX_PROVISIONING_COMMAND_BYTES:
            raise ValueError(
                f"a provisioning command must be at most {MAX_PROVISIONING_COMMAND_BYTES} bytes"
            )
        return self


class EnrollCommand(ProvisioningCommandBase):
    kind: Literal[ProvisioningCommandKind.ENROLL] = ProvisioningCommandKind.ENROLL
    credential_id: CredentialId
    csr_pem: CertificateRequestPem


class RotateCommand(ProvisioningCommandBase):
    kind: Literal[ProvisioningCommandKind.ROTATE] = ProvisioningCommandKind.ROTATE
    credential_id: CredentialId
    csr_pem: CertificateRequestPem


class DecommissionCommand(ProvisioningCommandBase):
    kind: Literal[ProvisioningCommandKind.DECOMMISSION] = ProvisioningCommandKind.DECOMMISSION


ProvisioningCommand = Annotated[
    EnrollCommand | RotateCommand | DecommissionCommand, Field(discriminator="kind")
]
_PROVISIONING_COMMAND: TypeAdapter[EnrollCommand | RotateCommand | DecommissionCommand] = (
    TypeAdapter(ProvisioningCommand)
)


def new_provisioning_command_id() -> str:
    return f"{COMMAND_ID_PREFIX}_{uuid4().hex}"


def parse_provisioning_command(
    body: str | bytes,
) -> EnrollCommand | RotateCommand | DecommissionCommand:
    raw = body.encode("utf-8") if isinstance(body, str) else body
    if len(raw) > MAX_PROVISIONING_COMMAND_BYTES:
        raise ValueError(
            f"a provisioning command must be at most {MAX_PROVISIONING_COMMAND_BYTES} bytes"
        )
    return _PROVISIONING_COMMAND.validate_json(raw)


class ConnectionEventType(StrEnum):
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"


class ConnectionEvent(ProviderWireModel):
    schema_: Literal["connection-event@1"] = Field(default=CONNECTION_EVENT_SCHEMA, alias="schema")
    client_id: ClientId
    principal_id: PrincipalId
    event_type: ConnectionEventType
    occurred_at_ms: EpochMilliseconds
    session_id: SessionId

    def occurred_at(self) -> datetime:
        return epoch_milliseconds_to_datetime(self.occurred_at_ms)
