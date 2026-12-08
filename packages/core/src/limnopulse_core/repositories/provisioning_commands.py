from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol, Self, runtime_checkable

from pydantic import model_validator

from limnopulse_core.domain.device_credentials import CredentialId
from limnopulse_core.domain.provisioning import (
    DecommissionCommand,
    EnrollCommand,
    ProvisioningCommandId,
    ProvisioningCommandKind,
    RotateCommand,
    parse_provisioning_command,
)
from limnopulse_core.domain.telemetry_v2 import IntegrationId
from limnopulse_core.domain.v2_common import (
    SafeId,
    Sha256Hex,
    V2VersionedEntity,
    ensure_status_transition,
)


class ProvisioningCommandStatus(StrEnum):
    ACCEPTED = "accepted"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    FENCED = "fenced"


PROVISIONING_COMMAND_TRANSITIONS: Mapping[
    ProvisioningCommandStatus, frozenset[ProvisioningCommandStatus]
] = MappingProxyType(
    {
        ProvisioningCommandStatus.ACCEPTED: frozenset(
            {
                ProvisioningCommandStatus.SUCCEEDED,
                ProvisioningCommandStatus.FAILED,
                ProvisioningCommandStatus.FENCED,
            }
        )
    }
)


def ensure_provisioning_command_transition(
    current: ProvisioningCommandStatus, target: ProvisioningCommandStatus
) -> None:
    ensure_status_transition(
        current, target, PROVISIONING_COMMAND_TRANSITIONS, entity="provisioning command"
    )


class ProvisioningCommandRecord(V2VersionedEntity):
    command_id: ProvisioningCommandId
    tenant_id: SafeId
    device_integration_id: IntegrationId
    kind: ProvisioningCommandKind
    credential_id: CredentialId | None = None
    replaces_credential_id: CredentialId | None = None
    request_sha256: Sha256Hex
    command_json: str
    status: ProvisioningCommandStatus = ProvisioningCommandStatus.ACCEPTED

    @model_validator(mode="after")
    def validate_command(self) -> Self:
        command = self.command()
        credential_id = None if isinstance(command, DecommissionCommand) else command.credential_id
        recorded = (
            self.command_id,
            self.tenant_id,
            self.device_integration_id,
            self.kind,
            self.credential_id,
        )
        carried = (
            command.command_id,
            command.tenant_id,
            command.device_integration_id,
            command.kind,
            credential_id,
        )
        if recorded != carried:
            raise ValueError("the record must match its provisioning command")
        if (self.kind is ProvisioningCommandKind.ROTATE) != (
            self.replaces_credential_id is not None
        ):
            raise ValueError("only a rotation names the credential it replaces")
        if self.replaces_credential_id == self.credential_id and self.credential_id is not None:
            raise ValueError("a rotation cannot replace its own credential")
        return self

    def command(self) -> EnrollCommand | RotateCommand | DecommissionCommand:
        return parse_provisioning_command(self.command_json)


@runtime_checkable
class ProvisioningCommandRepository(Protocol):
    async def get_provisioning_command(
        self, device_integration_id: str, command_id: str
    ) -> ProvisioningCommandRecord | None: ...

    async def settle_provisioning_command(
        self,
        device_integration_id: str,
        command_id: str,
        target: ProvisioningCommandStatus,
        *,
        at: datetime,
    ) -> ProvisioningCommandRecord: ...
