from datetime import datetime, timedelta
from itertools import count
from typing import Any

from limnopulse_core.domain.device_credentials import DeviceCredential
from limnopulse_core.domain.integrations import DeviceIntegration
from limnopulse_core.domain.provisioning import ConnectionEvent
from limnopulse_core.repositories.device_credentials import CredentialTransition
from limnopulse_core.repositories.provisioning_commands import ProvisioningCommandRecord
from limnopulse_core.services.device_provisioning import (
    DeviceProvisioningService,
    TransitionOutcome,
)
from limnopulse_workers.services.provisioning_flows import ProvisioningFlows
from tests.support.device_identity_fakes import FakeIdentityProvider
from tests.support.device_provisioning_contract_kits import (
    INTEGRATION,
    NOW,
    credential_id,
    decommission_command,
    enroll_command,
    integration,
    rotate_command,
)
from tests.support.device_provisioning_fakes import FakeProvisioningStore

IN_FLIGHT_TIMEOUT = timedelta(hours=72)


class JournalingStore(FakeProvisioningStore):
    def __init__(self, journal: list[str]) -> None:
        super().__init__()
        self.journal = journal

    async def apply_credential_transition(self, transition: CredentialTransition) -> None:
        await super().apply_credential_transition(transition)
        for change in transition.changes:
            self.journal.append(
                f"store:{change.updated.credential_id}:{change.updated.status.value}"
            )


class ProvisioningWorld:
    def __init__(self, *, provider: Any = None, timeout: timedelta = IN_FLIGHT_TIMEOUT) -> None:
        self.journal: list[str] = []
        self.now = NOW
        self.store = JournalingStore(self.journal)
        events = count(1)
        self.service = DeviceProvisioningService(
            self.store,
            clock=lambda: self.now,
            event_id_factory=lambda: f"audit_{next(events):032x}",
        )
        self.provider = FakeIdentityProvider(journal=self.journal) if provider is None else provider
        self.naming = FakeIdentityProvider().naming
        self.timeout = timeout
        self.flows = self.restarted_flows()

    def restarted_flows(self) -> ProvisioningFlows:
        return ProvisioningFlows(
            self.service,
            self.provider,
            self.naming,
            cursors=self.store,
            in_flight_timeout=self.timeout,
        )

    def advance(self, delta: timedelta) -> None:
        self.now = self.now + delta

    async def seed(self, **overrides: Any) -> DeviceIntegration:
        target = integration(**overrides)
        await self.store.seed_device_integration(target)
        return target

    async def enroll(self, *, number: int = 1, key: int = 0) -> ProvisioningCommandRecord:
        return await self.service.record_enrollment(
            enroll_command(number, credential_number=number, key=key)
        )

    async def rotate(
        self, *, number: int, key: int, replaces: int = 1
    ) -> ProvisioningCommandRecord:
        return await self.service.record_rotation(
            rotate_command(number, credential_number=number, key=key),
            replaces_credential_id=credential_id(replaces),
        )

    async def decommission(self, *, number: int = 9) -> ProvisioningCommandRecord:
        current = await self.integration()
        return await self.service.commit_decommission(
            decommission_command(number), expected_version=current.version
        )

    async def integration(self) -> DeviceIntegration:
        stored = await self.store.get_device_integration("tenant-a", INTEGRATION)
        assert stored is not None
        return stored

    async def credential(self, number: int) -> DeviceCredential:
        stored = await self.store.get_device_credential(INTEGRATION, credential_id(number))
        assert stored is not None
        return stored

    async def command(self, record: ProvisioningCommandRecord) -> ProvisioningCommandRecord:
        stored = await self.store.get_provisioning_command(
            record.device_integration_id, record.command_id
        )
        assert stored is not None
        return stored

    def event(
        self,
        fingerprint: str,
        *,
        device_integration_id: str = INTEGRATION,
        event_type: str = "connected",
        at: datetime | None = None,
    ) -> ConnectionEvent:
        moment = self.now if at is None else at
        return ConnectionEvent.model_validate(
            {
                "schema": "connection-event@1",
                "client_id": self.naming.identity_name(device_integration_id),
                "principal_id": fingerprint,
                "event_type": event_type,
                "occurred_at_ms": int(moment.timestamp() * 1000),
                "session_id": "session-1",
            }
        )

    async def connect(self, fingerprint: str, *, redelivered: bool = False) -> TransitionOutcome:
        return await self.flows.activate(self.event(fingerprint), redelivered=redelivered)

    async def enabled(self, *, number: int = 1, key: int = 0) -> DeviceCredential:
        await self.seed()
        record = await self.enroll(number=number, key=key)
        await self.flows.run_command(record)
        issued = await self.credential(number)
        assert issued.certificate_fingerprint is not None
        assert await self.connect(issued.certificate_fingerprint) is TransitionOutcome.APPLIED
        return await self.credential(number)
