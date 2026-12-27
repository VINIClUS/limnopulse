import base64
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.domain.billing import EnforcementMode
from limnopulse_core.domain.device_credentials import CredentialStatus
from limnopulse_core.domain.ingestion import (
    MQTT_DIRECT_PROVIDER_KEY,
    IngressRecord,
)
from limnopulse_core.domain.integrations import DeviceIntegration, IntegrationAccount
from limnopulse_core.domain.provider_ingress import PROVIDER_INGRESS_SCHEMA
from limnopulse_core.domain.telemetry_v2 import CanonicalObservation
from limnopulse_core.repositories.device_credentials import CertificateBinding
from limnopulse_core.services.telemetry_v2_writes import ObservationWriteService
from limnopulse_core.services.trusted_mapping import (
    ProviderIngressMapping,
    TrustedMappingService,
    provider_identity_hash,
)
from limnopulse_workers.services.ingest_processor import (
    IngestMessageProcessor,
    ProviderIngress,
    RetryPolicy,
)
from limnopulse_workers.services.ingest_state import IngestStateService
from limnopulse_workers.services.suspension_gate import SuspensionGate
from limnopulse_workers.services.telemetry_normalizer import TelemetryNormalizer
from limnopulse_workers.services.telemetry_pipeline import TelemetryPipeline
from limnopulse_workers.telemetry_ingest_limits import DeviceIntegrationRateLimiter
from tests.contracts.m1_fakes import InMemoryM1Repositories
from tests.contracts.test_p2_acceptance_gate import seed_legacy_device
from tests.support.ingestion_contract_kits import (
    ACCOUNT,
    DEVICE,
    INTEGRATION,
    OTHER_DEVICE,
    OTHER_INTEGRATION,
    RECEIVED,
    TENANT,
    device_integration,
    integration_account,
)
from tests.support.ingestion_contract_kits import device as kit_device
from tests.support.ingestion_fakes import (
    FakeConsistentDeviceReader,
    FakeExternalIdentityResolver,
    FakeIngestStateRepository,
    FakeQuarantineRepository,
    FakeTrustedMapping,
    IngestionStore,
    KitSubject,
    RecordingTelemetryMetrics,
)
from tests.support.suspension_world import FakeEntitlements

ENVIRONMENT = "test"
NAMING = AwsIotThingNaming(ENVIRONMENT)
THING = NAMING.identity_name(INTEGRATION)
OTHER_THING = NAMING.identity_name(OTHER_INTEGRATION)
MQTT_IDENTITY_HASH = provider_identity_hash(NAMING, INTEGRATION)
OTHER_MQTT_IDENTITY_HASH = provider_identity_hash(NAMING, OTHER_INTEGRATION)
FINGERPRINT = "ab" * 32
OTHER_FINGERPRINT = "cd" * 32
CREDENTIAL_ID = "cred_" + "5" * 32
OTHER_CREDENTIAL_ID = "cred_" + "6" * 32
RECEIVED_MS = int(RECEIVED.timestamp() * 1000)
NOW = RECEIVED + timedelta(seconds=30)
POND = "pond-west"
OBSERVED_AT = "2026-10-30T11:59:00Z"
HALF = 0.5


def reading(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "metric_key": "water.temperature",
        "value": 27.5,
        "source_unit": "degC",
        "observed_at": OBSERVED_AT,
    }
    payload.update(overrides)
    return payload


def payload_bytes(document: object) -> bytes:
    if isinstance(document, bytes):
        return document
    return json.dumps(document, separators=(",", ":")).encode()


def provider_body(
    document: object = None,
    *,
    device_integration_id: str = INTEGRATION,
    stream: str = "telemetry",
    client_id: str | None = None,
    principal_id: str = FINGERPRINT,
    received_at_ms: int = RECEIVED_MS,
) -> str:
    payload = payload_bytes({"observations": [reading()]} if document is None else document)
    return json.dumps(
        {
            "schema": PROVIDER_INGRESS_SCHEMA,
            "payload_b64": base64.b64encode(payload).decode("ascii"),
            "device_integration_id": device_integration_id,
            "stream": stream,
            "client_id": NAMING.identity_name(device_integration_id)
            if client_id is None
            else client_id,
            "principal_id": principal_id,
            "received_at_ms": received_at_ms,
        }
    )


def ingress_record(body: str, *, attempt: int = 1) -> IngressRecord:
    return IngressRecord(body=body, attempt=attempt, received_at=RECEIVED)


def mqtt_account(**overrides: Any) -> IntegrationAccount:
    return integration_account(
        **{"provider_key": MQTT_DIRECT_PROVIDER_KEY, "display_name": "Direct MQTT", **overrides}
    )


def mqtt_integration(**overrides: Any) -> DeviceIntegration:
    return device_integration(
        **{
            "provider_key": MQTT_DIRECT_PROVIDER_KEY,
            "external_identity_hash": MQTT_IDENTITY_HASH,
            **overrides,
        }
    )


def binding(**overrides: Any) -> CertificateBinding:
    payload: dict[str, Any] = {
        "provider_key": MQTT_DIRECT_PROVIDER_KEY,
        "certificate_fingerprint": FINGERPRINT,
        "tenant_id": TENANT,
        "device_integration_id": INTEGRATION,
        "credential_id": CREDENTIAL_ID,
        "status": CredentialStatus.ENABLED,
    }
    payload.update(overrides)
    return CertificateBinding.model_validate(payload)


class StoreAccounts:
    def __init__(self, store: IngestionStore) -> None:
        self.store = store

    async def get_integration_account(
        self, tenant_id: str, integration_account_id: str
    ) -> IntegrationAccount | None:
        return self.store.get_integration_account(tenant_id, integration_account_id)


class RecordingWriter:
    def __init__(self) -> None:
        self.points: list[CanonicalObservation] = []
        self.before_write: Callable[[], None] | None = None

    async def write_observations(self, observations: Sequence[CanonicalObservation]) -> None:
        if self.before_write is not None:
            hook, self.before_write = self.before_write, None
            hook()
        self.points.extend(observations)


class SteppingClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@dataclass
class ProviderWorld:
    subject: KitSubject
    repos: InMemoryM1Repositories
    writer: RecordingWriter
    metrics: RecordingTelemetryMetrics
    mapping: ProviderIngressMapping
    processor: IngestMessageProcessor
    monotonic: SteppingClock
    entitlements: FakeEntitlements
    clock: list[datetime] = field(default_factory=lambda: [NOW])

    @property
    def store(self) -> IngestionStore:
        return self.subject.store

    @property
    def quarantine_rows(self) -> list[Any]:
        return list(self.store.quarantine.values())

    def count(self, name: str, **labels: str) -> float:
        return sum(
            record["value"]
            for record in self.metrics.records
            if record["metric"] == name and record["labels"] == labels
        )

    def set_binding(self, **overrides: Any) -> None:
        current = binding(**overrides)
        self.store.certificate_bindings[(current.provider_key, current.certificate_fingerprint)] = (
            current
        )

    def set_integration(self, **overrides: Any) -> None:
        current = mqtt_integration(**overrides)
        self.store.device_integrations[(current.tenant_id, current.device_integration_id)] = current
        self.store.external_ids[(current.provider_key, current.external_identity_hash)] = (
            current.tenant_id,
            current.device_integration_id,
        )


def build_provider_ingress(
    subject: KitSubject,
    repos: InMemoryM1Repositories,
    *,
    capacity: int = 1_000,
    per_minute: int = 60_000,
    monotonic: Callable[[], float] | None = None,
    bindings: Any = None,
) -> ProviderIngress:
    return ProviderIngress(
        mapping=ProviderIngressMapping(
            naming=NAMING,
            resolver=FakeExternalIdentityResolver(subject.store),
            integrations=StoreAccounts(subject.store),
            devices=FakeConsistentDeviceReader(subject.store),
            components=repos,
            bindings=FakeIngestStateRepository(subject.store) if bindings is None else bindings,
        ),
        limiter=DeviceIntegrationRateLimiter(
            capacity=capacity, per_minute=per_minute, max_keys=100
        ),
        monotonic=SteppingClock() if monotonic is None else monotonic,
    )


async def make_provider_world(
    *,
    random: Callable[[], float] = lambda: HALF,
    capacity: int = 1_000,
    per_minute: int = 60_000,
    with_binding: bool = True,
    production_fence: bool = False,
    enforcement: EnforcementMode = EnforcementMode.AUDIT,
) -> ProviderWorld:
    entitlements = FakeEntitlements()
    subject = KitSubject(
        mapping=lambda s: FakeTrustedMapping(s.store),
        quarantine=lambda s: FakeQuarantineRepository(s.store),
        state=lambda s: FakeIngestStateRepository(s.store),
    )
    subject.set_now(NOW)
    await subject.seed_account(mqtt_account())
    await subject.seed_device_integration(mqtt_integration())
    await subject.seed_device(kit_device())
    await subject.seed_device(kit_device(device_id=OTHER_DEVICE))
    repos = InMemoryM1Repositories(clock=lambda: NOW)
    await seed_legacy_device(repos, tenant_id=TENANT, device_id=DEVICE, pond_id=POND)
    await seed_legacy_device(repos, tenant_id=TENANT, device_id=OTHER_DEVICE, pond_id=POND)
    writer = RecordingWriter()
    metrics = RecordingTelemetryMetrics()
    clock: list[datetime] = [NOW]
    mapping = ProviderIngressMapping(
        naming=NAMING,
        resolver=FakeExternalIdentityResolver(subject.store),
        integrations=StoreAccounts(subject.store),
        devices=FakeConsistentDeviceReader(subject.store),
        components=repos,
        bindings=subject.state,
    )
    monotonic = SteppingClock()
    trusted = (
        TrustedMappingService(
            resolver=FakeExternalIdentityResolver(subject.store),
            integrations=StoreAccounts(subject.store),
            devices=FakeConsistentDeviceReader(subject.store),
        )
        if production_fence
        else subject.mapping
    )
    processor = IngestMessageProcessor(
        mapping=trusted,
        pipeline=TelemetryPipeline(
            normalizer=TelemetryNormalizer(
                components=repos, deployments=repos, clock=lambda: clock[0]
            ),
            write_service=ObservationWriteService(writer=writer),
        ),
        quarantine=subject.quarantine,
        state=IngestStateService(subject.state, clock=lambda: clock[0]),
        metrics=metrics,
        clock=lambda: clock[0],
        provider=ProviderIngress(
            mapping=mapping,
            limiter=DeviceIntegrationRateLimiter(
                capacity=capacity, per_minute=per_minute, max_keys=100
            ),
            monotonic=monotonic,
        ),
        suspension=SuspensionGate(entitlements, enforcement),
        retry=RetryPolicy(base=30, cap=900, random=random),
    )
    world = ProviderWorld(
        subject, repos, writer, metrics, mapping, processor, monotonic, entitlements, clock
    )
    if with_binding:
        world.set_binding()
    return world


__all__ = [
    "ACCOUNT",
    "CREDENTIAL_ID",
    "DEVICE",
    "ENVIRONMENT",
    "FINGERPRINT",
    "INTEGRATION",
    "MQTT_IDENTITY_HASH",
    "NAMING",
    "NOW",
    "OTHER_CREDENTIAL_ID",
    "OTHER_FINGERPRINT",
    "OTHER_INTEGRATION",
    "OTHER_MQTT_IDENTITY_HASH",
    "OTHER_THING",
    "RECEIVED_MS",
    "TENANT",
    "THING",
    "ProviderWorld",
    "binding",
    "build_provider_ingress",
    "ingress_record",
    "make_provider_world",
    "mqtt_account",
    "mqtt_integration",
    "payload_bytes",
    "provider_body",
    "reading",
]
