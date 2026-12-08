import base64
import json
import re
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming
from limnopulse_core.adapters.dynamodb_v2 import external_identity_hash
from limnopulse_core.domain.devices_v2 import DeviceStatus
from limnopulse_core.domain.ids import default_component_id_for_legacy_device
from limnopulse_core.domain.ingestion import (
    MAX_INGEST_DISTINCT_COMPONENTS,
    MQTT_DIRECT_PROVIDER_KEY,
    PROVIDER_PENDING_ACTIVATION_WINDOW,
    PROVIDER_PENDING_MAX_RECEIVES,
    PROVIDER_PENDING_RETRY_FLOOR_SECONDS,
    BoundCredential,
    IngressAdmissionDenied,
    IngressFailureCategory,
    IngressFence,
    IngressFenceReason,
    ProviderAdmitted,
    ProviderObservationBatch,
    ProviderPayloadRejection,
    ProviderPending,
    ProviderRejected,
    QuarantineEntryKind,
    TrustedIngress,
    carries_ownership_field,
)
from limnopulse_core.domain.integrations import (
    DeviceIntegration,
    DeviceIntegrationStatus,
    IntegrationAccountStatus,
)
from limnopulse_core.domain.provider_ingress import (
    ProviderIngressMessage,
    ProviderStream,
    provider_ingress_id,
)
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.repositories.ingestion import (
    ExternalIdentityResolver,
    ProviderCredentialReader,
)
from limnopulse_core.services.trusted_mapping import (
    ProviderIngressMapping,
    provider_identity_hash,
)
from limnopulse_workers.telemetry_ingest_limits import DeviceIntegrationRateLimiter
from tests.support.ingestion_contract_kits import (
    DEFAULT_COMPONENT,
    OTHER_DEVICE,
    OTHER_TENANT,
    TENANT,
)
from tests.support.provider_ingress_world import (
    ACCOUNT,
    DEVICE,
    FINGERPRINT,
    INTEGRATION,
    MQTT_IDENTITY_HASH,
    NOW,
    OTHER_CREDENTIAL_ID,
    OTHER_FINGERPRINT,
    OTHER_INTEGRATION,
    OTHER_MQTT_IDENTITY_HASH,
    OTHER_THING,
    RECEIVED_MS,
    THING,
    ProviderWorld,
    make_provider_world,
    mqtt_account,
    payload_bytes,
    provider_body,
    queue_message,
    reading,
)

pytestmark = pytest.mark.asyncio

IAM_USER_PRINCIPAL = "AIDAJQABLZS4A3QDU576Q"
IAM_ROLE_SESSION_PRINCIPAL = "AROAJQABLZS4A3QDU576Q:device-session"
SIGV4_COGNITO_PRINCIPAL = "us-east-1:0b2d6c3a-1c4e-4f33-9f0e-6b1f7d3c2a10"
CERTIFICATE_ARN_PRINCIPAL = f"arn:aws:iot:us-east-1:123456789012:cert/{FINGERPRINT}"


def message(document: object = None, **overrides: Any) -> ProviderIngressMessage:
    return ProviderIngressMessage.model_validate_json(provider_body(document, **overrides))


async def admit(world: ProviderWorld, document: object = None, **overrides: Any) -> Any:
    return await world.mapping.admit(message(document, **overrides))


def denial(world: ProviderWorld, reason: IngressAdmissionDenied) -> float:
    return world.count("ingest_admission_denied_total", reason=reason.value)


def assert_nothing_stored(world: ProviderWorld) -> None:
    store = world.store
    assert world.quarantine_rows == []
    assert store.component_states == {}
    assert store.device_states == {}
    assert store.connector_health == {}
    assert store.completions == {}
    assert world.writer.points == []


async def test_the_global_identity_is_derived_from_the_generated_id_through_the_naming() -> None:
    naming = AwsIotThingNaming("test")

    assert provider_identity_hash(naming, INTEGRATION) == external_identity_hash(
        MQTT_DIRECT_PROVIDER_KEY, f"lp-test-{INTEGRATION}"
    )
    assert provider_identity_hash(naming, INTEGRATION) == MQTT_IDENTITY_HASH
    assert provider_identity_hash(AwsIotThingNaming("cloud"), INTEGRATION) != MQTT_IDENTITY_HASH
    assert provider_identity_hash(naming, OTHER_INTEGRATION) == OTHER_MQTT_IDENTITY_HASH
    with pytest.raises(ValueError):
        provider_identity_hash(naming, "sensor-01")


async def test_a_matching_enabled_credential_is_admitted_with_the_trusted_mapping() -> None:
    world = await make_provider_world()
    document = {"observations": [reading()]}

    admission = await admit(world, document, principal_id=FINGERPRINT.upper())

    assert isinstance(admission, ProviderAdmitted)
    envelope = admission.envelope
    assert envelope.ingress_id == provider_ingress_id(
        MQTT_DIRECT_PROVIDER_KEY, INTEGRATION, ProviderStream.TELEMETRY, payload_bytes(document)
    )
    assert envelope.source_type == SourceType.MQTT
    assert int(envelope.received_at.timestamp() * 1000) == RECEIVED_MS
    assert (envelope.tenant_id, envelope.integration_account_id, envelope.device_id) == (
        TENANT,
        ACCOUNT,
        DEVICE,
    )
    assert envelope.provider_key == MQTT_DIRECT_PROVIDER_KEY
    assert envelope.external_identity_hash == MQTT_IDENTITY_HASH
    assert envelope.device_integration_id == INTEGRATION
    assert [item.component_id for item in envelope.observations] == [DEFAULT_COMPONENT]
    assert admission.trusted.context.source_type == SourceType.MQTT
    assert admission.trusted.context.tenant_id == TENANT
    assert admission.certificate.certificate_fingerprint == FINGERPRINT
    assert admission.certificate.device_integration_id == INTEGRATION
    assert admission.certificate.provider_key == MQTT_DIRECT_PROVIDER_KEY


@pytest.mark.parametrize(
    "client_id",
    [OTHER_THING, INTEGRATION, f"lp-cloud-{INTEGRATION}", THING.upper(), THING + "-x"],
    ids=["other-thing", "bare-id", "other-environment", "upper-case", "suffixed"],
)
async def test_step_1_a_client_id_that_is_not_the_topic_thing_is_rejected(client_id: str) -> None:
    world = await make_provider_world()
    world.subject.fail_next("resolve_external_identity", RuntimeError("must not be read"))

    admission = await admit(world, client_id=client_id)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.INTEGRATION_MISMATCH)


async def test_step_2_an_identity_without_a_global_hash_row_is_unresolved() -> None:
    world = await make_provider_world()
    world.store.external_ids.clear()

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.IDENTITY_UNRESOLVED)


async def test_step_2_an_identity_taken_from_user_input_never_resolves() -> None:
    world = await make_provider_world()
    user_hash = external_identity_hash(MQTT_DIRECT_PROVIDER_KEY, "sensor-01")
    world.store.external_ids.clear()
    world.set_integration(external_identity_hash=user_hash)
    world.store.external_ids.pop((MQTT_DIRECT_PROVIDER_KEY, MQTT_IDENTITY_HASH), None)

    admission = await admit(world, {"observations": [reading()], "external_device_id": "x"})

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.IDENTITY_UNRESOLVED)


async def test_step_3_an_identity_that_resolves_to_another_integration_is_a_mismatch() -> None:
    world = await make_provider_world()
    world.set_integration(
        device_integration_id=OTHER_INTEGRATION,
        device_id=OTHER_DEVICE,
        external_identity_hash=MQTT_IDENTITY_HASH,
    )

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.INTEGRATION_MISMATCH)


async def test_step_3_a_non_mqtt_integration_is_a_mismatch() -> None:
    world = await make_provider_world()
    world.store.device_integrations.clear()
    world.store.external_ids.clear()
    world.set_integration(provider_key="https_direct")
    world.store.external_ids[(MQTT_DIRECT_PROVIDER_KEY, MQTT_IDENTITY_HASH)] = (
        TENANT,
        INTEGRATION,
    )

    admission = await admit(world)

    assert isinstance(admission, ProviderRejected)
    assert admission.reason in {
        IngressAdmissionDenied.IDENTITY_UNRESOLVED,
        IngressAdmissionDenied.INTEGRATION_MISMATCH,
    }


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (
            {"integration": {"status": DeviceIntegrationStatus.DECOMMISSIONED}},
            IngressAdmissionDenied.INTEGRATION_INACTIVE,
        ),
        (
            {"integration": {"status": DeviceIntegrationStatus.PROVISIONING}},
            IngressAdmissionDenied.INTEGRATION_INACTIVE,
        ),
        (
            {"integration": {"status": DeviceIntegrationStatus.ERROR}},
            IngressAdmissionDenied.INTEGRATION_INACTIVE,
        ),
        (
            {"account": {"status": IntegrationAccountStatus.REVOKED}},
            IngressAdmissionDenied.ACCOUNT_INACTIVE,
        ),
        (
            {"account": {"status": IntegrationAccountStatus.PENDING}},
            IngressAdmissionDenied.ACCOUNT_INACTIVE,
        ),
        ({"account": {"provider_key": "https_direct"}}, IngressAdmissionDenied.ACCOUNT_INACTIVE),
        ({"account": None}, IngressAdmissionDenied.ACCOUNT_INACTIVE),
        ({"device": {"status": DeviceStatus.SUSPENDED}}, IngressAdmissionDenied.DEVICE_INACTIVE),
        (
            {"device": {"status": DeviceStatus.DECOMMISSIONED}},
            IngressAdmissionDenied.DEVICE_INACTIVE,
        ),
        ({"device": None}, IngressAdmissionDenied.DEVICE_INACTIVE),
    ],
    ids=[
        "integration-decommissioned",
        "integration-provisioning",
        "integration-error",
        "account-revoked",
        "account-pending",
        "account-https",
        "account-missing",
        "device-suspended",
        "device-decommissioned",
        "device-missing",
    ],
)
async def test_step_3_the_integration_account_and_device_must_be_active(
    change: dict[str, Any], reason: IngressAdmissionDenied
) -> None:
    world = await make_provider_world()
    store = world.store
    if "integration" in change:
        world.set_integration(**change["integration"])
    if "account" in change:
        current = store.accounts[(TENANT, ACCOUNT)]
        if change["account"] is None:
            del store.accounts[(TENANT, ACCOUNT)]
        else:
            store.accounts[(TENANT, ACCOUNT)] = current.model_copy(update=change["account"])
    if "device" in change:
        current_device = store.devices[(TENANT, DEVICE)]
        if change["device"] is None:
            del store.devices[(TENANT, DEVICE)]
        else:
            store.devices[(TENANT, DEVICE)] = current_device.model_copy(update=change["device"])

    admission = await admit(world)

    assert admission == ProviderRejected(reason=reason)


@pytest.mark.parametrize(
    "principal",
    [
        IAM_USER_PRINCIPAL,
        IAM_ROLE_SESSION_PRINCIPAL,
        SIGV4_COGNITO_PRINCIPAL,
        CERTIFICATE_ARN_PRINCIPAL,
        FINGERPRINT[:63],
        FINGERPRINT + "0",
        f" {FINGERPRINT}",
    ],
    ids=["iam-user", "iam-role-session", "sigv4-cognito", "cert-arn", "63-hex", "65-hex", "space"],
)
async def test_step_4_a_non_thumbprint_principal_is_a_credential_mismatch(principal: str) -> None:
    world = await make_provider_world()

    admission = await admit(world, principal_id=principal)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.CREDENTIAL_MISMATCH)


async def test_step_4_an_unknown_certificate_is_a_credential_mismatch() -> None:
    world = await make_provider_world()

    admission = await admit(world, principal_id=OTHER_FINGERPRINT)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.CREDENTIAL_MISMATCH)


async def test_step_4_a_principal_of_another_integration_is_rejected_as_spoofing() -> None:
    world = await make_provider_world()
    world.set_binding(
        certificate_fingerprint=OTHER_FINGERPRINT,
        device_integration_id=OTHER_INTEGRATION,
        credential_id=OTHER_CREDENTIAL_ID,
    )

    admission = await admit(world, principal_id=OTHER_FINGERPRINT)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.CREDENTIAL_MISMATCH)


async def test_step_4_a_principal_bound_in_another_tenant_is_rejected() -> None:
    world = await make_provider_world()
    world.set_binding(tenant_id=OTHER_TENANT)

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.CREDENTIAL_MISMATCH)


@pytest.mark.parametrize("status", ["disabled", "revoked"])
async def test_step_4_a_credential_that_is_not_enabled_is_inactive(status: str) -> None:
    world = await make_provider_world()
    world.set_binding(status=status)

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.CREDENTIAL_INACTIVE)


@pytest.mark.parametrize(
    "integration_status",
    [
        DeviceIntegrationStatus.PROVISIONING,
        DeviceIntegrationStatus.ACTIVE,
        DeviceIntegrationStatus.ERROR,
    ],
)
async def test_an_issued_credential_of_the_topic_thing_is_pending(
    integration_status: DeviceIntegrationStatus,
) -> None:
    world = await make_provider_world()
    world.set_integration(status=integration_status)
    world.set_binding(status="issued")

    admission = await admit(world)

    assert isinstance(admission, ProviderPending)


async def test_an_issued_credential_of_another_thing_is_not_pending() -> None:
    world = await make_provider_world()
    world.set_integration(status=DeviceIntegrationStatus.PROVISIONING)
    world.set_binding(status="issued", device_integration_id=OTHER_INTEGRATION)

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.INTEGRATION_INACTIVE)


async def test_an_issued_credential_of_a_decommissioned_integration_is_not_pending() -> None:
    world = await make_provider_world()
    world.set_integration(status=DeviceIntegrationStatus.DECOMMISSIONED)
    world.set_binding(status="issued")

    admission = await admit(world)

    assert admission == ProviderRejected(reason=IngressAdmissionDenied.INTEGRATION_INACTIVE)


def commit_activation(world: ProviderWorld) -> None:
    world.set_integration(status=DeviceIntegrationStatus.ACTIVE)
    world.set_binding(status="enabled")


class ActivatingBindings:
    def __init__(self, world: ProviderWorld) -> None:
        self.world = world

    async def get_bound_credential(
        self, provider_key: str, certificate_fingerprint: str
    ) -> BoundCredential | None:
        commit_activation(self.world)
        return await self.world.subject.state.get_bound_credential(
            provider_key, certificate_fingerprint
        )


class ActivatingResolver:
    def __init__(self, world: ProviderWorld) -> None:
        self.world = world

    async def resolve_external_identity(
        self, provider_key: str, external_identity_hash: str
    ) -> DeviceIntegration | None:
        commit_activation(self.world)
        return self.world.store.resolve_external_identity(provider_key, external_identity_hash)


def racing_mapping(
    world: ProviderWorld,
    *,
    resolver: ExternalIdentityResolver,
    bindings: ProviderCredentialReader,
) -> ProviderIngressMapping:
    return ProviderIngressMapping(
        naming=world.mapping.naming,
        resolver=resolver,
        integrations=world.mapping.integrations,
        devices=world.mapping.devices,
        components=world.mapping.components,
        bindings=bindings,
    )


@pytest.mark.parametrize(
    "from_status", [DeviceIntegrationStatus.PROVISIONING, DeviceIntegrationStatus.ERROR]
)
async def test_an_activation_committing_during_the_certificate_read_is_admitted(
    from_status: DeviceIntegrationStatus,
) -> None:
    world = await make_provider_world()
    world.set_integration(status=from_status)
    world.set_binding(status="issued")
    mapping = racing_mapping(
        world, resolver=world.mapping.resolver, bindings=ActivatingBindings(world)
    )

    admission = await mapping.admit(message())

    assert isinstance(admission, ProviderAdmitted)


@pytest.mark.parametrize(
    "from_status", [DeviceIntegrationStatus.PROVISIONING, DeviceIntegrationStatus.ERROR]
)
async def test_an_activation_committing_during_the_identity_read_is_pending(
    from_status: DeviceIntegrationStatus,
) -> None:
    world = await make_provider_world()
    world.set_integration(status=from_status)
    world.set_binding(status="issued")
    mapping = racing_mapping(
        world, resolver=ActivatingResolver(world), bindings=world.subject.state
    )

    admission = await mapping.admit(message())

    assert isinstance(admission, ProviderPending)


OWNERSHIP_DOCUMENTS = {
    "tenant_id": {"tenant_id": OTHER_TENANT, "observations": [reading()]},
    "site_id": {"site_id": "site-x", "observations": [reading()]},
    "asset_id": {"asset_id": "ast_x", "observations": [reading()]},
    "deployment_id": {"deployment_id": "dep_x", "observations": [reading()]},
    "device_id": {"device_id": OTHER_DEVICE, "observations": [reading()]},
    "device_integration_id": {
        "device_integration_id": OTHER_INTEGRATION,
        "observations": [reading()],
    },
    "camel-case": {"tenantId": OTHER_TENANT, "observations": [reading()]},
    "mixed-case": {"Tenant_ID": OTHER_TENANT, "observations": [reading()]},
    "kebab-case": {"site-id": "site-x", "observations": [reading()]},
    "nested-observation": {"observations": [reading(tenantId=OTHER_TENANT)]},
    "nested-metadata": {
        "observations": [reading(source_metadata={"deviceIntegrationId": OTHER_INTEGRATION})]
    },
    "deep": {"observations": [reading(source_metadata={"a": [{"b": {"ASSET_ID": "x"}}]})]},
}


@pytest.mark.parametrize("name", list(OWNERSHIP_DOCUMENTS))
async def test_step_5_payload_ownership_fields_are_quarantined_never_used(name: str) -> None:
    world = await make_provider_world()

    admission = await admit(world, OWNERSHIP_DOCUMENTS[name])

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.reason == IngressFenceReason.PAYLOAD_OWNERSHIP_FIELD
    assert admission.tenant_id == TENANT
    assert admission.device_integration_id == INTEGRATION
    assert admission.device_id == DEVICE


@pytest.mark.parametrize(
    "document",
    [
        {"observations": [reading(component_name="x")]},
        {"observations": [{k: v for k, v in reading().items() if k != "observed_at"}]},
        {"observations": []},
        {"observations": [reading()], "extra": 1},
        [reading()],
        b"not json",
        b"\xff\xfe{}",
        {
            "observations": [
                reading(component_id=f"cmp_{index:032x}")
                for index in range(MAX_INGEST_DISTINCT_COMPONENTS + 1)
            ]
        },
    ],
    ids=[
        "unknown-field",
        "missing-observed-at",
        "empty",
        "extra-top-level",
        "array",
        "not-json",
        "not-utf8",
        "too-many-components",
    ],
)
async def test_step_5_a_payload_outside_the_batch_schema_is_quarantined(document: object) -> None:
    world = await make_provider_world()

    admission = await admit(world, document)

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.reason == IngressFenceReason.PAYLOAD_INVALID
    assert admission.tenant_id == TENANT


async def test_step_5_a_component_of_another_device_is_quarantined() -> None:
    world = await make_provider_world()
    foreign = default_component_id_for_legacy_device(TENANT, OTHER_DEVICE)

    admission = await admit(world, {"observations": [reading(component_id=foreign)]})

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.reason == IngressFenceReason.PAYLOAD_INVALID


async def test_the_provider_batch_schema_requires_observed_at_and_forbids_extra_fields() -> None:
    assert carries_ownership_field({"observations": [{"Device-Integration_Id": "x"}]})
    assert not carries_ownership_field({"observations": [reading()]})
    assert not carries_ownership_field({"metric_key": "tenant_id"})
    ProviderObservationBatch.model_validate({"observations": [reading()]})
    with pytest.raises(ValueError):
        ProviderObservationBatch.model_validate({"observations": [reading(extra=1)]})
    with pytest.raises(ValueError):
        ProviderObservationBatch.model_validate(
            {"observations": [{k: v for k, v in reading().items() if k != "observed_at"}]}
        )


@pytest.mark.parametrize("stream", list(ProviderStream))
async def test_the_preliminary_ingress_id_is_the_admitted_envelope_id(
    stream: ProviderStream,
) -> None:
    world = await make_provider_world()
    document = {"observations": [reading(metric_key="device.rssi", value=-70, source_unit="dBm")]}
    wire = message(document, stream=stream.value)

    admission = await world.mapping.admit(wire)

    assert isinstance(admission, ProviderAdmitted)
    assert admission.envelope.ingress_id == world.mapping.ingress_id(wire)
    assert world.mapping.ingress_id(wire) == provider_ingress_id(
        MQTT_DIRECT_PROVIDER_KEY, INTEGRATION, stream, payload_bytes(document)
    )


@pytest.mark.parametrize("stream", list(ProviderStream))
async def test_the_preliminary_ingress_id_is_the_payload_rejection_id(
    stream: ProviderStream,
) -> None:
    world = await make_provider_world()
    wire = message(b"not json", stream=stream.value)

    admission = await world.mapping.admit(wire)

    assert isinstance(admission, ProviderPayloadRejection)
    assert admission.ingress_id == world.mapping.ingress_id(wire)
    assert admission.ingress_id == provider_ingress_id(
        MQTT_DIRECT_PROVIDER_KEY, INTEGRATION, stream, b"not json"
    )


async def test_the_health_stream_maps_to_device_metric_keys() -> None:
    world = await make_provider_world()
    document = {
        "observations": [
            reading(metric_key="rssi", value=-70, source_unit="dBm"),
            reading(metric_key="device.battery_voltage", value=3.7, source_unit="V"),
            reading(metric_key="water.ph", value=7.0, source_unit="pH"),
        ]
    }

    admission = await admit(world, document, stream="health")

    assert isinstance(admission, ProviderAdmitted)
    assert [item.metric_key for item in admission.envelope.observations] == [
        "device.rssi",
        "device.battery_voltage",
        "device.water.ph",
    ]


async def test_the_telemetry_stream_keeps_its_metric_keys() -> None:
    world = await make_provider_world()

    admission = await admit(world, {"observations": [reading(metric_key="water.ph")]})

    assert isinstance(admission, ProviderAdmitted)
    assert [item.metric_key for item in admission.envelope.observations] == ["water.ph"]


async def test_a_health_message_writes_device_metrics_through_the_normalizer() -> None:
    world = await make_provider_world()
    document = {
        "observations": [
            reading(metric_key="rssi", value=-70, source_unit="dBm"),
            reading(metric_key="water.ph", value=7.0, source_unit="pH"),
        ]
    }

    decision = await world.processor.process(
        queue_message(provider_body(document, stream="health"))
    )

    assert decision.category == IngressFailureCategory.PROCESSED
    assert [point.observation.metric_key for point in world.writer.points] == ["device.rssi"]
    assert [row.reason for row in world.quarantine_rows] == ["metric_unknown"]


async def test_an_admitted_message_runs_the_canonical_pipeline() -> None:
    world = await make_provider_world()

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.PROCESSED
    [point] = world.writer.points
    assert point.source.source_type == SourceType.MQTT
    assert point.source.integration_type == MQTT_DIRECT_PROVIDER_KEY
    assert int(point.source.received_at.timestamp() * 1000) == RECEIVED_MS
    assert point.resolved.tenant_id == TENANT
    assert point.resolved.device_id == DEVICE
    assert world.count("ingress_observations_total", result="accepted") == 1
    assert world.store.connector_health[ACCOUNT]["last_accepted_at"] is not None


PRE_TRUST = {
    "client-id": ({"client_id": OTHER_THING}, IngressAdmissionDenied.INTEGRATION_MISMATCH),
    "iam-principal": (
        {"principal_id": IAM_USER_PRINCIPAL},
        IngressAdmissionDenied.CREDENTIAL_MISMATCH,
    ),
    "sigv4-principal": (
        {"principal_id": IAM_ROLE_SESSION_PRINCIPAL},
        IngressAdmissionDenied.CREDENTIAL_MISMATCH,
    ),
    "unknown-certificate": (
        {"principal_id": OTHER_FINGERPRINT},
        IngressAdmissionDenied.CREDENTIAL_MISMATCH,
    ),
}


@pytest.mark.parametrize("name", list(PRE_TRUST))
async def test_pre_trust_rejections_are_counted_and_dropped_not_stored(name: str) -> None:
    world = await make_provider_world()
    overrides, reason = PRE_TRUST[name]
    document = {"tenant_id": OTHER_TENANT, "observations": [reading()]}

    decision = await world.processor.process(queue_message(provider_body(document, **overrides)))

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, reason) == 1
    assert_nothing_stored(world)


async def test_a_decommissioned_integration_is_dropped_at_admission() -> None:
    world = await make_provider_world()
    world.set_integration(status=DeviceIntegrationStatus.DECOMMISSIONED)

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.INTEGRATION_INACTIVE) == 1
    assert_nothing_stored(world)


async def test_a_revoked_credential_is_dropped_at_admission() -> None:
    world = await make_provider_world()
    world.set_binding(status="revoked")

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.CREDENTIAL_INACTIVE) == 1
    assert_nothing_stored(world)


async def test_post_trust_ownership_fields_quarantine_under_the_mapped_tenant_only() -> None:
    world = await make_provider_world()
    document = {"tenant_id": OTHER_TENANT, "observations": [reading(tenantId=OTHER_TENANT)]}

    decision = await world.processor.process(queue_message(provider_body(document)))

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.FENCED
    assert world.writer.points == []
    [row] = world.quarantine_rows
    assert row.tenant_id == TENANT
    assert row.kind == QuarantineEntryKind.FENCED_MESSAGE
    assert row.reason == "fenced_payload_ownership_field"
    assert row.device_integration_id == INTEGRATION
    assert row.source_type == SourceType.MQTT
    assert {tenant for tenant, _ in world.store.quarantine} == {TENANT}
    assert world.store.connector_health[ACCOUNT]["last_fence_reason"] == "payload_ownership_field"
    assert world.count("ingress_fenced_total", reason="payload_ownership_field") == 1


async def test_no_quarantine_key_ever_uses_a_payload_tenant() -> None:
    world = await make_provider_world()
    documents: list[object] = [
        {"tenant_id": OTHER_TENANT, "observations": [reading()]},
        {"observations": [reading(tenant_id=OTHER_TENANT)]},
        {"observations": [reading(metric_key="unknown.metric")], "Tenant": OTHER_TENANT},
        {"observations": [reading(metric_key="unknown.metric")]},
        b"\x00not json",
    ]

    for index, document in enumerate(documents):
        await world.processor.process(
            queue_message(provider_body(document), message_id=f"msg-{index}")
        )

    assert world.quarantine_rows
    assert {tenant for tenant, _ in world.store.quarantine} == {TENANT}
    assert {row.tenant_id for row in world.quarantine_rows} == {TENANT}


async def test_a_pending_credential_is_retried_with_a_floored_backoff() -> None:
    world = await make_provider_world(random=lambda: 0.0)
    world.set_binding(status="issued")

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.action == "visibility"
    assert decision.category == IngressFailureCategory.DEFERRED
    assert decision.seconds is not None
    assert decision.seconds >= PROVIDER_PENDING_RETRY_FLOOR_SECONDS
    assert world.count("ingress_deferred_total", reason="credential_pending") == 1
    assert_nothing_stored(world)


async def test_data_published_before_activation_is_kept_once_the_credential_is_enabled() -> None:
    world = await make_provider_world(random=lambda: 0.0)
    world.set_binding(status="issued")
    body = provider_body()

    first = await world.processor.process(queue_message(body))
    world.set_binding(status="enabled")
    second = await world.processor.process(queue_message(body, receive_count=2))

    assert first.category == IngressFailureCategory.DEFERRED
    assert second.category == IngressFailureCategory.PROCESSED
    assert len(world.writer.points) == 1


async def test_pending_retries_cover_the_window_even_with_unlucky_jitter() -> None:
    world = await make_provider_world(random=lambda: 0.0)
    world.set_binding(status="issued")
    body = provider_body()
    total = 0

    for receive_count in range(1, PROVIDER_PENDING_MAX_RECEIVES):
        decision = await world.processor.process(queue_message(body, receive_count=receive_count))
        assert decision.category == IngressFailureCategory.DEFERRED
        assert decision.seconds is not None
        total += decision.seconds

    assert total >= (PROVIDER_PENDING_MAX_RECEIVES - 1) * PROVIDER_PENDING_RETRY_FLOOR_SECONDS


async def test_a_pending_credential_is_dropped_after_the_receive_bound() -> None:
    world = await make_provider_world()
    world.set_binding(status="issued")

    decision = await world.processor.process(
        queue_message(provider_body(), receive_count=PROVIDER_PENDING_MAX_RECEIVES)
    )

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.CREDENTIAL_INACTIVE) == 1
    assert_nothing_stored(world)


async def test_a_pending_credential_is_dropped_after_the_age_window() -> None:
    world = await make_provider_world()
    world.set_binding(status="issued")
    world.clock[0] = NOW + PROVIDER_PENDING_ACTIVATION_WINDOW

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.CREDENTIAL_INACTIVE) == 1


async def test_the_pending_bound_stays_below_the_queue_max_receive_count() -> None:
    text = (
        Path(__file__).resolve().parents[2] / "infra" / "opentofu" / "ingestion_queues.tf"
    ).read_text(encoding="utf-8")
    counts = {int(value) for value in re.findall(r"maxReceiveCount\s*=\s*(\d+)", text)}

    assert counts
    assert PROVIDER_PENDING_MAX_RECEIVES < min(counts)
    assert PROVIDER_PENDING_ACTIVATION_WINDOW >= timedelta(
        seconds=(PROVIDER_PENDING_MAX_RECEIVES - 1) * PROVIDER_PENDING_RETRY_FLOOR_SECONDS
    )


async def test_the_per_integration_token_bucket_defers_a_flooding_integration() -> None:
    world = await make_provider_world(capacity=1, per_minute=6)

    first = await world.processor.process(queue_message(provider_body()))
    second = await world.processor.process(
        queue_message(provider_body({"observations": [reading(value=1.0)]}))
    )

    assert first.category == IngressFailureCategory.PROCESSED
    assert second.action == "visibility"
    assert second.category == IngressFailureCategory.DEFERRED
    assert second.seconds is not None and second.seconds >= 10
    assert world.count("ingress_deferred_total", reason="rate_limited") == 1
    assert len(world.writer.points) == 1


async def test_the_token_bucket_is_per_integration_and_refills() -> None:
    limiter = DeviceIntegrationRateLimiter(capacity=1, per_minute=60, max_keys=2)

    assert limiter.try_acquire(INTEGRATION, now=0.0) is None
    assert limiter.try_acquire(OTHER_INTEGRATION, now=0.0) is None
    assert limiter.try_acquire(INTEGRATION, now=0.5) == pytest.approx(0.5)
    assert limiter.try_acquire(INTEGRATION, now=1.0) is None
    with pytest.raises(ValueError):
        DeviceIntegrationRateLimiter(capacity=0, per_minute=60, max_keys=1)


async def test_revocation_in_the_store_is_the_cutoff_even_while_aws_keeps_the_connection() -> None:
    world = await make_provider_world()

    before = await world.processor.process(queue_message(provider_body(), message_id="a"))
    world.set_binding(status="revoked")
    after = await world.processor.process(
        queue_message(provider_body({"observations": [reading(value=1.0)]}), message_id="b")
    )

    assert before.category == IngressFailureCategory.PROCESSED
    assert after.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.CREDENTIAL_INACTIVE) == 1
    assert len(world.writer.points) == 1


async def test_a_revocation_between_admission_and_acceptance_accepts_nothing() -> None:
    world = await make_provider_world()
    world.writer.before_write = lambda: world.set_binding(status="revoked")

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.action == "delete"
    assert decision.category == IngressFailureCategory.REJECTED
    assert denial(world, IngressAdmissionDenied.CREDENTIAL_INACTIVE) == 1
    assert world.store.completions == {}
    assert world.store.component_states == {} or all(
        "last_ingested_at" not in row for row in world.store.component_states.values()
    )
    assert world.store.connector_health == {}


async def test_a_decommission_between_admission_and_acceptance_fences_the_message() -> None:
    world = await make_provider_world()
    world.writer.before_write = lambda: world.set_integration(
        status=DeviceIntegrationStatus.DECOMMISSIONED
    )

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.FENCED
    assert "last_accepted_at" not in world.store.connector_health.get(ACCOUNT, {})
    assert {row.reason for row in world.quarantine_rows} == {"fenced_integration_decommissioned"}


async def test_the_production_trusted_mapping_refences_a_decommissioned_mqtt_message() -> None:
    world = await make_provider_world(production_fence=True)
    world.writer.before_write = lambda: world.set_integration(
        status=DeviceIntegrationStatus.DECOMMISSIONED
    )

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.FENCED
    assert "last_accepted_at" not in world.store.connector_health.get(ACCOUNT, {})
    assert {row.reason for row in world.quarantine_rows} == {"fenced_integration_decommissioned"}
    assert {row.tenant_id for row in world.quarantine_rows} == {TENANT}


async def test_the_production_trusted_mapping_fences_an_mqtt_envelope_by_its_transport() -> None:
    world = await make_provider_world(production_fence=True)
    wire = ProviderIngressMessage.model_validate_json(provider_body())
    admitted = await world.mapping.admit(wire)
    assert isinstance(admitted, ProviderAdmitted)

    trusted = await world.processor.mapping.fence(admitted.envelope)
    world.store.accounts[(TENANT, ACCOUNT)] = mqtt_account(status=IntegrationAccountStatus.REVOKED)
    revoked = await world.processor.mapping.fence(admitted.envelope)

    assert isinstance(trusted, TrustedIngress)
    assert trusted.context.source_type is SourceType.MQTT
    assert isinstance(revoked, IngressFence)
    assert (revoked.reason, revoked.account_verified) == (IngressFenceReason.ACCOUNT_REVOKED, True)


async def test_a_processor_without_provider_ingress_refuses_provider_messages() -> None:
    world = await make_provider_world()
    world.processor.provider = None

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.ENVELOPE_INVALID
    assert_nothing_stored(world)


async def test_an_invalid_provider_wire_message_is_an_invalid_envelope() -> None:
    world = await make_provider_world()
    body = json.loads(provider_body())
    body["payload_b64"] = base64.b64encode(b"x").decode() + "="

    decision = await world.processor.process(queue_message(json.dumps(body)))

    assert decision.category == IngressFailureCategory.ENVELOPE_INVALID
    assert_nothing_stored(world)


async def test_an_integration_whose_hash_row_points_at_another_tenant_is_rejected() -> None:
    world = await make_provider_world()
    world.set_integration(tenant_id=OTHER_TENANT)
    world.store.external_ids[(MQTT_DIRECT_PROVIDER_KEY, MQTT_IDENTITY_HASH)] = (
        OTHER_TENANT,
        INTEGRATION,
    )

    decision = await world.processor.process(queue_message(provider_body()))

    assert decision.category == IngressFailureCategory.REJECTED
    assert_nothing_stored(world)
