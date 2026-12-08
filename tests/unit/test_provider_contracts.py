import base64
import json
import re
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Any
from uuid import UUID, uuid5

import pytest
import yaml
from pydantic import BaseModel, ValidationError

from limnopulse_core.adapters.aws_iot_naming import (
    TELEMETRY_RULE_SQL,
    AwsIotThingNaming,
    device_topics,
    presence_rule_sql,
)
from limnopulse_core.domain.certificate_requests import verify_certificate_request
from limnopulse_core.domain.ids import new_device_integration_id
from limnopulse_core.domain.ingestion import (
    AUDIT_ACTIONS,
    HTTPS_DIRECT_PROVIDER_KEY,
    MAX_INGEST_BODY_BYTES,
    MQTT_DIRECT_PROVIDER_KEY,
    TRANSPORT_PROVIDER_KEYS,
    IngressAdmissionDenied,
    IngressFence,
    IngressFenceReason,
    classify_admission,
    classify_fence,
    ingest_audit_item,
    provider_keys_for,
    transport_for_provider,
)
from limnopulse_core.domain.integrations import DeviceIntegration
from limnopulse_core.domain.provider_audit import ProviderAuditAction
from limnopulse_core.domain.provider_ingress import (
    PROVIDER_INGRESS_NAMESPACE,
    PROVIDER_INGRESS_SCHEMA,
    ProviderIngressMessage,
    ProviderStream,
    normalize_principal,
    provider_ingress_id,
)
from limnopulse_core.domain.provisioning import (
    CONNECTION_EVENT_SCHEMA,
    MAX_PROVISIONING_COMMAND_BYTES,
    PROVISIONING_COMMAND_SCHEMA,
    ConnectionEvent,
    ConnectionEventType,
    DecommissionCommand,
    EnrollCommand,
    ProvisioningCommandKind,
    RotateCommand,
    new_provisioning_command_id,
    parse_provisioning_command,
)
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.domain.v2_common import PROVIDER_KEY_PATTERN
from limnopulse_core.services.provider_identity_naming import (
    ENVIRONMENT_NAME_PATTERN,
    ProviderIdentityNaming,
)
from limnopulse_workers.settings import WorkerSettings
from tests.support import provider_identifiers as ids
from tests.support.ingestion_contract_kits import (
    AUDIT,
    INTEGRATION,
    SOURCE,
    TENANT,
    device,
    device_integration,
    envelope,
    integration_account,
)
from tests.support.provider_certificates import (
    csr_pem,
    csr_pem_with_names,
    ec_key,
    private_key_pem,
    rsa_key,
    with_tampered_signature,
)

ROOT = Path(__file__).resolve().parents[2]
CORE = ROOT / "packages/core/src/limnopulse_core"
NEUTRAL_MODULES = (
    CORE / "domain/provider_details.py",
    CORE / "domain/device_credentials.py",
    CORE / "domain/certificate_requests.py",
    CORE / "domain/provider_audit.py",
    CORE / "domain/provisioning.py",
    CORE / "domain/provider_ingress.py",
    CORE / "domain/integrations.py",
    CORE / "domain/ingestion.py",
    CORE / "services/provider_identity_naming.py",
)
PROVIDER_TOKENS = frozenset(
    {"aws", "iot", "thing", "things", "arn", "shadow", "shadows", "greengrass", "amazon"}
)
REQUESTED = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
COMMAND = "cmd_" + "c" * 32
CREDENTIAL = "cred_" + "1" * 32
DI = "di_" + "0123456789abcdef" * 2
THUMBPRINT = "ba67293af50bf2506f5f93469686da660c7c844e7b3950bfb16813e0d31e9373"
PAYLOAD = b'{"external_device_id":"lp-cloud-di","observations":[]}'
PINNED_NAMESPACE = UUID("8eddac2a-361f-59cd-9312-1e2c77124c76")


def aliases(model: type[BaseModel]) -> set[str]:
    return {info.alias or name for name, info in model.model_fields.items()}


def sql_aliases(sql: str) -> set[str]:
    return set(re.findall(r"\bAS\s+([a-z][a-z0-9_]*)", sql))


def words(path: Path) -> set[str]:
    return set(re.findall(r"[a-z0-9]+", path.read_text(encoding="utf-8").lower().replace("_", " ")))


# Provider details on the DeviceIntegration --------------------------------------------------


def test_device_integrations_default_to_no_provider_details() -> None:
    assert dict(device_integration().provider_details) == {}


def test_a_provider_name_is_rejected_at_the_top_level_but_kept_inside_the_details() -> None:
    integration = device_integration(provider_details={"thing_name": "lp-cloud-" + DI})

    assert integration.provider_details["thing_name"] == "lp-cloud-" + DI
    with pytest.raises(ValidationError):
        DeviceIntegration.model_validate({**integration.model_dump(), "thing_name": "x"})


def test_provider_details_are_read_only_and_keep_the_integration_hashable() -> None:
    integration = device_integration(provider_details={"region": "sa-east-1"})
    details: Any = integration.provider_details

    with pytest.raises(TypeError):
        details["region"] = "us-east-1"
    assert hash(integration) == hash(DeviceIntegration.model_validate(integration.model_dump()))
    assert DeviceIntegration.model_validate_json(integration.model_dump_json()) == integration
    assert integration.model_dump(mode="json")["provider_details"] == {"region": "sa-east-1"}


@pytest.mark.parametrize(
    ("details", "accepted"),
    [
        ({"a": "x"}, True),
        ({"a" + "b" * 63: "x"}, True),
        ({"a" + "b" * 64: "x"}, False),
        ({"Region": "x"}, False),
        ({"9lives": "x"}, False),
        ({"with-dash": "x"}, False),
        ({f"k{index}": "x" for index in range(16)}, True),
        ({f"k{index}": "x" for index in range(17)}, False),
        ({"v": "x" * 512}, True),
        ({"v": "x" * 513}, False),
        ({"v": ""}, True),
        ({"v": "tab\there"}, False),
        ({"v": "-----BEGIN PUBLIC KEY-----"}, False),
        ({"v": "EC PRIVATE KEY"}, False),
        ({"v": 1}, False),
    ],
)
def test_provider_details_are_bounded(details: dict[str, Any], accepted: bool) -> None:
    if accepted:
        assert dict(device_integration(provider_details=details).provider_details) == details
    else:
        with pytest.raises(ValidationError):
            device_integration(provider_details=details)


# Transport → provider keys ------------------------------------------------------------------


def test_each_transport_names_its_provider_keys() -> None:
    assert dict(TRANSPORT_PROVIDER_KEYS) == {
        SourceType.HTTPS: frozenset({"https_direct"}),
        SourceType.MQTT: frozenset({"mqtt_direct"}),
    }
    assert HTTPS_DIRECT_PROVIDER_KEY == "https_direct"
    assert MQTT_DIRECT_PROVIDER_KEY == "mqtt_direct"
    assert isinstance(TRANSPORT_PROVIDER_KEYS, MappingProxyType)
    assert all(isinstance(keys, frozenset) for keys in TRANSPORT_PROVIDER_KEYS.values())


def test_a_provider_key_belongs_to_exactly_one_transport() -> None:
    every = [key for keys in TRANSPORT_PROVIDER_KEYS.values() for key in keys]

    assert len(every) == len(set(every))
    for transport, keys in TRANSPORT_PROVIDER_KEYS.items():
        for key in keys:
            assert transport_for_provider(key) is transport
            assert re.fullmatch(PROVIDER_KEY_PATTERN, key)
            assert not {part for part in re.split(r"[._]", key)} & PROVIDER_TOKENS
    assert transport_for_provider("https_legacy") is None
    assert transport_for_provider("vendor.cloud") is None


@pytest.mark.parametrize(
    "transport", [SourceType.VENDOR_WEBHOOK, SourceType.VENDOR_POLL, SourceType.EDGE]
)
def test_transports_without_a_provider_admit_nothing(transport: SourceType) -> None:
    assert provider_keys_for(transport) == frozenset()
    assert classify_fence(
        envelope(source_type=transport.value), device_integration(), integration_account(), device()
    ) == IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)


def _mqtt_rows() -> dict[str, Any]:
    return {
        "integration": device_integration(provider_key=MQTT_DIRECT_PROVIDER_KEY),
        "account": integration_account(provider_key=MQTT_DIRECT_PROVIDER_KEY),
        "device": device(),
    }


def test_an_mqtt_envelope_is_trusted_against_an_mqtt_account() -> None:
    rows = _mqtt_rows()
    mqtt = envelope(source_type="mqtt", provider_key=MQTT_DIRECT_PROVIDER_KEY)

    assert classify_fence(mqtt, rows["integration"], rows["account"], rows["device"]) is None


def test_an_https_envelope_never_lands_on_an_mqtt_account() -> None:
    rows = _mqtt_rows()
    https = envelope(source_type="https", provider_key=MQTT_DIRECT_PROVIDER_KEY)

    assert classify_fence(https, rows["integration"], rows["account"], rows["device"]) == (
        IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)
    )


def test_an_mqtt_envelope_never_lands_on_an_https_account() -> None:
    mqtt = envelope(source_type="mqtt")

    assert classify_fence(mqtt, device_integration(), integration_account(), device()) == (
        IngressFence(reason=IngressFenceReason.ACCOUNT_REVOKED, account_verified=True)
    )


def test_bearer_token_admission_refuses_an_mqtt_account() -> None:
    source = SOURCE.model_copy(update={"provider_key": MQTT_DIRECT_PROVIDER_KEY})
    rows = _mqtt_rows()

    assert classify_admission(source, rows["integration"], rows["account"], rows["device"]) is (
        IngressAdmissionDenied.ACCOUNT_INACTIVE
    )
    assert classify_admission(SOURCE, device_integration(), integration_account(), device()) is (
        None
    )


def test_the_credential_denials_exist() -> None:
    assert IngressAdmissionDenied.CREDENTIAL_INACTIVE.value == "credential_inactive"
    assert IngressAdmissionDenied.CREDENTIAL_MISMATCH.value == "credential_mismatch"


# Audit actions -------------------------------------------------------------------------------


def test_the_audit_action_set_includes_every_provider_action() -> None:
    provider = {action.value for action in ProviderAuditAction}

    assert provider <= AUDIT_ACTIONS
    assert {
        "ingest_credential.issued",
        "ingest_credential.revoked",
        "integration_account.status_changed",
        "device_integration.status_changed",
    } <= AUDIT_ACTIONS
    assert AUDIT_ACTIONS == provider | {
        "ingest_credential.issued",
        "ingest_credential.revoked",
        "integration_account.status_changed",
        "device_integration.status_changed",
    }


@pytest.mark.parametrize(
    ("action", "resource_type"),
    [
        ("credential_linked", "device_credential"),
        ("credential_activated", "device_credential"),
        ("credential_rotated", "device_credential"),
        ("credential_revoked", "device_credential"),
        ("device_provisioned", "device_integration"),
        ("device_decommissioned", "device_integration"),
    ],
)
def test_provider_actions_have_an_audit_resource_type(action: str, resource_type: str) -> None:
    item = ingest_audit_item(
        action=action,
        tenant_id=TENANT,
        resource_id=INTEGRATION,
        before_status=None,
        after_status="active",
        context=AUDIT,
        now=REQUESTED,
    )

    assert item["action"] == action
    assert item["resource_type"] == resource_type


# provisioning-command@1 ------------------------------------------------------------------------


def command(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema": PROVISIONING_COMMAND_SCHEMA,
        "command_id": COMMAND,
        "kind": "enroll",
        "tenant_id": TENANT,
        "device_integration_id": DI,
        "credential_id": CREDENTIAL,
        "csr_pem": csr_pem(ec_key("secp256r1")),
        "requested_by": {"kind": "user", "id": "sub-1"},
        "requested_at": "2026-12-08T12:00:00.000000Z",
    }
    payload.update(overrides)
    return {key: value for key, value in payload.items() if value is not None}


def test_the_command_schema_names_and_kinds() -> None:
    assert PROVISIONING_COMMAND_SCHEMA == "provisioning-command@1"
    assert MAX_PROVISIONING_COMMAND_BYTES == 4096
    assert {kind.value for kind in ProvisioningCommandKind} == {"enroll", "rotate", "decommission"}
    assert re.fullmatch(r"cmd_[0-9a-f]{32}", new_provisioning_command_id())


@pytest.mark.parametrize(
    ("kind", "model"),
    [("enroll", EnrollCommand), ("rotate", RotateCommand), ("decommission", DecommissionCommand)],
)
def test_the_kind_discriminates_the_command(kind: str, model: type[BaseModel]) -> None:
    body = command(kind=kind)
    if kind == "decommission":
        body.pop("credential_id")
        body.pop("csr_pem")

    parsed = parse_provisioning_command(json.dumps(body))

    assert type(parsed) is model
    assert parsed.kind.value == kind
    assert parsed.requested_at == REQUESTED
    assert parse_provisioning_command(parsed.to_json()) == parsed
    assert parse_provisioning_command(parsed.to_json().encode("utf-8")) == parsed
    assert json.loads(parsed.to_json())["schema"] == PROVISIONING_COMMAND_SCHEMA


def test_the_command_field_sets_are_frozen() -> None:
    common = {
        "schema",
        "command_id",
        "kind",
        "tenant_id",
        "device_integration_id",
        "requested_by",
        "requested_at",
    }

    assert aliases(EnrollCommand) == common | {"credential_id", "csr_pem"}
    assert aliases(RotateCommand) == common | {"credential_id", "csr_pem"}
    assert aliases(DecommissionCommand) == common


@pytest.mark.parametrize("kind", ["enroll", "rotate"])
@pytest.mark.parametrize("missing", ["csr_pem", "credential_id"])
def test_enroll_and_rotate_need_a_request_and_a_credential(kind: str, missing: str) -> None:
    with pytest.raises(ValidationError):
        parse_provisioning_command(json.dumps(command(kind=kind, **{missing: None})))


@pytest.mark.parametrize("extra", ["csr_pem", "credential_id"])
def test_decommission_carries_no_request_or_credential(extra: str) -> None:
    body = command(kind="decommission")
    body = {key: value for key, value in body.items() if key not in {"csr_pem", "credential_id"}}
    body[extra] = command()[extra]

    with pytest.raises(ValidationError):
        parse_provisioning_command(json.dumps(body))


@pytest.mark.parametrize(
    "csr",
    [
        csr_pem(rsa_key(1024)),
        with_tampered_signature(csr_pem(ec_key("secp256r1"))),
        csr_pem(ec_key("secp256r1")) + private_key_pem(ec_key("secp256r1")),
        csr_pem(ec_key("secp256r1")) + csr_pem(ec_key("secp384r1")),
    ],
    ids=["weak key", "bad signature", "private key", "two requests"],
)
def test_the_command_validates_its_request(csr: str) -> None:
    with pytest.raises(ValidationError):
        parse_provisioning_command(json.dumps(command(csr_pem=csr)))


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema": "provisioning-command@2"},
        {"kind": "suspend"},
        {"command_id": "cmd_1"},
        {"device_integration_id": "di_1"},
        {"device_integration_id": "lp-cloud-" + DI},
        {"credential_id": "ic_" + "1" * 32},
        {"tenant_id": "tenant#a"},
        {"requested_at": "2026-12-08T12:00:00"},
        {"requested_by": "sub-1"},
        {"thing_name": "lp-cloud-" + DI},
        {"private_key": "x"},
    ],
)
def test_the_command_rejects_malformed_fields(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        parse_provisioning_command(json.dumps(command(**overrides)))


def test_the_command_body_is_capped_at_four_kibibytes() -> None:
    base = command(kind="decommission", csr_pem=None, credential_id=None)
    raw = json.dumps(base)
    padded_at_limit = raw[:-1] + " " * (MAX_PROVISIONING_COMMAND_BYTES - len(raw)) + "}"
    padded_over = raw[:-1] + " " * (MAX_PROVISIONING_COMMAND_BYTES + 1 - len(raw)) + "}"

    assert len(padded_at_limit.encode("utf-8")) == MAX_PROVISIONING_COMMAND_BYTES
    assert parse_provisioning_command(padded_at_limit).kind is ProvisioningCommandKind.DECOMMISSION
    with pytest.raises(ValueError):
        parse_provisioning_command(padded_over)
    with pytest.raises(ValueError):
        parse_provisioning_command(padded_over.encode("utf-8"))


def test_a_command_whose_wire_form_exceeds_the_cap_cannot_be_built() -> None:
    csr, body = next(
        (csr, body)
        for count in range(1, 200)
        for csr in [csr_pem_with_names(ec_key("secp256r1"), count)]
        for body in [command(kind="rotate", csr_pem=csr)]
        if len(json.dumps(body, separators=(",", ":")).encode("utf-8"))
        > MAX_PROVISIONING_COMMAND_BYTES
    )

    assert verify_certificate_request(csr).pem == csr
    with pytest.raises(ValidationError):
        RotateCommand.model_validate(body)


# connection-event@1 ------------------------------------------------------------------------


def connection(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema": CONNECTION_EVENT_SCHEMA,
        "client_id": "lp-cloud-" + DI,
        "principal_id": THUMBPRINT,
        "event_type": "connected",
        "occurred_at_ms": 1_765_195_200_000,
        "session_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    }
    payload.update(overrides)
    return payload


def test_the_connection_event_fields_are_frozen() -> None:
    assert CONNECTION_EVENT_SCHEMA == "connection-event@1"
    assert aliases(ConnectionEvent) == {
        "schema",
        "client_id",
        "principal_id",
        "event_type",
        "occurred_at_ms",
        "session_id",
    }
    assert {kind.value for kind in ConnectionEventType} == {"connected", "disconnected"}


def test_a_connection_event_parses_and_round_trips() -> None:
    parsed = ConnectionEvent.model_validate_json(json.dumps(connection()))

    assert parsed.event_type is ConnectionEventType.CONNECTED
    assert parsed.occurred_at() == datetime(2025, 12, 8, 12, 0, tzinfo=UTC)
    assert ConnectionEvent.model_validate_json(parsed.model_dump_json()) == parsed
    assert json.loads(parsed.model_dump_json())["schema"] == CONNECTION_EVENT_SCHEMA


@pytest.mark.parametrize(
    "principal",
    ["ABCD1EFG3HIJK2LMNOP5", "ABCD1EFG3HIJK2LMNOP5:my-session-name", THUMBPRINT.upper()],
)
def test_any_bounded_principal_parses_so_admission_can_classify_it(principal: str) -> None:
    assert ConnectionEvent.model_validate(connection(principal_id=principal)).principal_id == (
        principal
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema": "connection-event@2"},
        {"event_type": "subscribed"},
        {"occurred_at_ms": -1},
        {"occurred_at_ms": True},
        {"occurred_at_ms": "1765195200000"},
        {"client_id": ""},
        {"client_id": "c" * 129},
        {"principal_id": ""},
        {"principal_id": "p" * 257},
        {"session_id": ""},
        {"session_id": "s" * 129},
        {"tenant_id": TENANT},
    ],
)
def test_the_connection_event_rejects_malformed_fields(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ConnectionEvent.model_validate(connection(**overrides))


# provider-ingress@1 ---------------------------------------------------------------------------


def ingress(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "schema": PROVIDER_INGRESS_SCHEMA,
        "payload_b64": base64.b64encode(PAYLOAD).decode("ascii"),
        "device_integration_id": DI,
        "stream": "telemetry",
        "client_id": "lp-cloud-" + DI,
        "principal_id": THUMBPRINT,
        "received_at_ms": 1_765_195_200_123,
    }
    payload.update(overrides)
    return payload


def test_the_provider_ingress_fields_are_frozen() -> None:
    assert PROVIDER_INGRESS_SCHEMA == "provider-ingress@1"
    assert aliases(ProviderIngressMessage) == {
        "schema",
        "payload_b64",
        "device_integration_id",
        "stream",
        "client_id",
        "principal_id",
        "received_at_ms",
    }
    assert {stream.value for stream in ProviderStream} == {"telemetry", "health"}


def test_a_provider_ingress_message_decodes_its_payload_and_time() -> None:
    message = ProviderIngressMessage.model_validate_json(json.dumps(ingress()))

    assert message.payload() == PAYLOAD
    assert message.received_at() == datetime(2025, 12, 8, 12, 0, 0, 123000, tzinfo=UTC)
    assert ProviderIngressMessage.model_validate_json(message.model_dump_json()) == message
    assert json.loads(message.model_dump_json())["schema"] == PROVIDER_INGRESS_SCHEMA


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema": "telemetry-ingress@1"},
        {"stream": "state"},
        {"stream": "state/reported"},
        {"device_integration_id": "di_1"},
        {"device_integration_id": "di_" + "A" * 32},
        {"payload_b64": ""},
        {"payload_b64": "not base64!"},
        {"payload_b64": base64.b64encode(PAYLOAD).decode("ascii").rstrip("=") + "\n"},
        {"payload_b64": "eyJ9"[:-1]},
        {"payload_b64": base64.urlsafe_b64encode(b"\xff\xfe\xfd").decode("ascii")},
        {"payload_b64": base64.b64encode(b"x" * (MAX_INGEST_BODY_BYTES + 1)).decode("ascii")},
        {"received_at_ms": -1},
        {"received_at_ms": 1.5},
        {"client_id": ""},
        {"client_id": "c" * 129},
        {"principal_id": "p" * 257},
        {"tenant_id": TENANT},
    ],
)
def test_the_provider_ingress_message_rejects_malformed_fields(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ProviderIngressMessage.model_validate(ingress(**overrides))


def test_the_payload_must_use_its_canonical_base64_form() -> None:
    canonical = base64.b64encode(b"ab").decode("ascii")

    assert canonical == "YWI="
    assert ProviderIngressMessage.model_validate(ingress(payload_b64="YWI=")).payload() == b"ab"
    with pytest.raises(ValidationError):
        ProviderIngressMessage.model_validate(ingress(payload_b64="YWJ="))
    with pytest.raises(ValidationError):
        ProviderIngressMessage.model_validate(ingress(payload_b64="YWI"))


def test_the_largest_payload_is_accepted() -> None:
    largest = base64.b64encode(b"x" * MAX_INGEST_BODY_BYTES).decode("ascii")

    assert len(ProviderIngressMessage.model_validate(ingress(payload_b64=largest)).payload()) == (
        MAX_INGEST_BODY_BYTES
    )


def test_the_ingress_namespace_is_pinned() -> None:
    assert PROVIDER_INGRESS_NAMESPACE == PINNED_NAMESPACE


def test_the_ingress_id_is_pinned_for_a_fixed_input() -> None:
    assert provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, DI, PAYLOAD) == (
        "ing_4d3fe662f22254daa905598dc0983ed6"
    )


def test_the_ingress_id_follows_the_d9_formula() -> None:
    name = f"{MQTT_DIRECT_PROVIDER_KEY}:{DI}:{sha256(PAYLOAD).hexdigest()}"

    assert provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, DI, PAYLOAD) == (
        f"ing_{uuid5(PROVIDER_INGRESS_NAMESPACE, name).hex}"
    )


def test_the_ingress_id_is_deterministic_and_separates_inputs() -> None:
    first = provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, DI, PAYLOAD)
    other_di = "di_" + "f" * 32

    assert re.fullmatch(r"ing_[0-9a-f]{32}", first)
    assert provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, DI, PAYLOAD) == first
    assert (
        len(
            {
                first,
                provider_ingress_id(HTTPS_DIRECT_PROVIDER_KEY, DI, PAYLOAD),
                provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, other_di, PAYLOAD),
                provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, DI, PAYLOAD + b" "),
            }
        )
        == 4
    )


def test_the_ingress_id_refuses_non_canonical_inputs() -> None:
    with pytest.raises(ValueError):
        provider_ingress_id(MQTT_DIRECT_PROVIDER_KEY, "di_1", PAYLOAD)
    with pytest.raises(ValueError):
        provider_ingress_id("Vendor Cloud", DI, PAYLOAD)


# Principal normalization ---------------------------------------------------------------------


def test_a_thumbprint_principal_is_normalized_to_lowercase() -> None:
    assert normalize_principal(THUMBPRINT) == THUMBPRINT
    assert normalize_principal(THUMBPRINT.upper()) == THUMBPRINT


@pytest.mark.parametrize(
    "principal",
    [
        THUMBPRINT[:-1],
        THUMBPRINT + "0",
        " " + THUMBPRINT,
        THUMBPRINT + "\n",
        "g" * 64,
        "ABCD1EFG3HIJK2LMNOP5",
        "ABCD1EFG3HIJK2LMNOP5:my-session-name",
        "arn:aws:iot:us-east-2:123456789012:cert/" + THUMBPRINT,
        "us-east-2:" + THUMBPRINT[:36],
        "",
    ],
    ids=[
        "63 hex",
        "65 hex",
        "leading space",
        "trailing newline",
        "64 non-hex",
        "iam userid",
        "iam role session",
        "certificate arn",
        "cognito id",
        "empty",
    ],
)
def test_anything_but_a_thumbprint_is_a_credential_mismatch(principal: str) -> None:
    assert normalize_principal(principal) is IngressAdmissionDenied.CREDENTIAL_MISMATCH


# Provider identity naming --------------------------------------------------------------------


def test_the_naming_port_is_provider_neutral_and_implemented_by_the_adapter() -> None:
    naming = AwsIotThingNaming("cloud")

    assert isinstance(naming, ProviderIdentityNaming)
    assert naming.provider_key == MQTT_DIRECT_PROVIDER_KEY
    assert naming.identity_prefix == "lp-cloud-"


def test_the_thing_name_is_lp_environment_device_integration() -> None:
    naming = AwsIotThingNaming("cloud")
    name = naming.identity_name(DI)

    assert name == f"lp-cloud-{DI}"
    assert re.fullmatch(r"[a-zA-Z0-9:_-]{1,128}", name)
    assert naming.device_integration_id_of(name) == DI
    assert naming.device_integration_id_of(f"lp-prod-{DI}") is None
    assert naming.device_integration_id_of(f"lp-cloud-{DI}x") is None
    assert naming.device_integration_id_of("lp-cloud-di_1") is None


def test_new_device_integration_ids_are_the_only_bindable_format() -> None:
    naming = AwsIotThingNaming("cloud")
    fresh = new_device_integration_id()

    assert re.fullmatch(r"^di_[0-9a-f]{32}$", fresh)
    assert naming.identity_name(fresh) == f"lp-cloud-{fresh}"
    for invalid in ("di_1", "di_" + "A" * 32, "di_" + "0" * 31, "dev_" + "0" * 32, f"{DI}\n"):
        with pytest.raises(ValueError):
            naming.identity_name(invalid)


@pytest.mark.parametrize("environment", ["cloud", "local", "prod", "staging2", "a" * 16])
def test_valid_environment_names(environment: str) -> None:
    assert re.fullmatch(ENVIRONMENT_NAME_PATTERN, environment)
    assert AwsIotThingNaming(environment).identity_prefix == f"lp-{environment}-"


@pytest.mark.parametrize(
    "environment", ["", "Cloud", "cloud-eu", "cloud_eu", "1cloud", "a" * 17, "cloud\n"]
)
def test_environment_names_cannot_collide_through_a_prefix(environment: str) -> None:
    with pytest.raises(ValueError):
        AwsIotThingNaming(environment)
    with pytest.raises(ValueError):
        presence_rule_sql(environment)


def test_device_topics_are_the_three_publish_topics() -> None:
    assert device_topics(DI) == (
        f"lp/v2/{DI}/telemetry",
        f"lp/v2/{DI}/health",
        f"lp/v2/{DI}/state/reported",
    )
    with pytest.raises(ValueError):
        device_topics("di_1")


# Rule SQL ------------------------------------------------------------------------------------


def test_the_telemetry_rule_sql_is_frozen() -> None:
    assert TELEMETRY_RULE_SQL == (
        "SELECT encode(*, 'base64') AS payload_b64, topic(3) AS device_integration_id, "
        "topic(4) AS stream, clientid() AS client_id, principal() AS principal_id, "
        "timestamp() AS received_at_ms, 'provider-ingress@1' AS schema FROM 'lp/v2/+/+' "
        "WHERE topic(4) = 'telemetry' OR topic(4) = 'health'"
    )


def test_the_telemetry_rule_aliases_are_the_provider_ingress_fields() -> None:
    assert sql_aliases(TELEMETRY_RULE_SQL) == aliases(ProviderIngressMessage)
    assert f"'{PROVIDER_INGRESS_SCHEMA}' AS schema" in TELEMETRY_RULE_SQL
    for stream in ProviderStream:
        assert f"topic(4) = '{stream.value}'" in TELEMETRY_RULE_SQL


def test_the_presence_rule_aliases_are_the_connection_event_fields() -> None:
    sql = presence_rule_sql("cloud")

    assert sql_aliases(sql) == aliases(ConnectionEvent)
    assert f"'{CONNECTION_EVENT_SCHEMA}' AS schema" in sql
    assert "FROM '$aws/events/presence/connected/+'" in sql
    assert sql.endswith("WHERE startswith(clientId, 'lp-cloud-')")


def test_the_presence_rule_sql_is_frozen() -> None:
    assert presence_rule_sql("cloud") == (
        "SELECT clientId AS client_id, principalIdentifier AS principal_id, "
        "eventType AS event_type, timestamp AS occurred_at_ms, "
        "sessionIdentifier AS session_id, 'connection-event@1' AS schema "
        "FROM '$aws/events/presence/connected/+' "
        "WHERE startswith(clientId, 'lp-cloud-')"
    )


# Provider neutrality -------------------------------------------------------------------------


@pytest.mark.parametrize("path", NEUTRAL_MODULES, ids=lambda path: path.name)
def test_the_neutral_modules_never_name_the_provider(path: Path) -> None:
    assert path.is_file()
    assert words(path) & PROVIDER_TOKENS == set()


def test_only_the_adapter_names_the_provider() -> None:
    adapter = CORE / "adapters/aws_iot_naming.py"

    assert {"aws"} <= words(adapter)


# Shared W3 identifiers -----------------------------------------------------------------------


def test_the_w3_identifiers_are_frozen() -> None:
    assert ids.PROVISIONING_ROLE == "aws-iot-provisioning"
    assert ids.PROVISIONING_WORKER_MODULE == "limnopulse_workers.aws_iot_provisioning"
    assert ids.PROVISIONING_COMPOSE_SERVICE == "aws-iot-provisioning-worker"
    assert ids.PROVISIONING_IAM_PRINCIPAL == "aws_iot_provisioning"
    assert ids.PROVIDER_ENABLE_VARIABLE == "aws_iot"
    assert ids.PROVISIONING_QUEUES == ("provisioning_commands", "device_connection_events")
    assert ids.IOT_RULE_ERRORS_QUEUE == "iot_rule_errors"


def roles() -> dict[str, dict[str, Any]]:
    table = yaml.safe_load((ROOT / "ops/workers/roles.yaml").read_text(encoding="utf-8"))
    return {role["name"]: role for role in table["roles"]}


def test_the_identifiers_follow_the_role_table_conventions() -> None:
    ingest = roles()["telemetry-ingest"]
    role = ids.PROVISIONING_ROLE

    assert ingest["compose_service"] == "telemetry-ingest-worker"
    assert ingest["iam_principal"] == "telemetry_ingest"
    assert ids.PROVISIONING_COMPOSE_SERVICE == f"{role}-worker"
    assert ids.PROVISIONING_IAM_PRINCIPAL == role.replace("-", "_")
    assert ids.PROVISIONING_WORKER_MODULE == "limnopulse_workers." + role.replace("-", "_")


def test_a_role_table_entry_for_the_provisioning_worker_uses_the_frozen_identifiers() -> None:
    entry = roles().get(ids.PROVISIONING_ROLE)
    if entry is None:
        pytest.skip("the role table entry lands in P5-34")

    assert entry["compose_service"] == ids.PROVISIONING_COMPOSE_SERVICE
    assert entry["iam_principal"] == ids.PROVISIONING_IAM_PRINCIPAL
    assert entry["enable_variable"] == ids.PROVIDER_ENABLE_VARIABLE
    assert {queue["queue"] for queue in entry["queues"]} == set(ids.PROVISIONING_QUEUES)


def test_worker_settings_hold_the_environment_name_and_both_queue_urls() -> None:
    settings = WorkerSettings(_env_file=None)

    assert settings.environment_name == "local"
    for queue in ids.PROVISIONING_QUEUES:
        assert getattr(settings, f"{queue}_queue_url") == ""
    assert WorkerSettings(_env_file=None, environment_name="cloud").environment_name == "cloud"
    for invalid in ("cloud-eu", "Cloud", ""):
        with pytest.raises(ValidationError):
            WorkerSettings(_env_file=None, environment_name=invalid)


def test_worker_settings_build_the_naming_adapter() -> None:
    settings = WorkerSettings(_env_file=None, environment_name="cloud")

    assert AwsIotThingNaming(settings.environment_name).identity_name(DI) == f"lp-cloud-{DI}"


def test_frozen_time_helpers_use_exact_milliseconds() -> None:
    event = ConnectionEvent.model_validate(connection(occurred_at_ms=1))

    assert event.occurred_at() == datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=1)
