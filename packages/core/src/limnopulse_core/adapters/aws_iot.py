from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Mapping, Set
from functools import partial
from hashlib import sha256
from typing import TYPE_CHECKING, Final, TypeVar

from botocore.exceptions import BotoCoreError, ClientError
from cryptography import x509
from cryptography.hazmat.primitives.serialization import Encoding

from limnopulse_core.adapters.aws_iot_naming import AWS_IOT_PROVIDER_KEY, AwsIotThingNaming
from limnopulse_core.domain.certificate_requests import require_public_certificate
from limnopulse_core.services.device_identity import (
    DeviceIdentityFailure,
    DeviceIdentityFailureReason,
)
from limnopulse_core.services.device_provisioning import (
    IssuedCertificate,
    ProviderCertificateStatus,
)

if TYPE_CHECKING:
    from types_boto3_iot.client import IoTClient
    from types_boto3_iot.literals import CertificateStatusType
    from types_boto3_iot.type_defs import (
        ListAttachedPoliciesRequestTypeDef,
        ListPrincipalThingsRequestTypeDef,
        ListThingPrincipalsRequestTypeDef,
        ListThingsRequestTypeDef,
    )

Reason = DeviceIdentityFailureReason
T = TypeVar("T")

DEVICE_INTEGRATION_ATTRIBUTE = "device_integration_id"
DEVICE_INTEGRATION_ATTRIBUTE_PREFIX = "di_"
EXCLUSIVE_THING: Final = "EXCLUSIVE_THING"
PAGE_SIZE = 250
ACCOUNT_ID_PATTERN = r"^[0-9]{12}$"
POLICY_NAME_PATTERN = r"^[\w+=,.@-]{1,128}$"

_CERTIFICATE_ID = re.compile(r"^[0-9a-f]{64}$")
_ACCOUNT_ID = re.compile(ACCOUNT_ID_PATTERN)
_POLICY_NAME = re.compile(POLICY_NAME_PATTERN)
_CERTIFICATE_STATUS: dict[ProviderCertificateStatus, CertificateStatusType] = {
    ProviderCertificateStatus.ACTIVE: "ACTIVE",
    ProviderCertificateStatus.INACTIVE: "INACTIVE",
    ProviderCertificateStatus.REVOKED: "REVOKED",
}
_ERROR_REASONS = {
    "ThrottlingException": Reason.THROTTLED,
    "LimitExceededException": Reason.THROTTLED,
    "TooManyRequestsException": Reason.THROTTLED,
    "ServiceUnavailableException": Reason.UNAVAILABLE,
    "InternalFailureException": Reason.UNAVAILABLE,
    "InternalException": Reason.UNAVAILABLE,
    "InternalServerException": Reason.UNAVAILABLE,
    "UnauthorizedException": Reason.UNAUTHORIZED,
    "AccessDeniedException": Reason.UNAUTHORIZED,
    "ResourceNotFoundException": Reason.NOT_FOUND,
    "InvalidRequestException": Reason.REJECTED,
    "CertificateValidationException": Reason.REJECTED,
    "ResourceAlreadyExistsException": Reason.CONFLICT,
    "DeleteConflictException": Reason.CONFLICT,
    "CertificateStateException": Reason.CONFLICT,
    "VersionConflictException": Reason.CONFLICT,
    "ConflictException": Reason.CONFLICT,
}


def certificate_thumbprint(pem: str) -> str:
    certificate = x509.load_pem_x509_certificate(require_public_certificate(pem).encode("ascii"))
    return sha256(certificate.public_bytes(Encoding.DER)).hexdigest()


def _reason(error: Exception) -> DeviceIdentityFailureReason:
    if isinstance(error, ClientError):
        code = str(error.response.get("Error", {}).get("Code", ""))
        return _ERROR_REASONS.get(code, Reason.UNAVAILABLE)
    return Reason.UNAVAILABLE


class AwsIotDeviceIdentityProvider:
    def __init__(
        self,
        client: IoTClient,
        *,
        naming: AwsIotThingNaming,
        policy_name: str,
        account_id: str,
    ) -> None:
        if _ACCOUNT_ID.fullmatch(account_id) is None:
            raise ValueError("the account id must be 12 digits")
        if _POLICY_NAME.fullmatch(policy_name) is None:
            raise ValueError("the device policy name is not valid")
        self._client = client
        self._naming = naming
        self._policy_name = policy_name
        partition, region = client.meta.partition, client.meta.region_name
        self._certificate_arn_prefix = f"arn:{partition}:iot:{region}:{account_id}:cert/"
        self._certificate_arn = re.compile(
            rf"^arn:{re.escape(partition)}:iot:{re.escape(region)}:{account_id}"
            r":cert/([0-9a-fA-F]{64})$"
        )

    @property
    def provider_key(self) -> str:
        return AWS_IOT_PROVIDER_KEY

    async def create_identity(self, device_integration_id: str) -> Mapping[str, str]:
        thing = self._naming.identity_name(device_integration_id)
        response = await self._call(
            "create_identity",
            lambda: self._client.create_thing(
                thingName=thing,
                attributePayload={
                    "attributes": {DEVICE_INTEGRATION_ATTRIBUTE: device_integration_id}
                },
            ),
        )
        if response.get("thingName", thing) != thing:
            raise DeviceIdentityFailure(Reason.CONTRACT_VIOLATION, "create_identity")
        details = {"thing_name": thing}
        thing_arn = response.get("thingArn")
        if thing_arn:
            details["thing_arn"] = thing_arn
        return details

    async def create_certificate(
        self, device_integration_id: str, csr_pem: str
    ) -> IssuedCertificate:
        thing = self._naming.identity_name(device_integration_id)
        response = await self._call(
            "create_certificate",
            lambda: self._client.create_certificate_from_csr(
                certificateSigningRequest=csr_pem, setAsActive=False
            ),
        )
        certificate_id = response.get("certificateId", "")
        if _CERTIFICATE_ID.fullmatch(certificate_id) is None:
            raise DeviceIdentityFailure(Reason.CONTRACT_VIOLATION, "create_certificate")
        pem = response.get("certificatePem", "")
        certificate_arn = response.get("certificateArn", "")
        try:
            thumbprint: str | None = certificate_thumbprint(pem)
        except ValueError:
            thumbprint = None
        if thumbprint != certificate_id or certificate_arn != self._arn(certificate_id):
            await self._discard(certificate_id)
            raise DeviceIdentityFailure(Reason.CONTRACT_VIOLATION, "create_certificate")
        return IssuedCertificate(
            certificate_fingerprint=certificate_id,
            certificate_pem=pem,
            provider_details={"certificate_arn": certificate_arn, "thing_name": thing},
        )

    async def attach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None:
        thing = self._naming.identity_name(device_integration_id)
        target = self._arn(certificate_fingerprint)
        holders = await self._principal_things("attach_certificate", target)
        if holders - {thing}:
            raise DeviceIdentityFailure(Reason.CONFLICT, "attach_certificate")
        await self._void(
            "attach_certificate",
            lambda: self._client.attach_policy(policyName=self._policy_name, target=target),
        )
        if thing not in holders:
            await self._void(
                "attach_certificate",
                lambda: self._client.attach_thing_principal(
                    thingName=thing, principal=target, thingPrincipalType=EXCLUSIVE_THING
                ),
            )

    async def set_certificate_status(
        self, certificate_fingerprint: str, status: ProviderCertificateStatus
    ) -> None:
        certificate_id = self._certificate_id(certificate_fingerprint)
        wire = _CERTIFICATE_STATUS[status]
        tolerated = frozenset() if status is ProviderCertificateStatus.ACTIVE else {Reason.CONFLICT}
        await self._void(
            "set_certificate_status",
            lambda: self._client.update_certificate(certificateId=certificate_id, newStatus=wire),
            tolerate=tolerated,
        )

    async def detach_certificate(
        self, device_integration_id: str, certificate_fingerprint: str
    ) -> None:
        thing = self._naming.identity_name(device_integration_id)
        target = self._arn(certificate_fingerprint)
        for policy in await self._attached_policies(target):
            await self._detach_policy(policy, target)
        if thing in await self._principal_things("detach_certificate", target):
            await self._void(
                "detach_certificate",
                lambda: self._client.detach_thing_principal(thingName=thing, principal=target),
                tolerate={Reason.NOT_FOUND},
            )

    async def delete_certificate(self, certificate_fingerprint: str) -> None:
        certificate_id = self._certificate_id(certificate_fingerprint)
        await self._void(
            "delete_certificate",
            lambda: self._client.delete_certificate(certificateId=certificate_id),
            tolerate={Reason.NOT_FOUND},
        )

    async def delete_identity(self, device_integration_id: str) -> None:
        thing = self._naming.identity_name(device_integration_id)
        await self._void(
            "delete_identity",
            lambda: self._client.delete_thing(thingName=thing),
            tolerate={Reason.NOT_FOUND},
        )

    async def list_identity_certificates(self, device_integration_id: str) -> frozenset[str]:
        thing = self._naming.identity_name(device_integration_id)
        principals: list[str] = []
        request: ListThingPrincipalsRequestTypeDef = {"thingName": thing, "maxResults": PAGE_SIZE}
        try:
            while True:
                page = await self._call(
                    "list_identity_certificates",
                    partial(self._client.list_thing_principals, **request),
                )
                principals.extend(page.get("principals", []))
                token = page.get("nextToken")
                if not token:
                    break
                request = {**request, "nextToken": token}
        except DeviceIdentityFailure as failure:
            if failure.reason is Reason.NOT_FOUND:
                return frozenset()
            raise
        return frozenset(
            match.group(1).lower()
            for principal in principals
            if (match := self._certificate_arn.fullmatch(principal)) is not None
        )

    async def list_certificate_identities(self, certificate_fingerprint: str) -> frozenset[str]:
        return await self._principal_things(
            "list_certificate_identities", self._arn(certificate_fingerprint)
        )

    async def list_device_integration_ids(self) -> frozenset[str]:
        found: set[str] = set()
        request: ListThingsRequestTypeDef = {
            "attributeName": DEVICE_INTEGRATION_ATTRIBUTE,
            "attributeValue": DEVICE_INTEGRATION_ATTRIBUTE_PREFIX,
            "usePrefixAttributeValue": True,
            "maxResults": PAGE_SIZE,
        }
        while True:
            page = await self._call(
                "list_device_integration_ids",
                partial(self._client.list_things, **request),
            )
            for thing in page.get("things", []):
                owner = self._naming.device_integration_id_of(thing.get("thingName", ""))
                attributes = thing.get("attributes", {})
                if owner is not None and attributes.get(DEVICE_INTEGRATION_ATTRIBUTE) == owner:
                    found.add(owner)
            token = page.get("nextToken")
            if not token:
                return frozenset(found)
            request = {**request, "nextToken": token}

    async def _principal_things(self, operation: str, target: str) -> frozenset[str]:
        things: list[str] = []
        request: ListPrincipalThingsRequestTypeDef = {"principal": target, "maxResults": PAGE_SIZE}
        while True:
            page = await self._call(
                operation, partial(self._client.list_principal_things, **request)
            )
            things.extend(page.get("things", []))
            token = page.get("nextToken")
            if not token:
                return frozenset(things)
            request = {**request, "nextToken": token}

    async def _attached_policies(self, target: str) -> list[str]:
        names: list[str] = []
        request: ListAttachedPoliciesRequestTypeDef = {"target": target, "pageSize": PAGE_SIZE}
        while True:
            page = await self._call(
                "detach_certificate",
                partial(self._client.list_attached_policies, **request),
            )
            names.extend(
                policy["policyName"]
                for policy in page.get("policies", [])
                if "policyName" in policy
            )
            marker = page.get("nextMarker")
            if not marker:
                return names
            request = {**request, "marker": marker}

    async def _detach_policy(self, policy: str, target: str) -> None:
        await self._void(
            "detach_certificate",
            lambda: self._client.detach_policy(policyName=policy, target=target),
            tolerate={Reason.NOT_FOUND},
        )

    async def _discard(self, certificate_id: str) -> None:
        try:
            await self.delete_certificate(certificate_id)
        except DeviceIdentityFailure:
            return

    def _certificate_id(self, certificate_fingerprint: str) -> str:
        if _CERTIFICATE_ID.fullmatch(certificate_fingerprint) is None:
            raise ValueError("a certificate fingerprint is 64 lowercase hex characters")
        return certificate_fingerprint

    def _arn(self, certificate_fingerprint: str) -> str:
        return self._certificate_arn_prefix + self._certificate_id(certificate_fingerprint)

    async def _call(self, operation: str, call: Callable[[], T]) -> T:
        try:
            return await asyncio.to_thread(call)
        except (ClientError, BotoCoreError) as error:
            raise DeviceIdentityFailure(_reason(error), operation) from error

    async def _void(
        self,
        operation: str,
        call: Callable[[], object],
        *,
        tolerate: Set[DeviceIdentityFailureReason] = frozenset(),
    ) -> None:
        try:
            await self._call(operation, call)
        except DeviceIdentityFailure as failure:
            if failure.reason not in tolerate:
                raise
