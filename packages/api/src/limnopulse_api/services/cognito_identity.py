from asyncio import to_thread
from collections.abc import Mapping
from typing import Any, Protocol

from botocore.exceptions import BotoCoreError, ClientError
from email_validator import EmailNotValidError, validate_email

from limnopulse_core.auth.models import Principal
from limnopulse_core.core.errors import (
    AuthError,
    IdentityEmailError,
    IdentityServiceUnavailableError,
)

COGNITO_GET_USER_SCOPE = "aws.cognito.signin.user.admin"


class CognitoGetUserClient(Protocol):
    def get_user(self, *, AccessToken: str) -> Mapping[str, Any]:
        raise NotImplementedError


class VerifiedEmailReader(Protocol):
    async def verify(self, principal: Principal) -> str:
        raise NotImplementedError


class CognitoIdentityVerifier:
    def __init__(self, client: CognitoGetUserClient) -> None:
        self.client = client

    async def verify(self, principal: Principal) -> str:
        token = principal.access_token
        if token is None or COGNITO_GET_USER_SCOPE not in principal.scopes:
            raise AuthError("access token cannot authorize Cognito GetUser")

        try:
            response = await to_thread(self.client.get_user, AccessToken=token)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "NotAuthorizedException":
                raise AuthError("invalid Cognito access token") from exc
            raise IdentityServiceUnavailableError("identity service unavailable") from exc
        except BotoCoreError as exc:
            raise IdentityServiceUnavailableError("identity service unavailable") from exc

        attributes = self._attributes(response)
        if attributes.get("sub") != principal.cognito_sub:
            raise AuthError("Cognito subject mismatch")

        email = attributes.get("email")
        if email is None or attributes.get("email_verified", "").lower() != "true":
            raise IdentityEmailError("a verified email address is required")

        try:
            result = validate_email(email, check_deliverability=False)
        except EmailNotValidError as exc:
            raise IdentityEmailError("a valid email address is required") from exc
        if result.smtputf8 or result.ascii_email is None:
            raise IdentityEmailError("an ASCII-compatible email address is required")

        return result.ascii_email

    def _attributes(self, response: Mapping[str, Any]) -> dict[str, str]:
        parsed: dict[str, str] = {}
        for attribute in response.get("UserAttributes", []):
            if not isinstance(attribute, dict):
                continue
            name = attribute.get("Name")
            value = attribute.get("Value")
            if isinstance(name, str) and isinstance(value, str):
                parsed[name] = value
        return parsed


class DevIdentityVerifier:
    """Accept the explicitly supplied local development identity email.

    Development authentication is restricted to local and test environments by
    Settings, so it has no Cognito access token to send to GetUser. It still
    applies the same email syntax and ASCII boundary as the production verifier.
    """

    async def verify(self, principal: Principal) -> str:
        email = principal.email
        if email is None:
            raise IdentityEmailError("a verified email address is required")
        try:
            result = validate_email(email, check_deliverability=False, test_environment=True)
        except EmailNotValidError as exc:
            raise IdentityEmailError("a valid email address is required") from exc
        if result.smtputf8 or result.ascii_email is None:
            raise IdentityEmailError("an ASCII-compatible email address is required")
        return result.ascii_email
