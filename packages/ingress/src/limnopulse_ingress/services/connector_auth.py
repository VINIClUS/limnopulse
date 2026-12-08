import hmac

from limnopulse_core.domain.ingestion import (
    TRANSPORT_PROVIDER_KEYS,
    AuthenticatedSource,
    IngestCredentialStatus,
    ingest_secret_sha256,
    parse_ingest_token,
)
from limnopulse_core.domain.integrations import IntegrationAccountStatus
from limnopulse_core.domain.telemetry_v2 import SourceType
from limnopulse_core.repositories.ingestion import IngestCredentialRepository
from limnopulse_core.repositories.v2_contracts import IntegrationRepository

_DUMMY_DIGEST = "0" * 64


class IngestCredentialAuthenticator:
    def __init__(
        self, *, credentials: IngestCredentialRepository, integrations: IntegrationRepository
    ) -> None:
        self.credentials = credentials
        self.integrations = integrations

    async def authenticate(self, token: str) -> AuthenticatedSource | None:
        parsed = parse_ingest_token(token)
        if parsed is None:
            return None
        ingest_credential_id, secret = parsed
        digest = ingest_secret_sha256(secret)
        credential = await self.credentials.get_ingest_credential(ingest_credential_id)
        if credential is None:
            hmac.compare_digest(digest, _DUMMY_DIGEST)
            return None
        if not hmac.compare_digest(digest, credential.secret_sha256):
            return None
        if credential.status != IngestCredentialStatus.ACTIVE:
            return None
        account = await self.integrations.get_integration_account(
            credential.tenant_id, credential.integration_account_id
        )
        if (
            account is None
            or account.status != IntegrationAccountStatus.ACTIVE
            or account.provider_key not in TRANSPORT_PROVIDER_KEYS[SourceType.HTTPS]
        ):
            return None
        return AuthenticatedSource(
            tenant_id=credential.tenant_id,
            integration_account_id=credential.integration_account_id,
            provider_key=account.provider_key,
            ingest_credential_id=credential.ingest_credential_id,
        )
