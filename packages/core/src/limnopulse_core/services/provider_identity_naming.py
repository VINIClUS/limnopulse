import re
from typing import Protocol, runtime_checkable

ENVIRONMENT_NAME_PATTERN = r"^[a-z][a-z0-9]{0,15}$"

_ENVIRONMENT_NAME = re.compile(ENVIRONMENT_NAME_PATTERN)


def require_environment_name(value: str) -> str:
    if _ENVIRONMENT_NAME.fullmatch(value) is None:
        raise ValueError("environment name must match " + ENVIRONMENT_NAME_PATTERN)
    return value


@runtime_checkable
class ProviderIdentityNaming(Protocol):
    @property
    def provider_key(self) -> str: ...

    @property
    def identity_prefix(self) -> str: ...

    def identity_name(self, device_integration_id: str) -> str: ...

    def device_integration_id_of(self, identity_name: str) -> str | None: ...
