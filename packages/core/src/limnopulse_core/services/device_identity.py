from enum import StrEnum
from typing import Protocol, runtime_checkable


class DeviceIdentityFailureReason(StrEnum):
    UNAVAILABLE = "unavailable"
    THROTTLED = "throttled"
    UNAUTHORIZED = "unauthorized"
    NOT_FOUND = "not_found"
    REJECTED = "rejected"
    CONFLICT = "conflict"
    CONTRACT_VIOLATION = "contract_violation"


RETRYABLE_IDENTITY_FAILURES = frozenset(
    {
        DeviceIdentityFailureReason.UNAVAILABLE,
        DeviceIdentityFailureReason.THROTTLED,
        DeviceIdentityFailureReason.UNAUTHORIZED,
        DeviceIdentityFailureReason.NOT_FOUND,
    }
)


class DeviceIdentityFailure(Exception):
    def __init__(self, reason: DeviceIdentityFailureReason, operation: str) -> None:
        super().__init__(f"device identity {operation} failed: {reason.value}")
        self.reason = reason
        self.operation = operation

    @property
    def retryable(self) -> bool:
        return self.reason in RETRYABLE_IDENTITY_FAILURES


@runtime_checkable
class DeviceIdentityDirectory(Protocol):
    async def list_device_integration_ids(self) -> frozenset[str]: ...
