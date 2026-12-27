from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from limnopulse_core.core.errors import (
    BillingProviderError,
    BillingProviderErrorCode,
    LimnopulseError,
    NotFoundError,
)
from limnopulse_core.domain.billing import BillingAccount

RETRIEVAL_TIMED_OUT = "retrieval_timed_out"
PROVIDER_ERROR_CODES = frozenset({code.value for code in BillingProviderErrorCode}) | {
    RETRIEVAL_TIMED_OUT
}


class TenantResult(StrEnum):
    SAVED = "saved"
    UNCHANGED = "unchanged"
    SUPERSEDED = "superseded"
    NO_ACCOUNT = "no_account"
    SUBSCRIPTION_MISSING = "subscription_missing"
    PROVIDER_RETRYABLE = "provider_retryable"
    PROVIDER_REFUSED = "provider_refused"
    CONFLICT = "conflict"
    INVALID_WRITE = "invalid_write"
    FAILED = "failed"


class RecountResult(StrEnum):
    UNCHANGED = "unchanged"
    INITIALIZED = "initialized"
    REPAIRED = "repaired"
    CONFLICT = "conflict"
    FAILED = "failed"


class EventCategory(StrEnum):
    PROCESSED = "processed"
    ALREADY_PROCESSED = "already_processed"
    UNMAPPED = "unmapped"
    INCONSISTENT = "inconsistent"
    PROVIDER_REFUSED = "provider_refused"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    STORE_UNAVAILABLE = "store_unavailable"
    CONFLICT = "conflict"
    INVALID = "invalid"
    WRONG_MODE = "wrong_mode"
    INVALID_WRITE = "invalid_write"
    UNEXPECTED = "unexpected"


class PassResult(StrEnum):
    COMPLETED = "completed"
    PARTIAL = "partial"
    FAILED = "failed"


class BillingMetrics(Protocol):
    def record(self, name: str, value: float = 1, **labels: str) -> None: ...


@dataclass(frozen=True, slots=True)
class TenantOutcome:
    result: TenantResult
    account: BillingAccount | None = None


class EvidenceUnavailable(LimnopulseError):
    def __init__(self, code: str, *, retryable: bool) -> None:
        super().__init__(f"the provider evidence is unavailable: {code}")
        self.code = code
        self.retryable = retryable


class EvidenceExpired(LimnopulseError):
    pass


def evidence_failure(error: Exception) -> EvidenceUnavailable | None:
    if isinstance(error, NotFoundError):
        return EvidenceUnavailable(BillingProviderErrorCode.OBJECT_MISSING.value, retryable=False)
    if isinstance(error, BillingProviderError):
        return EvidenceUnavailable(error.code.value, retryable=error.retryable)
    if isinstance(error, TimeoutError):
        return EvidenceUnavailable(RETRIEVAL_TIMED_OUT, retryable=True)
    return None
