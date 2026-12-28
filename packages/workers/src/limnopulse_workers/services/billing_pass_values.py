from collections.abc import Mapping
from dataclasses import dataclass, replace
from enum import StrEnum

from limnopulse_workers.services.billing_notices import NOTICE_METRIC, NoticeResult
from limnopulse_workers.services.billing_outcomes import PassResult

ROLE = "billing-worker"
ROLE_DIMENSION = "Role"
RETRYABLE_DIMENSION = "Retryable"
REACHED_NOBODY = frozenset({NoticeResult.UNDELIVERED.value, NoticeResult.NO_MEMBER.value})


class PassMetric(StrEnum):
    PROVIDER_ERRORS = "BillingProviderErrors"
    PASSES_FAILED = "BillingPassesFailed"
    UNREAD_ACCOUNTS = "BillingUnreadAccounts"
    NOTICES_UNDELIVERED = "BillingNoticesUndelivered"
    OLDEST_RECONCILIATION_AGE = "BillingOldestReconciliationAgeSeconds"


@dataclass(frozen=True, slots=True)
class PassValue:
    metric: PassMetric
    value: float
    retryable: bool | None = None

    @property
    def dimensions(self) -> dict[str, str]:
        if self.retryable is None:
            return {ROLE_DIMENSION: ROLE}
        return {ROLE_DIMENSION: ROLE, RETRYABLE_DIMENSION: str(self.retryable).lower()}


@dataclass(frozen=True, slots=True)
class PassCounts:
    retryable_errors: float = 0
    final_errors: float = 0
    passes_failed: float = 0
    notices_undelivered: float = 0
    unread_accounts: float = 0
    oldest_age_seconds: float | None = None


def counted(counts: PassCounts, name: str, value: float, labels: Mapping[str, str]) -> PassCounts:
    match name:
        case "billing_provider_errors_total" if labels["retryable"] == "true":
            return replace(counts, retryable_errors=counts.retryable_errors + value)
        case "billing_provider_errors_total":
            return replace(counts, final_errors=counts.final_errors + value)
        case "billing_passes_total" if labels["result"] == PassResult.FAILED.value:
            return replace(counts, passes_failed=counts.passes_failed + value)
        case found if found == NOTICE_METRIC and labels["result"] in REACHED_NOBODY:
            return replace(counts, notices_undelivered=counts.notices_undelivered + value)
        case "billing_unread_accounts":
            return replace(counts, unread_accounts=max(counts.unread_accounts, value))
        case "billing_oldest_reconciliation_age_seconds":
            return replace(counts, oldest_age_seconds=value)
        case _:
            return counts


def carried(unsent: PassCounts, later: PassCounts) -> PassCounts:
    return PassCounts(
        retryable_errors=unsent.retryable_errors + later.retryable_errors,
        final_errors=unsent.final_errors + later.final_errors,
        passes_failed=unsent.passes_failed + later.passes_failed,
        notices_undelivered=unsent.notices_undelivered + later.notices_undelivered,
        unread_accounts=max(unsent.unread_accounts, later.unread_accounts),
        oldest_age_seconds=later.oldest_age_seconds,
    )


def pass_values(counts: PassCounts) -> tuple[PassValue, ...]:
    values = (
        PassValue(PassMetric.PROVIDER_ERRORS, counts.retryable_errors, retryable=True),
        PassValue(PassMetric.PROVIDER_ERRORS, counts.final_errors, retryable=False),
        PassValue(PassMetric.PASSES_FAILED, counts.passes_failed),
        PassValue(PassMetric.UNREAD_ACCOUNTS, counts.unread_accounts),
        PassValue(PassMetric.NOTICES_UNDELIVERED, counts.notices_undelivered),
    )
    if counts.oldest_age_seconds is None:
        return values
    return (*values, PassValue(PassMetric.OLDEST_RECONCILIATION_AGE, counts.oldest_age_seconds))
