from enum import StrEnum


class LimnopulseError(Exception):
    """Base application error."""


class AuthError(LimnopulseError):
    """Identity could not be authenticated."""


class NotFoundError(LimnopulseError):
    """Requested resource was not found."""


class ConflictError(LimnopulseError):
    """Conditional write or version conflict."""


class TelemetryQueryError(LimnopulseError):
    """Telemetry backend could not satisfy a query."""


class IdentityEmailError(LimnopulseError):
    """Cognito did not provide a verified, usable ASCII email address."""


class IdentityServiceUnavailableError(LimnopulseError):
    """Cognito could not verify the current identity."""


class NotificationInboxUnavailableError(LimnopulseError):
    pass


class TelemetryWriteError(LimnopulseError):
    """Telemetry was not durably written; the caller must not acknowledge the input."""

    def __init__(self, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


class WorkQueueError(LimnopulseError):
    def __init__(self, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


class DeadLetterUnavailable(LimnopulseError):
    pass


class IngressStreamError(LimnopulseError):
    def __init__(self, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


class IngressRecordTooLarge(LimnopulseError):
    pass


class BillingProviderErrorCode(StrEnum):
    CONNECTION_FAILED = "connection_failed"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    RATE_LIMITED = "rate_limited"
    REQUEST_IN_PROGRESS = "request_in_progress"
    CREDENTIALS_REFUSED = "credentials_refused"
    REQUEST_REFUSED = "request_refused"
    PAYMENT_FAILED = "payment_failed"
    PAYMENT_NEEDS_CUSTOMER = "payment_needs_customer"
    OBJECT_MISSING = "object_missing"
    CUSTOMER_DELETED = "customer_deleted"
    PAYMENT_ON_EXPIRED_SUBSCRIPTION = "payment_on_expired_subscription"
    INVALID_FACTS = "invalid_facts"
    MODE_MISMATCH = "mode_mismatch"
    CURRENCY_MISMATCH = "currency_mismatch"
    PRICE_CATALOG_MISMATCH = "price_catalog_mismatch"
    PRICE_WITHOUT_AMOUNT = "price_without_amount"
    UNKNOWN_PRICE = "unknown_price"
    UNEXPECTED_SUBSCRIPTION_ITEMS = "unexpected_subscription_items"
    UNKNOWN_SUBSCRIPTION_STATUS = "unknown_subscription_status"
    UNKNOWN_END_REASON = "unknown_end_reason"
    MISSING_END_INSTANT = "missing_end_instant"
    UNKNOWN_INVOICE_STATUS = "unknown_invoice_status"
    MISSING_SETTLEMENT_INSTANT = "missing_settlement_instant"
    MISSING_INVOICE_PAYMENTS = "missing_invoice_payments"
    MISSING_CHECKOUT_URL = "missing_checkout_url"
    UNKNOWN_CHECKOUT_STATUS = "unknown_checkout_status"
    PORTAL_NOT_CONFIGURED = "portal_not_configured"
    PORTAL_CONFIGURATION_REFUSED = "portal_configuration_refused"


class BillingProviderError(LimnopulseError):
    def __init__(self, message: str, *, retryable: bool, code: BillingProviderErrorCode) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.code = code


class ProviderEventRejection(StrEnum):
    MODE_MISMATCH = "mode_mismatch"
    VERSION_MISMATCH = "version_mismatch"
    MALFORMED = "malformed"


class ProviderEventRejected(LimnopulseError):
    def __init__(self, reason: ProviderEventRejection, *, event_id: str | None = None) -> None:
        super().__init__(f"a signed provider event was rejected: {reason.value}")
        self.reason = reason
        self.event_id = event_id


class QuotaDeniedError(LimnopulseError):
    def __init__(self, code: str, dimension: str | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.dimension = dimension


class EntitlementsUnavailableError(LimnopulseError):
    pass
