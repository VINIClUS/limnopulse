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
