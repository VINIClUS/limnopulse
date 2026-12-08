from collections.abc import Sequence
from typing import Any

from pydantic import ValidationError

from limnopulse_core.domain.ingestion import MAX_VALIDATION_ERRORS

_FIXED_MESSAGES = {"missing": "field required", "extra_forbidden": "extra fields not permitted"}
_DEFAULT_MESSAGE = "invalid value"


def _loc_without_client_keys(loc: Sequence[str | int], error_type: str) -> list[str | int]:
    redacted = list(loc[:-1] if error_type == "extra_forbidden" else loc)
    if "source_metadata" in redacted:
        redacted = redacted[: redacted.index("source_metadata") + 1]
    return redacted


def redacted_validation_detail(
    exc: ValidationError, *, loc_prefix: Sequence[str | int] = ("body",)
) -> list[dict[str, Any]]:
    errors = exc.errors(include_input=False, include_context=False, include_url=False)
    return [
        {
            "loc": [*loc_prefix, *_loc_without_client_keys(error["loc"], error["type"])],
            "msg": _FIXED_MESSAGES.get(error["type"], _DEFAULT_MESSAGE),
            "type": error["type"],
        }
        for error in errors[:MAX_VALIDATION_ERRORS]
    ]
