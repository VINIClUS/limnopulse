import asyncio
import random as _random
from collections.abc import Awaitable, Callable, Mapping

from botocore.exceptions import ClientError

from limnopulse_core.core.errors import ConflictError

CONFLICT_ATTEMPTS = 10
CONFLICT_BASE_SECONDS = 0.05
CONFLICT_CAP_SECONDS = 0.8
CONFLICT_MAX_WAIT_SECONDS = 4.75


def is_pure_transaction_conflict(exc: BaseException) -> bool:
    if not isinstance(exc, ClientError):
        return False
    code = exc.response.get("Error", {}).get("Code")
    if code == "TransactionConflictException":
        return True
    reasons = exc.response.get("CancellationReasons")
    if code != "TransactionCanceledException" or not isinstance(reasons, list):
        return False
    codes = {reason.get("Code") if isinstance(reason, Mapping) else None for reason in reasons}
    return codes - {"None"} == {"TransactionConflict"}


def conflict_backoff_seconds(
    attempt: int, *, random: Callable[[], float] = _random.random
) -> float:
    exponent = min(max(attempt, 1), 32) - 1
    return random() * min(CONFLICT_CAP_SECONDS, CONFLICT_BASE_SECONDS * 2.0**exponent)


async def retry_transaction_conflicts[T](
    write: Callable[[], Awaitable[T]],
    *,
    attempts: int = CONFLICT_ATTEMPTS,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    random: Callable[[], float] = _random.random,
) -> T:
    if attempts < 1:
        raise ValueError("a write needs at least one attempt")
    attempt = 1
    while True:
        try:
            return await write()
        except ClientError as exc:
            if attempt >= attempts or not is_pure_transaction_conflict(exc):
                raise
        await sleep(conflict_backoff_seconds(attempt, random=random))
        attempt += 1


async def commit_transaction(write: Callable[[], Awaitable[None]]) -> None:
    try:
        await retry_transaction_conflicts(write)
    except ClientError as exc:
        if is_pure_transaction_conflict(exc):
            raise ConflictError("another write holds the same item") from exc
        raise
