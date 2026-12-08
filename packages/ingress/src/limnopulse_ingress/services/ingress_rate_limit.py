from collections import OrderedDict
from typing import NamedTuple

from limnopulse_core.domain.ingestion import bucket_refill_per_second, preauth_bucket_capacity

PREAUTH_GLOBAL_KEY = "*"
_GLOBAL_KEYS = 1


class TokenBucketRateLimiter:
    def __init__(self, *, capacity: int, refill_per_second: float, max_keys: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        if not refill_per_second > 0:
            raise ValueError("refill_per_second must be positive")
        if max_keys < 1:
            raise ValueError("max_keys must be at least 1")
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.max_keys = max_keys
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._buckets)

    def try_acquire(self, key: str, *, now: float) -> float | None:
        bucket = self._buckets.get(key)
        if bucket is None:
            while len(self._buckets) >= self.max_keys:
                self._buckets.popitem(last=False)
            tokens = float(self.capacity)
        else:
            self._buckets.move_to_end(key)
            stored, last = bucket
            elapsed = max(0.0, now - last)
            tokens = min(float(self.capacity), stored + elapsed * self.refill_per_second)
            now = max(now, last)
        if tokens >= 1:
            self._buckets[key] = (tokens - 1, now)
            return None
        self._buckets[key] = (tokens, now)
        return (1 - tokens) / self.refill_per_second


class IngressRateLimiters(NamedTuple):
    preauth_global: TokenBucketRateLimiter
    preauth: TokenBucketRateLimiter
    account: TokenBucketRateLimiter


def ingress_rate_limiters(
    *,
    preauth_global_per_minute: int,
    preauth_per_minute: int,
    account_per_minute: int,
    account_burst: int,
    max_keys: int,
) -> IngressRateLimiters:
    return IngressRateLimiters(
        preauth_global=TokenBucketRateLimiter(
            capacity=preauth_bucket_capacity(preauth_global_per_minute),
            refill_per_second=bucket_refill_per_second(preauth_global_per_minute),
            max_keys=_GLOBAL_KEYS,
        ),
        preauth=TokenBucketRateLimiter(
            capacity=preauth_bucket_capacity(preauth_per_minute),
            refill_per_second=bucket_refill_per_second(preauth_per_minute),
            max_keys=max_keys,
        ),
        account=TokenBucketRateLimiter(
            capacity=account_burst,
            refill_per_second=bucket_refill_per_second(account_per_minute),
            max_keys=max_keys,
        ),
    )
