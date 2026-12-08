from collections import OrderedDict

from limnopulse_core.domain.ingestion import bucket_refill_per_second

PROVIDER_INTEGRATION_BURST = 60
PROVIDER_INTEGRATION_PER_MINUTE = 120
PROVIDER_INTEGRATION_MAX_KEYS = 10_000


class DeviceIntegrationRateLimiter:
    def __init__(self, *, capacity: int, per_minute: int, max_keys: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        if per_minute < 1:
            raise ValueError("per_minute must be at least 1")
        if max_keys < 1:
            raise ValueError("max_keys must be at least 1")
        self.capacity = capacity
        self.refill_per_second = bucket_refill_per_second(per_minute)
        self.max_keys = max_keys
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def try_acquire(self, key: str, *, now: float) -> float | None:
        bucket = self._buckets.get(key)
        if bucket is None:
            while len(self._buckets) >= self.max_keys:
                self._buckets.popitem(last=False)
            tokens = float(self.capacity)
        else:
            self._buckets.move_to_end(key)
            stored, last = bucket
            tokens = min(
                float(self.capacity), stored + max(0.0, now - last) * self.refill_per_second
            )
            now = max(now, last)
        if tokens >= 1:
            self._buckets[key] = (tokens - 1, now)
            return None
        self._buckets[key] = (tokens, now)
        return (1 - tokens) / self.refill_per_second


def provider_integration_limiter() -> DeviceIntegrationRateLimiter:
    return DeviceIntegrationRateLimiter(
        capacity=PROVIDER_INTEGRATION_BURST,
        per_minute=PROVIDER_INTEGRATION_PER_MINUTE,
        max_keys=PROVIDER_INTEGRATION_MAX_KEYS,
    )
