from hypothesis import given
from hypothesis import strategies as st

from limnopulse_workers.telemetry_ingest_limits import DeviceIntegrationRateLimiter


def test_an_out_of_order_reading_never_moves_the_bucket_back() -> None:
    limiter = DeviceIntegrationRateLimiter(capacity=1, per_minute=60, max_keys=10)

    assert limiter.try_acquire("a", now=100.0) is None
    assert limiter.try_acquire("a", now=99.5) is not None
    assert limiter.try_acquire("a", now=100.5) is not None
    assert limiter.try_acquire("a", now=101.0) is None


@given(
    capacity=st.integers(min_value=1, max_value=20),
    per_minute=st.integers(min_value=1, max_value=600),
    readings=st.lists(
        st.floats(min_value=0.0, max_value=300.0, allow_nan=False), min_size=1, max_size=200
    ),
)
def test_granted_readings_never_exceed_the_burst_plus_the_refill_of_the_latest_clock(
    capacity: int, per_minute: int, readings: list[float]
) -> None:
    limiter = DeviceIntegrationRateLimiter(capacity=capacity, per_minute=per_minute, max_keys=10)
    first = readings[0]
    granted = sum(limiter.try_acquire("a", now=now) is None for now in readings)

    elapsed = max(readings) - first
    assert granted <= capacity + elapsed * limiter.refill_per_second + 1e-6
