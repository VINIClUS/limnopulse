import math
import random as _random
from collections.abc import Callable


def full_jitter_backoff_seconds(
    attempt: int,
    *,
    base: int = 30,
    cap: int = 900,
    random: Callable[[], float] = _random.random,
) -> int:
    window: int = min(cap, base * 2 ** (min(max(attempt, 1), 64) - 1))
    return max(math.ceil(random() * window), 1)
