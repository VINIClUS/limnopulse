from collections.abc import Sequence

from limnopulse_stream.liveness import HEALTHCHECK, healthcheck


def run(argv: Sequence[str]) -> int:
    if list(argv) == [HEALTHCHECK]:
        return healthcheck()
    from limnopulse_stream.job import main

    return main()
