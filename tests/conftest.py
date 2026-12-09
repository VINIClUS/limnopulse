"""Suite-wide fixtures."""

import logging
import os
from collections.abc import Iterator

import pytest
from hypothesis import settings

from limnopulse_core.adapters.telemetry_metrics_log import METRICS_LOGGER

settings.register_profile(
    "ci",
    settings.get_profile("ci"),
    derandomize=True,
    deadline=None,
    max_examples=200,
    print_blob=True,
)
settings.register_profile("dev", max_examples=100, deadline=None)
settings.load_profile("ci" if os.environ.get("CI") == "true" else "dev")


@pytest.fixture(autouse=True)
def _restore_the_metrics_logger() -> Iterator[None]:
    """An ingest-on `create_app` configures this process-global logger (level, its own stream
    handler, `propagate=False`; #116), so restore it: no test inherits another test's app."""
    logger = logging.getLogger(METRICS_LOGGER)
    level, handlers, propagate = logger.level, list(logger.handlers), logger.propagate
    yield
    logger.setLevel(level)
    logger.handlers[:] = handlers
    logger.propagate = propagate
