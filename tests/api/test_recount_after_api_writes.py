from collections.abc import Iterator

import pytest

from limnopulse_api.core.config import Settings
from limnopulse_core.domain.billing import EnforcementMode
from tests.support.ingestion_dynamo_fake import IngestionDynamoClient
from tests.support.quota_farm import Farm, open_farm
from tests.support.recount_farm import (
    a_counter_first_made_by_the_api_is_initialized_by_the_recount,
    an_api_write_during_the_recount_is_kept,
    the_recount_agrees_with_the_api_writes,
)


@pytest.fixture
def farm(mode: EnforcementMode, monkeypatch: pytest.MonkeyPatch) -> Iterator[Farm]:
    config = Settings(app_env="test", billing_enforcement=mode)
    yield from open_farm(monkeypatch, config, IngestionDynamoClient())


@pytest.mark.parametrize("mode", EnforcementMode)
def test_the_recount_agrees_with_the_api_writes(mode: EnforcementMode, farm: Farm) -> None:
    the_recount_agrees_with_the_api_writes(farm, mode)


@pytest.mark.parametrize("mode", [EnforcementMode.AUDIT])
def test_a_counter_first_made_by_the_api_is_initialized_by_the_recount(farm: Farm) -> None:
    a_counter_first_made_by_the_api_is_initialized_by_the_recount(farm)


@pytest.mark.parametrize("mode", EnforcementMode)
def test_an_api_write_during_the_recount_is_kept(farm: Farm) -> None:
    an_api_write_during_the_recount_is_kept(farm)
