from datetime import UTC, datetime
from typing import Any, ClassVar

import pytest

from limnopulse_api.adapters.telegram_bindings import DynamoTelegramBindingRepository

NOW = datetime(2026, 8, 13, 12, 0, tzinfo=UTC)


class ThrottledTransaction(Exception):
    response: ClassVar[dict[str, Any]] = {
        "Error": {"Code": "TransactionCanceledException"},
        "CancellationReasons": [{"Code": "ThrottlingError"}],
    }


class EndpointUnreachable(Exception):
    pass


class NoDestinationClient:
    def __init__(self, error: Exception) -> None:
        self.error = error
        self.transactions = 0

    def get_item(self, **kwargs: Any) -> dict[str, Any]:
        return {}

    def transact_write_items(self, **kwargs: Any) -> dict[str, Any]:
        self.transactions += 1
        raise self.error


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ThrottledTransaction(), EndpointUnreachable()])
async def test_stop_without_destination_reraises_a_non_conditional_failure(
    error: Exception,
) -> None:
    client = NoDestinationClient(error)
    repository = DynamoTelegramBindingRepository("domain", client)

    with pytest.raises(type(error)) as raised:
        await repository.stop(chat_id=123, sender_id=123, update_id=58, now=NOW)

    assert raised.value is error
    assert client.transactions == 1
