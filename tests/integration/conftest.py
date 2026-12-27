import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import EndpointConnectionError

from scripts.dev.init_dynamodb import ensure_table
from tests.support.notification_relay import RelayWorld, build_roles
from tests.support.novu_fake import NovuFake, running_novu_fake

DYNAMODB_URL = os.getenv("INGESTION_DYNAMODB_URL", "http://127.0.0.1:8001")


@pytest.fixture(scope="session")
def binaries(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_roles(tmp_path_factory.mktemp("notification-bin"))


def _options() -> dict[str, Any]:
    return {
        "region_name": "us-east-1",
        "endpoint_url": DYNAMODB_URL,
        "aws_access_key_id": "local",
        "aws_secret_access_key": "local",
        "config": Config(connect_timeout=2, read_timeout=5, retries={"max_attempts": 1}),
    }


@pytest.fixture
def dynamodb() -> Any:
    return boto3.client("dynamodb", **_options())


@pytest.fixture
def table(dynamodb: Any) -> Iterator[Any]:
    name = f"LimnopulseNotificationsIntegration-{uuid.uuid4().hex[:12]}"
    try:
        ensure_table(dynamodb, name, include_alert_indexes=True)
    except EndpointConnectionError as error:
        pytest.fail(f"start DynamoDB Local (docker compose up -d dynamodb-local): {error}")
    try:
        yield boto3.resource("dynamodb", **_options()).Table(name)
    finally:
        dynamodb.delete_table(TableName=name)


@pytest.fixture
def novu() -> Iterator[NovuFake]:
    with running_novu_fake() as fake:
        yield fake
        assert fake.peak_concurrency <= 1
        assert all(len(runs) <= 1 for runs in fake.runs.values())
        assert fake.unauthorized == 0


@pytest.fixture
def relay_world(binaries: Path, table: Any, novu: NovuFake) -> RelayWorld:
    return RelayWorld(binaries, table, DYNAMODB_URL, novu.url)
