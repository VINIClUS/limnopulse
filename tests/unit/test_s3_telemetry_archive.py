import gzip
import hashlib
import io
import json
import threading
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from limnopulse_core.adapters.s3_telemetry_archive import S3TelemetryArchive, archive_hour_prefixes
from limnopulse_core.domain.ingestion import DeadLetter, IngressFailureCategory
from limnopulse_core.repositories.ingestion import DeadLetterSink, TelemetryArchive
from tests.support.ingestion_contract_kits import (
    RECEIVED,
    TELEMETRY_ARCHIVE_CONTRACT,
    dead_letter,
    kit_ids,
)

BUCKET = "lp-archive"
ARCHIVE = "raw/"
LETTERS = "deadletter/"
HOUR = RECEIVED.replace(minute=0)
FAULT_METHODS = {
    "put_dead_letter": "put_object",
    "delete_dead_letter": "delete_object",
    "dead_letters": "paginate",
    "archived_bodies": "paginate",
}


class StubS3:
    def __init__(self, *, page_size: int = 1000) -> None:
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple[str, dict[str, Any], threading.Thread]] = []
        self.failures: dict[str, list[BaseException]] = {}
        self.page_size = page_size

    def _record(self, method: str, kwargs: dict[str, Any]) -> None:
        self.calls.append((method, kwargs, threading.current_thread()))
        pending = self.failures.get(method)
        if pending:
            raise pending.pop(0)

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self._record("put_object", kwargs)
        self.objects[kwargs["Key"]] = kwargs["Body"]
        return {}

    def delete_object(self, **kwargs: Any) -> dict[str, Any]:
        self._record("delete_object", kwargs)
        self.objects.pop(kwargs["Key"], None)
        return {}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        self._record("get_object", kwargs)
        return {"Body": io.BytesIO(self.objects[kwargs["Key"]])}

    def get_paginator(self, operation: str) -> Any:
        assert operation == "list_objects_v2"
        client = self

        class Paginator:
            def paginate(self, **kwargs: Any) -> list[dict[str, Any]]:
                client._record("paginate", kwargs)
                keys = sorted(key for key in client.objects if key.startswith(kwargs["Prefix"]))
                if not keys:
                    return [{"KeyCount": 0}]
                size = client.page_size
                return [
                    {"Contents": [{"Key": key} for key in keys[start : start + size]]}
                    for start in range(0, len(keys), size)
                ]

        return Paginator()

    def keys(self) -> list[str]:
        return sorted(self.objects)


def make_archive(client: StubS3) -> S3TelemetryArchive:
    return S3TelemetryArchive(
        client=client, bucket=BUCKET, archive_prefix=ARCHIVE, dead_letter_prefix=LETTERS
    )


class KitSubject:
    def __init__(self) -> None:
        self.client = StubS3()
        self.archive = make_archive(self.client)
        self.sequence = 0

    def fail_next(self, operation: str, exc: BaseException) -> None:
        self.client.failures.setdefault(FAULT_METHODS[operation], []).append(exc)

    def seed_archived(self, at: datetime, body: str) -> None:
        self.sequence += 1
        self.client.objects[f"{ARCHIVE}{at:%Y/%m/%d/%H}/part-{self.sequence}"] = (
            f"{body}\n".encode()
        )


@pytest.fixture
def client() -> StubS3:
    return StubS3()


@pytest.fixture
def archive(client: StubS3) -> S3TelemetryArchive:
    return make_archive(client)


async def collect(iterator: Any) -> list[Any]:
    return [item async for item in iterator]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario", TELEMETRY_ARCHIVE_CONTRACT, ids=kit_ids(TELEMETRY_ARCHIVE_CONTRACT)
)
async def test_the_adapter_passes_the_archive_contract_kit(scenario: Any) -> None:
    await scenario(KitSubject())


def test_the_adapter_implements_both_archive_ports(client: StubS3) -> None:
    archive = make_archive(client)

    assert isinstance(archive, DeadLetterSink)
    assert isinstance(archive, TelemetryArchive)


@pytest.mark.asyncio
async def test_a_dead_letter_is_stored_as_json_under_its_body_digest(
    client: StubS3, archive: S3TelemetryArchive
) -> None:
    letter = dead_letter(body='{"n":1}', category=IngressFailureCategory.WRITE_PERMANENT)
    digest = hashlib.sha256(b'{"n":1}').hexdigest()

    await archive.put_dead_letter(letter)

    ((method, kwargs, thread),) = client.calls
    assert method == "put_object" and thread is not threading.current_thread()
    assert kwargs["Bucket"] == BUCKET
    assert kwargs["Key"] == f"{LETTERS}{digest}.json"
    assert kwargs["ContentType"] == "application/json"
    assert DeadLetter.model_validate_json(kwargs["Body"]) == letter
    assert json.loads(kwargs["Body"])["category"] == "write_permanent"


@pytest.mark.asyncio
async def test_a_dead_letter_deletes_the_object_it_was_stored_under(
    client: StubS3, archive: S3TelemetryArchive
) -> None:
    letter = dead_letter()
    await archive.put_dead_letter(letter)

    await archive.delete_dead_letter(letter)

    assert client.keys() == []
    assert client.calls[-1][:2] == (
        "delete_object",
        {"Bucket": BUCKET, "Key": f"{LETTERS}{letter.key}.json"},
    )


@pytest.mark.asyncio
async def test_dead_letters_list_only_their_own_prefix_in_key_order(
    client: StubS3, archive: S3TelemetryArchive
) -> None:
    letters = [dead_letter(body=f"{{{number}}}") for number in range(5)]
    for letter in letters:
        await archive.put_dead_letter(letter)
    client.objects[f"{ARCHIVE}{HOUR:%Y/%m/%d/%H}/part"] = b"not a letter\n"

    listed = await collect(archive.dead_letters())

    assert [item.key for item in listed] == sorted(item.key for item in letters)


@pytest.mark.asyncio
async def test_a_corrupt_dead_letter_object_is_not_silently_skipped(
    client: StubS3, archive: S3TelemetryArchive
) -> None:
    client.objects[f"{LETTERS}broken.json"] = b"{not json"

    with pytest.raises(ValueError):
        await collect(archive.dead_letters())


@pytest.mark.asyncio
async def test_archived_bodies_read_every_hour_in_order_from_plain_and_gzip_objects(
    client: StubS3, archive: S3TelemetryArchive
) -> None:
    client.objects[f"{ARCHIVE}{HOUR:%Y/%m/%d/%H}/a-plain"] = b'{"n":1}\n{"n":2}\n\n'
    client.objects[f"{ARCHIVE}{HOUR:%Y/%m/%d/%H}/b-gzip"] = gzip.compress(b'{"n":3}\r\n{"n":4}')
    next_hour = HOUR + timedelta(hours=1)
    client.objects[f"{ARCHIVE}{next_hour:%Y/%m/%d/%H}/a"] = b'{"n":5}\n'
    client.objects[f"{ARCHIVE}{next_hour + timedelta(hours=1):%Y/%m/%d/%H}/a"] = b'{"n":6}\n'

    bodies = await collect(
        archive.archived_bodies(
            start=HOUR + timedelta(minutes=10), end=next_hour + timedelta(minutes=1)
        )
    )

    assert bodies == ['{"n":1}', '{"n":2}', '{"n":3}', '{"n":4}', '{"n":5}']
    prefixes = [kwargs["Prefix"] for method, kwargs, _ in client.calls if method == "paginate"]
    assert prefixes == [f"{ARCHIVE}{HOUR:%Y/%m/%d/%H}/", f"{ARCHIVE}{next_hour:%Y/%m/%d/%H}/"]


@pytest.mark.asyncio
async def test_listing_follows_every_page() -> None:
    client = StubS3(page_size=2)
    archive = make_archive(client)
    for number in range(7):
        client.objects[f"{ARCHIVE}{HOUR:%Y/%m/%d/%H}/part-{number}"] = (
            f'{{"n":{number}}}\n'.encode()
        )

    bodies = await collect(archive.archived_bodies(start=HOUR, end=HOUR + timedelta(hours=1)))

    assert bodies == [f'{{"n":{number}}}' for number in range(7)]


@pytest.mark.asyncio
async def test_an_hour_without_objects_yields_nothing(archive: S3TelemetryArchive) -> None:
    assert await collect(archive.archived_bodies(start=HOUR, end=HOUR + timedelta(hours=2))) == []


@pytest.mark.asyncio
async def test_a_range_with_naive_bounds_is_refused(archive: S3TelemetryArchive) -> None:
    with pytest.raises(ValueError):
        await collect(archive.archived_bodies(start=datetime(2026, 1, 1), end=RECEIVED))


def test_hour_prefixes_are_utc_hours_whatever_the_offset_of_the_bounds() -> None:
    offset = timezone(timedelta(hours=-3))
    start = datetime(2026, 10, 30, 22, 30, tzinfo=offset)
    end = datetime(2026, 10, 31, 0, 0, tzinfo=offset)

    assert list(archive_hour_prefixes("raw/", start=start, end=end)) == [
        "raw/2026/10/31/01/",
        "raw/2026/10/31/02/",
    ]


def test_hour_prefixes_of_a_range_ending_on_the_hour_exclude_that_hour() -> None:
    start = datetime(2026, 10, 30, 10, 0, tzinfo=UTC)

    assert list(archive_hour_prefixes("raw/", start=start, end=start + timedelta(hours=2))) == [
        "raw/2026/10/30/10/",
        "raw/2026/10/30/11/",
    ]
    assert list(archive_hour_prefixes("raw/", start=start, end=start)) == []


def test_hour_prefixes_cross_day_and_year_boundaries() -> None:
    start = datetime(2026, 12, 31, 23, 15, tzinfo=UTC)
    end = datetime(2027, 1, 1, 1, 30, tzinfo=UTC)

    assert list(archive_hour_prefixes("raw/", start=start, end=end)) == [
        "raw/2026/12/31/23/",
        "raw/2027/01/01/00/",
        "raw/2027/01/01/01/",
    ]
