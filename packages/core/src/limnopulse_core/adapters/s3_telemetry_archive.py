import asyncio
import gzip
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from limnopulse_core.domain.ingestion import DeadLetter

_HOUR = timedelta(hours=1)


class S3TelemetryArchive:
    def __init__(
        self, *, client: Any, bucket: str, archive_prefix: str, dead_letter_prefix: str
    ) -> None:
        self._client = client
        self._bucket = bucket
        self._archive_prefix = archive_prefix
        self._dead_letter_prefix = dead_letter_prefix

    async def put_dead_letter(self, letter: DeadLetter) -> None:
        await asyncio.to_thread(
            self._client.put_object,
            Bucket=self._bucket,
            Key=self._dead_letter_key(letter),
            Body=letter.model_dump_json().encode("utf-8"),
            ContentType="application/json",
        )

    async def archived_bodies(self, *, start: datetime, end: datetime) -> AsyncIterator[str]:
        for prefix in archive_hour_prefixes(self._archive_prefix, start=start, end=end):
            for key in await asyncio.to_thread(self._keys, prefix):
                raw = await asyncio.to_thread(self._read, key)
                for line in archive_lines(raw):
                    yield line

    async def dead_letters(self) -> AsyncIterator[DeadLetter]:
        for key in await asyncio.to_thread(self._keys, self._dead_letter_prefix):
            raw = await asyncio.to_thread(self._read, key)
            yield DeadLetter.model_validate_json(raw)

    async def delete_dead_letter(self, letter: DeadLetter) -> None:
        await asyncio.to_thread(
            self._client.delete_object, Bucket=self._bucket, Key=self._dead_letter_key(letter)
        )

    def _dead_letter_key(self, letter: DeadLetter) -> str:
        return f"{self._dead_letter_prefix}{letter.key}.json"

    def _keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            keys.extend(item["Key"] for item in page.get("Contents") or [])
        return sorted(keys)

    def _read(self, key: str) -> bytes:
        response = self._client.get_object(Bucket=self._bucket, Key=key)
        body: bytes = response["Body"].read()
        return body


def archive_hour_prefixes(root: str, *, start: datetime, end: datetime) -> Iterator[str]:
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("archive range bounds must be timezone-aware")
    hour = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    stop = end.astimezone(UTC)
    while hour < stop:
        yield f"{root}{hour:%Y/%m/%d/%H}/"
        hour += _HOUR


def archive_lines(raw: bytes) -> Iterator[str]:
    text = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    for line in text.decode("utf-8").split("\n"):
        line = line.removesuffix("\r")
        if line.strip():
            yield line
