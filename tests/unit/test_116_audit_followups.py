"""#116 audit follow-ups: the non-blocking findings of the AUDIT APPROVED comment on #128 (new
file, so no frozen test changes). Each test pins a mutant the audit found surviving.

- Finding 1: the quarantine lookahead keeps the cursor when a short last read still shows a row.
- Finding 2: an InfluxDB `close()` that raises never changes the worker's exit code.
- Finding 3: an exception's text never reaches the worker's crash and composition logs; only its
  category does.
- Finding 4: the EXTERNAL_ID lookup row is fenced on the exact version.
- Docs: the P2 rollback recreates instead of restarting, and P3 DLQ step 5 covers a dry run that
  exits 3 with an `error` category.
"""

from __future__ import annotations

import asyncio
import logging
import re
from pathlib import Path
from typing import Any, ClassVar

import pytest

from limnopulse_core.adapters.dynamodb_integrations import external_identity_lookup_to_item
from limnopulse_core.core.errors import ConflictError
from limnopulse_core.domain.ingestion import QuarantineEntryStatus
from limnopulse_core.domain.integrations import DeviceIntegrationStatus
from limnopulse_workers import telemetry_ingest
from tests.contracts.test_p2_acceptance_gate import markdown_section
from tests.support.ingestion_contract_kits import (
    AUDIT,
    RECEIVED,
    TENANT,
    device_integration,
    fenced_entries,
)
from tests.unit.test_116_review_regressions import QUEUE_URL
from tests.unit.test_dynamodb_integration_resolver import DynamoIngestionSubject, fake_subject
from tests.unit.test_dynamodb_quarantine import DynamoQuarantineSubject

ROOT = Path(__file__).resolve().parents[2]
SENTINEL = "SENTINEL-116-audit-must-not-leak"


# Finding 1: the quarantine lookahead -------------------------------------------------------------


async def two_page_listing(repository: Any) -> None:
    """Rows 0-4 with rows 0 and 1 dismissed, listed `status=open, limit=2`. The second Query
    reads rows 3 and 4 and ends the partition, but row 4 still shows, so page 1 is [2, 3] with a
    cursor and page 2 is [4] without one. Without the lookahead, row 4 is never listed."""
    await repository.put_quarantine_entries(fenced_entries(4))
    ordered = (await repository.list_quarantine_entries(TENANT, after_sk=None, limit=10)).entries
    assert len(ordered) == 5
    for index in (0, 1):
        await repository.transition_quarantine_entry(
            TENANT,
            ordered[index].entry_key,
            QuarantineEntryStatus.DISMISSED,
            expected_version=1,
            at=RECEIVED,
        )

    first = await repository.list_quarantine_entries(
        TENANT, status=QuarantineEntryStatus.OPEN, after_sk=None, limit=2
    )
    assert [entry.entry_key for entry in first.entries] == [
        ordered[2].entry_key,
        ordered[3].entry_key,
    ]
    assert first.next_after_sk == ordered[3].entry_key
    rest = await repository.list_quarantine_entries(
        TENANT, status=QuarantineEntryStatus.OPEN, after_sk=first.next_after_sk, limit=2
    )
    assert [entry.entry_key for entry in rest.entries] == [ordered[4].entry_key]
    assert rest.next_after_sk is None


@pytest.mark.asyncio
async def test_a_short_last_read_that_still_shows_a_row_keeps_the_cursor() -> None:
    await two_page_listing(DynamoQuarantineSubject().repository)


# Finding 2 and finding 3 (worker): exit codes and log categories ---------------------------------


class _Influx:
    instances: ClassVar[list[_Influx]] = []
    close_error: ClassVar[BaseException | None] = None

    def __init__(self, **kwargs: Any) -> None:
        self.close_calls = 0
        _Influx.instances.append(self)

    def write_api(self, *args: Any, **kwargs: Any) -> object:
        return object()

    def close(self) -> None:
        self.close_calls += 1
        if _Influx.close_error is not None:
            raise _Influx.close_error


class _Loop:
    def __init__(self, error: BaseException | None) -> None:
        self.error = error

    async def run(self, stop: asyncio.Event) -> None:
        if self.error is not None:
            raise self.error
        stop.set()  # stands in for SIGTERM: only a stop exits 0 (ADR-020)


def _run_worker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    crash: BaseException | None = None,
    composition: BaseException | None = None,
    close_error: BaseException | None = None,
) -> int:
    monkeypatch.chdir(tmp_path)  # no developer `.env`
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", QUEUE_URL)
    monkeypatch.setattr(telemetry_ingest, "InfluxDBClient", _Influx)
    monkeypatch.setattr(_Influx, "instances", [])
    monkeypatch.setattr(_Influx, "close_error", close_error)

    def build(settings: Any, *, influx_client_factory: Any, **kwargs: Any) -> Any:
        influx_client_factory(url="http://influx.invalid", token="t", org="o")
        if composition is not None:
            raise composition
        return _Loop(crash)

    monkeypatch.setattr(telemetry_ingest, "build_worker", build)
    return telemetry_ingest.main()


def _worker_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "limnopulse.telemetry.ingest" and record.levelno >= logging.WARNING
    ]


@pytest.mark.parametrize("close_error", [OSError, RuntimeError], ids=["os_error", "runtime_error"])
@pytest.mark.parametrize(
    ("crash", "code"),
    [(None, 0), (RuntimeError("crash"), 1)],
    ids=["stop", "crash"],
)
def test_a_close_that_raises_never_changes_the_worker_exit_code(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    crash: BaseException | None,
    code: int,
    close_error: type[Exception],
) -> None:
    """#116 audit finding 2: a stop stays exit 0 (ADR-020: 0 only after a stop signal), and the
    close failure is logged by category only, whatever its type."""
    caplog.set_level(logging.INFO)

    exit_code = _run_worker(monkeypatch, tmp_path, crash=crash, close_error=close_error(SENTINEL))

    assert exit_code == code
    assert [client.close_calls for client in _Influx.instances] == [1]
    assert f"influx client close failed ({close_error.__name__})" in _worker_lines(caplog)
    assert SENTINEL not in caplog.text


@pytest.mark.parametrize("where", ["crash", "composition"])
def test_the_worker_logs_a_crash_or_composition_error_by_category_only(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    where: str,
) -> None:
    """#116 audit finding 3: the error's text (which can quote an endpoint, a key or a body)
    never reaches the worker's log; its type does."""
    caplog.set_level(logging.INFO)
    error = RuntimeError(SENTINEL)

    code = _run_worker(monkeypatch, tmp_path, **{where: error})

    assert code == 1
    expected = {
        "crash": "telemetry ingest worker crashed (RuntimeError)",
        "composition": "telemetry ingest worker could not be composed (RuntimeError)",
    }[where]
    assert expected in _worker_lines(caplog)
    assert SENTINEL not in caplog.text


# Finding 4: the lookup-row fence ----------------------------------------------------------------


@pytest.fixture
def dynamo_lifecycle() -> DynamoIngestionSubject:
    """The real adapter on the unit Dynamo fake; the DynamoDB Local twin overrides it."""
    return fake_subject()


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", [-1, 1], ids=["behind", "ahead"])
async def test_a_drifted_lookup_row_version_fails_the_transition(
    dynamo_lifecycle: DynamoIngestionSubject, drift: int
) -> None:
    """#116 audit finding 4: the EXTERNAL_ID lookup row is fenced on the exact version (`=`, not
    `>=` or `<=`), so a lookup row that drifted from its DeviceIntegration stops the move."""
    integration = device_integration()
    await dynamo_lifecycle.seed_device_integration(integration)
    keys = dynamo_lifecycle.integrations.keys
    dynamo_lifecycle.put(
        {**external_identity_lookup_to_item(integration, keys), "version": 1 + drift}
    )

    with pytest.raises(ConflictError):
        await dynamo_lifecycle.repository.transition_device_integration(
            TENANT,
            integration.device_integration_id,
            DeviceIntegrationStatus.ERROR,
            expected_version=1,
            updated_at=RECEIVED,
            audit=AUDIT,
        )

    row = dynamo_lifecycle.item(keys.device_integration(TENANT, integration.device_integration_id))
    assert row is not None and (row["status"], row["version"]) == ("active", 1)
    assert dynamo_lifecycle.audit_items() == []


# Docs ------------------------------------------------------------------------------------------


def _section(path: str, name: str) -> str:
    return " ".join(markdown_section((ROOT / path).read_text(encoding="utf-8"), name).split())


def test_the_dlq_drill_says_a_dry_run_can_exit_3_with_an_error_category() -> None:
    """#116 audit finding 5: since #128 a redrive that stops midway exits 3 in both modes."""
    text = _section("docs/runbooks/telemetry-ingest.md", "DLQ drill")
    step5 = text.split("**Verify.**", 1)[1]  # the last step of the section
    assert re.search(r"\bA dry run also exits 3 when it stops midway\b", step5)
    assert not re.search(r"dry run (?:never|does not|doesn't|cannot) exit", step5, re.IGNORECASE)
    assert re.search(r"carries an `error` category", step5)
    for category in ("queue_unavailable", "unexpected", "interrupted"):
        assert f"`{category}`" in step5, category
