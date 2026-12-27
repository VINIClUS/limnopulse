import json
import math
import os
import sys
import tempfile
import types
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError
from pydantic_core import InitErrorDetails, PydanticCustomError

from limnopulse_stream import entry, liveness
from limnopulse_stream.checkpoints import latest_checkpoint, latest_checkpoint_of, prune_other_jobs
from limnopulse_stream.options import job_options, source_options
from limnopulse_stream.settings import StreamSettings, invalid_settings
from limnopulse_workers.settings import WorkerSettings

ARN = "arn:aws:kinesis:us-east-2:123456789012:stream/limnopulse-telemetry"


def complete(job_dir: Path, number: int, *, mtime: int | None = None) -> Path:
    checkpoint = job_dir / f"chk-{number}"
    checkpoint.mkdir(parents=True)
    metadata = checkpoint / "_metadata"
    metadata.write_text("x")
    if mtime is not None:
        os.utime(metadata, ns=(mtime, mtime))
        os.utime(checkpoint, ns=(mtime, mtime))
    return checkpoint


def incomplete(job_dir: Path, number: int) -> Path:
    checkpoint = job_dir / f"chk-{number}"
    checkpoint.mkdir(parents=True)
    return checkpoint


def test_there_is_no_checkpoint_in_an_empty_root(tmp_path: Path) -> None:
    assert latest_checkpoint(tmp_path) is None
    assert latest_checkpoint_of(tmp_path) is None


def test_a_checkpoint_without_its_metadata_is_not_complete(tmp_path: Path) -> None:
    incomplete(tmp_path / "job-a", 5)
    (tmp_path / "job-a" / "chk-6").mkdir()
    (tmp_path / "job-a" / "chk-6" / "_metadata").mkdir()

    assert latest_checkpoint(tmp_path) is None
    assert latest_checkpoint_of(tmp_path / "job-a") is None


def test_the_latest_checkpoint_of_a_job_is_the_highest_number_not_the_longest_name(
    tmp_path: Path,
) -> None:
    job = tmp_path / "job-a"
    for number in (2, 9, 10, 100, 11):
        complete(job, number)
    incomplete(job, 500)

    assert latest_checkpoint_of(job) == job / "chk-100"


def test_a_checkpoint_directory_with_a_non_numeric_suffix_loses_to_any_number(
    tmp_path: Path,
) -> None:
    job = tmp_path / "job-a"
    complete(job, 0)
    odd = job / "chk-abc"
    odd.mkdir()
    (odd / "_metadata").write_text("x")

    assert latest_checkpoint_of(job) == job / "chk-0"


def test_the_latest_checkpoint_across_jobs_is_the_newest_by_modification_time(
    tmp_path: Path,
) -> None:
    complete(tmp_path / "old-job", 99, mtime=1_000)
    newest = complete(tmp_path / "new-job", 3, mtime=2_000)
    complete(tmp_path / "middle-job", 50, mtime=1_500)

    assert latest_checkpoint(tmp_path) == newest


def test_equal_modification_times_fall_back_to_the_checkpoint_number(tmp_path: Path) -> None:
    complete(tmp_path / "job-a", 4, mtime=5_000)
    higher = complete(tmp_path / "job-a", 12, mtime=5_000)

    assert latest_checkpoint(tmp_path) == higher


def test_pruning_keeps_only_the_current_job_once_it_has_a_complete_checkpoint(
    tmp_path: Path,
) -> None:
    complete(tmp_path / "current", 1)
    complete(tmp_path / "stale-a", 7)
    incomplete(tmp_path / "stale-b", 2)
    (tmp_path / "loose-file").write_text("x")

    removed = prune_other_jobs(tmp_path, "current")

    assert removed == [tmp_path / "stale-a", tmp_path / "stale-b"]
    assert sorted(path.name for path in tmp_path.iterdir()) == ["current", "loose-file"]


def test_pruning_keeps_directories_that_are_not_flink_job_checkpoints(tmp_path: Path) -> None:
    complete(tmp_path / "current", 1)
    stale = complete(tmp_path / "stale", 3).parent
    (tmp_path / "lost+found").mkdir()
    (tmp_path / "operator-notes" / "nested").mkdir(parents=True)
    (tmp_path / "shared-only" / "shared").mkdir(parents=True)
    (tmp_path / "linked").symlink_to(stale, target_is_directory=True)

    removed = prune_other_jobs(tmp_path, "current")

    assert removed == [tmp_path / "shared-only", stale]
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "current",
        "linked",
        "lost+found",
        "operator-notes",
    ]


def test_pruning_removes_nothing_while_the_current_job_has_no_complete_checkpoint(
    tmp_path: Path,
) -> None:
    incomplete(tmp_path / "current", 1)
    complete(tmp_path / "previous", 7)

    assert prune_other_jobs(tmp_path, "current") == []
    assert (tmp_path / "previous" / "chk-7" / "_metadata").is_file()
    assert prune_other_jobs(tmp_path, "never-started") == []
    assert (tmp_path / "previous").is_dir()


@given(numbers=st.sets(st.integers(0, 10**6), min_size=1, max_size=12))
def test_the_latest_checkpoint_of_a_job_is_always_the_maximum(numbers: set[int]) -> None:
    with tempfile.TemporaryDirectory() as directory:
        job = Path(directory) / "job"
        for number in numbers:
            complete(job, number)

        assert latest_checkpoint_of(job) == job / f"chk-{max(numbers)}"


def test_the_liveness_stamp_lives_in_the_temporary_directory() -> None:
    assert liveness.liveness_path() == Path(tempfile.gettempdir()) / liveness.LIVENESS_FILE_NAME


def test_marking_writes_the_stamp_atomically(tmp_path: Path) -> None:
    path = tmp_path / "stamp"

    liveness.mark(path, stall_after_seconds=180, now=lambda: 1_000.5)

    assert json.loads(path.read_text()) == {"marked_at": 1_000.5, "stall_after_seconds": 180}
    assert sorted(item.name for item in tmp_path.iterdir()) == ["stamp"]


def test_a_fresh_stamp_is_healthy_up_to_and_including_the_stall_threshold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "stamp"
    liveness.mark(path, stall_after_seconds=60, now=lambda: 1_000.0)

    assert liveness.healthcheck(path, now=lambda: 1_000.0) == liveness.EXIT_HEALTHY
    assert liveness.healthcheck(path, now=lambda: 1_060.0) == liveness.EXIT_HEALTHY
    assert liveness.healthcheck(path, now=lambda: 1_060.1) == liveness.EXIT_UNHEALTHY
    assert "last mark" in capsys.readouterr().out


def test_a_missing_stamp_is_unhealthy(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert liveness.healthcheck(tmp_path / "absent") == liveness.EXIT_UNHEALTHY
    assert "no liveness stamp" in capsys.readouterr().out


@pytest.mark.parametrize(
    "content",
    [
        "",
        "not json",
        "[]",
        "{}",
        '{"marked_at": 1}',
        '{"marked_at": "soon", "stall_after_seconds": 5}',
        '{"marked_at": null, "stall_after_seconds": 5}',
        '{"marked_at": NaN, "stall_after_seconds": 5}',
        '{"marked_at": Infinity, "stall_after_seconds": 5}',
    ],
)
def test_an_unreadable_or_non_finite_stamp_is_unhealthy(
    tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "stamp"
    path.write_text(content)

    assert liveness.healthcheck(path, now=lambda: 10.0) == liveness.EXIT_UNHEALTHY
    assert "unhealthy" in capsys.readouterr().out


def test_a_directory_in_place_of_the_stamp_is_unhealthy(tmp_path: Path) -> None:
    assert liveness.healthcheck(tmp_path, now=lambda: 10.0) == liveness.EXIT_UNHEALTHY


@given(
    marked=st.floats(0, 10**9),
    stall=st.floats(1, 10**5),
    age=st.floats(-1_000, 10**6),
)
def test_the_healthcheck_is_healthy_exactly_when_the_stamp_is_not_older_than_its_threshold(
    marked: float, stall: float, age: float
) -> None:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "stamp"
        liveness.mark(path, stall_after_seconds=stall, now=lambda: marked)
        now = marked + age

        code = liveness.healthcheck(path, now=lambda: now)

        assert (code == liveness.EXIT_HEALTHY) == (
            math.isfinite(now - marked) and now - marked <= stall
        )


def test_the_settings_defaults_match_the_deployment_contract() -> None:
    settings = StreamSettings(_env_file=None)

    assert settings.aws_region == "us-east-1"
    assert settings.telemetry_stream_arn == ""
    assert settings.kinesis_endpoint_url is None
    assert settings.telemetry_stream_initial_position == "TRIM_HORIZON"
    assert settings.telemetry_stream_checkpoint_dir == Path("/var/lib/limnopulse/checkpoints")
    assert settings.telemetry_stream_checkpoint_interval_seconds == 60
    assert settings.telemetry_stream_checkpoint_timeout_seconds == 600
    assert settings.telemetry_stream_stall_after_seconds == 180
    assert settings.telemetry_stream_status_poll_seconds == 10
    assert settings.telemetry_stream_empty_fetch_interval_ms == 2_000
    assert settings.telemetry_stream_connector_jar.name.endswith(".jar")


def test_the_settings_read_their_environment_names(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TELEMETRY_STREAM_ARN", ARN)
    monkeypatch.setenv("TELEMETRY_STREAM_INITIAL_POSITION", "LATEST")
    monkeypatch.setenv("TELEMETRY_STREAM_CHECKPOINT_DIR", str(tmp_path))
    monkeypatch.setenv("KINESIS_ENDPOINT_URL", "http://127.0.0.1:4566")
    monkeypatch.setenv("UNRELATED_SETTING", "ignored")

    settings = StreamSettings()

    assert settings.telemetry_stream_arn == ARN
    assert settings.telemetry_stream_initial_position == "LATEST"
    assert settings.telemetry_stream_checkpoint_dir == tmp_path
    assert settings.kinesis_endpoint_url == "http://127.0.0.1:4566"


@pytest.mark.parametrize(
    ("name", "low", "high"),
    [
        ("telemetry_stream_checkpoint_interval_seconds", 5, 3_600),
        ("telemetry_stream_checkpoint_timeout_seconds", 60, 3_600),
        ("telemetry_stream_status_poll_seconds", 1, 60),
        ("telemetry_stream_stall_after_seconds", 30, 3_600),
        ("telemetry_stream_empty_fetch_interval_ms", 1_000, 60_000),
    ],
)
def test_the_integer_bounds_accept_their_edges_and_reject_beyond(
    name: str, low: int, high: int
) -> None:
    assert getattr(StreamSettings(_env_file=None, **{name: low}), name) == low
    assert getattr(StreamSettings(_env_file=None, **{name: high}), name) == high
    for value in (low - 1, high + 1):
        with pytest.raises(ValidationError):
            StreamSettings(_env_file=None, **{name: value})


@pytest.mark.parametrize(
    "arn",
    [
        "",
        ARN,
        "arn:aws-us-gov:kinesis:us-gov-west-1:123456789012:stream/a.b_c-d",
    ],
)
def test_the_stream_arn_accepts_empty_or_a_kinesis_stream_arn(arn: str) -> None:
    assert StreamSettings(_env_file=None, telemetry_stream_arn=arn).telemetry_stream_arn == arn


@pytest.mark.parametrize(
    "arn",
    [
        "limnopulse-telemetry",
        "arn:aws:s3:::bucket",
        "arn:aws:kinesis:us-east-2:123:stream/x",
        "arn:aws:kinesis:us-east-2:123456789012:stream/",
        "arn:aws:kinesis:us-east-2:123456789012:stream/has space",
        ARN + "\n",
    ],
)
def test_the_stream_arn_rejects_anything_else(arn: str) -> None:
    with pytest.raises(ValidationError):
        StreamSettings(_env_file=None, telemetry_stream_arn=arn)


def test_an_invalid_initial_position_is_refused_without_echoing_it() -> None:
    with pytest.raises(ValidationError) as raised:
        StreamSettings(_env_file=None, telemetry_stream_initial_position="sentinel-position")

    assert "sentinel-position" not in str(raised.value)


def test_the_job_options_carry_the_checkpoint_contract(tmp_path: Path) -> None:
    settings = StreamSettings(
        _env_file=None,
        telemetry_stream_checkpoint_dir=tmp_path,
        telemetry_stream_checkpoint_interval_seconds=30,
        telemetry_stream_checkpoint_timeout_seconds=120,
    )

    options = job_options(settings)

    assert options["execution.checkpointing.dir"] == tmp_path.as_uri()
    assert options["execution.checkpointing.interval"] == "30 s"
    assert options["execution.checkpointing.timeout"] == "120 s"
    assert options["execution.checkpointing.externalized-checkpoint-retention"] == (
        "RETAIN_ON_CANCELLATION"
    )
    assert options["execution.checkpointing.num-retained"] == "2"
    assert options["restart-strategy.type"] == "exponential-delay"
    assert options["python.executable"] == options["python.client.executable"] == sys.executable
    assert all(isinstance(value, str) for value in options.values())


def test_the_job_options_restore_only_from_a_complete_checkpoint(tmp_path: Path) -> None:
    settings = StreamSettings(_env_file=None, telemetry_stream_checkpoint_dir=tmp_path)
    incomplete(tmp_path / "job-a", 3)

    assert "execution.state-recovery.path" not in job_options(settings)

    restored = complete(tmp_path / "job-a", 2)
    options = job_options(settings)

    assert options["execution.state-recovery.path"] == str(restored)
    assert options["execution.state-recovery.claim-mode"] == "CLAIM"


def test_the_source_reads_the_region_of_the_stream_arn() -> None:
    settings = StreamSettings(
        _env_file=None,
        aws_region="us-east-1",
        telemetry_stream_arn="arn:aws:kinesis:us-east-2:123456789012:stream/lp-cloud-telemetry",
    )

    assert source_options(settings)["aws.region"] == "us-east-2"


@pytest.mark.parametrize(("poll", "stall"), [(10, 29), (11, 32), (60, 179)])
def test_a_stall_threshold_shorter_than_three_polls_is_rejected(poll: int, stall: int) -> None:
    with pytest.raises(ValidationError):
        StreamSettings(
            _env_file=None,
            telemetry_stream_status_poll_seconds=poll,
            telemetry_stream_stall_after_seconds=stall,
        )
    assert StreamSettings(
        _env_file=None,
        telemetry_stream_status_poll_seconds=poll,
        telemetry_stream_stall_after_seconds=max(3 * poll, 30),
    )


def test_the_source_options_name_the_endpoint_only_when_one_is_configured() -> None:
    plain = source_options(StreamSettings(_env_file=None, aws_region="sa-east-1"))

    assert plain == {
        "aws.region": "sa-east-1",
        "source.init.position": "TRIM_HORIZON",
        "source.reader.empty-records-fetch-interval": "2000 ms",
    }
    local = source_options(
        StreamSettings(
            _env_file=None,
            kinesis_endpoint_url="http://127.0.0.1:4566",
            telemetry_stream_initial_position="LATEST",
        )
    )
    assert local["aws.endpoint"] == "http://127.0.0.1:4566"
    assert local["source.init.position"] == "LATEST"


def test_the_healthcheck_entry_never_imports_the_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(liveness.tempfile, "gettempdir", lambda: str(tmp_path))
    monkeypatch.delitem(sys.modules, "limnopulse_stream.job", raising=False)

    assert entry.run([liveness.HEALTHCHECK]) == liveness.EXIT_UNHEALTHY
    liveness.mark(liveness.liveness_path(), stall_after_seconds=60)
    assert entry.run([liveness.HEALTHCHECK]) == liveness.EXIT_HEALTHY
    assert "limnopulse_stream.job" not in sys.modules
    assert "pyflink" not in sys.modules


@pytest.mark.parametrize("argv", [[], ["healthcheck", "extra"], ["serve"]])
def test_any_other_invocation_runs_the_job(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    job: Any = types.ModuleType("limnopulse_stream.job")
    job.main = lambda: 7
    monkeypatch.setitem(sys.modules, "limnopulse_stream.job", job)

    assert entry.run(argv) == 7


@pytest.mark.parametrize(
    ("model", "overrides", "names"),
    [
        (WorkerSettings, {"billing_enforcement": "enforced"}, "BILLING_ENFORCEMENT"),
        (StreamSettings, {"telemetry_stream_arn": "enforced"}, "TELEMETRY_STREAM_ARN"),
        (StreamSettings, {"telemetry_stream_stall_after_seconds": 30}, "stall threshold"),
    ],
    ids=["enforcement", "arn", "whole-model"],
)
def test_the_refusal_of_a_setting_names_it_and_never_its_value(
    model: type[WorkerSettings] | type[StreamSettings], overrides: dict[str, Any], names: str
) -> None:
    if "telemetry_stream_stall_after_seconds" in overrides:
        overrides = {**overrides, "telemetry_stream_status_poll_seconds": 60}
    with pytest.raises(ValidationError) as raised:
        model(_env_file=None, **overrides)

    message = invalid_settings(raised.value)

    assert names in message
    assert "enforced" not in message
    assert "\n" not in message


SUPPLIED = st.uuids().map(lambda value: f"supplied-{value}")
LOCATIONS = st.lists(
    st.from_regex(r"[a-z][a-z_]{0,20}", fullmatch=True) | st.integers(0, 99), max_size=4
).map(tuple)
KINDS = st.sampled_from(["int_parsing", "string_type", "missing", "bool_parsing"]) | st.from_regex(
    r"[a-z][a-z ]{0,30}", fullmatch=True
).map(lambda message: PydanticCustomError("refused", message))
REFUSALS = st.lists(
    st.builds(InitErrorDetails, type=KINDS, loc=LOCATIONS, input=SUPPLIED), min_size=1, max_size=6
)


@given(refusals=REFUSALS)
def test_a_refusal_names_every_location_and_never_a_supplied_value(
    refusals: list[InitErrorDetails],
) -> None:
    error = ValidationError.from_exception_data("Settings", refusals)

    message = invalid_settings(error)

    assert message == invalid_settings(ValidationError.from_exception_data("Settings", refusals))
    parts = message.split("; ")
    assert len(parts) == len(refusals)
    for part, refusal, found in zip(parts, refusals, error.errors(), strict=True):
        name = ".".join(str(step) for step in refusal["loc"]).upper()
        assert part == (f"{name}: {found['msg']}" if name else found["msg"])
    assert "supplied-" not in message
    assert all(refusal["input"] not in message for refusal in refusals)
    assert "\n" not in message
