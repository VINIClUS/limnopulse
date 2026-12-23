import base64
import json
import os
import re
import shlex
import subprocess
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from limnopulse_api.core.config import Settings
from limnopulse_core.adapters.aws_iot_naming import (
    TELEMETRY_RULE_SQL,
    AwsIotThingNaming,
    device_topics,
)
from limnopulse_core.domain.ids import is_canonical_id
from limnopulse_core.domain.ingestion import (
    ComponentIngestState,
    ProviderObservationBatch,
    SequenceEvent,
    carries_ownership_field,
    classify_component_sequence,
)
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.provider_ingress import (
    PROVIDER_INGRESS_SCHEMA,
    ProviderIngressMessage,
    normalize_principal,
    provider_ingress_id,
)
from limnopulse_core.domain.telemetry_v2 import QualityFlag, QualityState, SourceObservation
from limnopulse_workers.domain.telemetry_quality import classify_quality
from limnopulse_workers.domain.telemetry_units import convert_to_canonical
from limnopulse_workers.settings import WorkerSettings
from scripts.dev import sensor_sim
from scripts.dev.sensor_sim import (
    SIM_EPOCH,
    DeviceIdentity,
    Excursion,
    Fault,
    FaultKind,
    Frame,
    SimulationConfig,
    deliveries,
    iot_delivery,
    jsonl,
    load_profiles,
    main,
    send_deliveries,
    simulate,
)
from tests.support.sensor_sim_strategies import device_identities, simulation_configs

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "dev" / "sensor_sim.py"
PROFILES = load_profiles()
COMPONENT = "cmp_" + "3" * 32
STREAM_NAME = "lp-local-telemetry"
EVERY_FAULT = [f"{kind.value}:0.3" for kind in FaultKind]


def run_script(*arguments: str, hash_seed: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *arguments],
        cwd=ROOT,
        env={**os.environ, "PYTHONHASHSEED": hash_seed},
        capture_output=True,
        check=False,
        timeout=120,
    )


def single_fault(
    kind: FaultKind, rate: float, magnitude: float, steps: int = 12
) -> SimulationConfig:
    return SimulationConfig(seed=7, steps=steps, faults=(Fault(kind, rate, magnitude),))


def tagged(frames: tuple[Frame, ...], kind: FaultKind) -> list[Frame]:
    return [frame for frame in frames if kind in frame.faults]


def classify(frame: Frame, reading_index: int) -> Any:
    reading = frame.readings[reading_index]
    metric = metric_definition(reading.metric_key)
    assert metric is not None
    canonical = convert_to_canonical(metric, reading.value, reading.source_unit)
    return classify_quality(
        metric,
        canonical,
        observed_at=frame.observed_at,
        received_at=frame.received_at,
        replay=False,
    )


def stream_events(frames: tuple[Frame, ...]) -> list[SequenceEvent]:
    state: ComponentIngestState | None = None
    events: list[SequenceEvent] = []
    for frame in frames:
        (event,) = classify_component_sequence(state, [(frame.observed_at, frame.sequence)])
        events.append(event)
        if event is not SequenceEvent.LATE:
            state = ComponentIngestState(
                tenant_id="tenant-a",
                component_id=COMPONENT,
                device_id="dev-1",
                last_observed_at=frame.observed_at,
                last_observed_sequence=frame.sequence,
            )
    return events


def test_the_same_seed_writes_byte_identical_jsonl_in_separate_processes() -> None:
    arguments = ["--seed", "1", "--emit", "jsonl", "--steps", "25"]
    for fault in EVERY_FAULT:
        arguments += ["--fault", fault]

    first = run_script(*arguments, hash_seed="0")
    second = run_script(*arguments, hash_seed="4242")
    other_seed = run_script(*arguments[:1], "2", *arguments[2:], hash_seed="0")

    assert first.returncode == second.returncode == other_seed.returncode == 0, first.stderr
    assert first.stdout and first.stdout == second.stdout
    assert other_seed.stdout != first.stdout
    assert len(first.stdout.decode().splitlines()) >= 20


@settings(max_examples=60)
@given(simulation_configs(), device_identities())
def test_every_payload_honours_the_ingress_and_worker_contracts(
    config: SimulationConfig, identity: DeviceIdentity
) -> None:
    frames = simulate(config)
    assert simulate(config) == frames
    assert jsonl(deliveries(config, identity)) == jsonl(
        iot_delivery(frame, identity) for frame in frames
    )
    naming = AwsIotThingNaming(identity.environment)
    integration = identity.device_integration_id

    for frame in frames:
        iot = iot_delivery(frame, identity)
        message = ProviderIngressMessage.model_validate(iot["message"])
        document = json.loads(message.payload())

        assert document == iot["device_payload"]
        assert len(document["observations"]) == len(config.metrics)
        assert ProviderObservationBatch.model_validate_json(message.payload())
        assert not carries_ownership_field(document)
        assert normalize_principal(message.principal_id) == message.principal_id.lower()
        assert message.client_id == naming.identity_name(integration)
        assert iot["topic"] == device_topics(integration)[0]
        assert is_canonical_id(
            provider_ingress_id(
                naming.provider_key, integration, message.stream, message.payload()
            ),
            "ing",
        )
        if identity.component_id is not None:
            for item in document["observations"]:
                SourceObservation.model_validate(item)
        for index, reading in enumerate(frame.readings):
            state = classify(frame, index).state
            assert (state is QualityState.OUT_OF_RANGE) == (
                FaultKind.OUT_OF_RANGE in reading.faults
            )


def rule_projection(sql: str) -> dict[str, str]:
    select = sql.split("SELECT ", 1)[1].split(" FROM ", 1)[0]
    projection: dict[str, str] = {}
    for column in re.split(r",\s+(?![^(]*\))", select):
        expression, alias = column.rsplit(" AS ", 1)
        projection[alias.strip()] = expression.strip()
    return projection


@settings(max_examples=40)
@given(simulation_configs(), device_identities())
def test_the_simulator_message_is_the_projection_of_the_telemetry_rule(
    config: SimulationConfig, identity: DeviceIdentity
) -> None:
    projection = rule_projection(TELEMETRY_RULE_SQL)
    assert set(projection) == {
        "payload_b64",
        "device_integration_id",
        "stream",
        "client_id",
        "principal_id",
        "received_at_ms",
        "schema",
    }

    for item in deliveries(config, identity):
        message = item["message"]
        segments = item["topic"].split("/")
        device_payload = json.dumps(
            item["device_payload"], sort_keys=True, separators=(",", ":")
        ).encode()

        assert set(message) == set(projection)
        assert projection["payload_b64"] == "encode(*, 'base64')"
        assert base64.b64decode(message["payload_b64"], validate=True) == device_payload
        assert projection["device_integration_id"] == "topic(3)"
        assert message["device_integration_id"] == segments[2]
        assert projection["stream"] == "topic(4)"
        assert message["stream"] == segments[3]
        assert f"topic(4) = '{message['stream']}'" in TELEMETRY_RULE_SQL
        assert projection["client_id"] == "clientid()"
        assert message["client_id"] == AwsIotThingNaming(identity.environment).identity_name(
            segments[2]
        )
        assert projection["principal_id"] == "principal()"
        assert message["principal_id"] == identity.principal()
        assert projection["received_at_ms"] == "timestamp()"
        assert type(message["received_at_ms"]) is int
        assert projection["schema"] == f"'{message['schema']}'"
        assert message["schema"] == PROVIDER_INGRESS_SCHEMA


def test_the_rule_projection_parser_catches_a_dropped_or_renamed_column() -> None:
    dropped = TELEMETRY_RULE_SQL.replace("clientid() AS client_id, ", "")
    renamed = TELEMETRY_RULE_SQL.replace("AS stream", "AS kind")

    assert "client_id" not in rule_projection(dropped)
    assert "stream" not in rule_projection(renamed)
    assert rule_projection(TELEMETRY_RULE_SQL)["stream"] == "topic(4)"


@pytest.mark.parametrize("kind", [FaultKind.GAP, FaultKind.DUPLICATE, FaultKind.OUT_OF_ORDER])
@settings(max_examples=60)
@given(generated=simulation_configs([FaultKind.GAP, FaultKind.DUPLICATE, FaultKind.OUT_OF_ORDER]))
def test_stream_faults_are_classified_as_the_domain_expects(
    kind: FaultKind, generated: SimulationConfig
) -> None:
    config = SimulationConfig(
        seed=generated.seed,
        steps=generated.steps,
        interval=generated.interval,
        start=generated.start,
        metrics=generated.metrics,
        faults=tuple(fault for fault in generated.faults if fault.kind is kind),
        first_sequence=generated.first_sequence,
    )
    frames = simulate(config)

    for index, (frame, event) in enumerate(zip(frames, stream_events(frames), strict=True)):
        if index == 0:
            assert event is SequenceEvent.FIRST
        elif FaultKind.DUPLICATE in frame.faults:
            assert event is SequenceEvent.DUPLICATE
        elif FaultKind.OUT_OF_ORDER in frame.faults:
            assert event is SequenceEvent.LATE
        elif FaultKind.GAP in frame.faults or kind is FaultKind.OUT_OF_ORDER:
            assert event in {SequenceEvent.GAP, SequenceEvent.CONTIGUOUS}
        else:
            assert event is SequenceEvent.CONTIGUOUS
        if kind is FaultKind.GAP and index and FaultKind.GAP in frame.faults:
            assert event is SequenceEvent.GAP


def test_noise_is_tagged_and_stays_plausible() -> None:
    frames = simulate(single_fault(FaultKind.NOISE, 1.0, 5.0))

    for frame in frames:
        for reading in frame.readings:
            profile = PROFILES[reading.metric_key]
            assert FaultKind.NOISE in reading.faults
            assert profile.plausible_min <= reading.value <= profile.plausible_max


def test_drift_moves_every_metric_away_from_its_start() -> None:
    config = single_fault(FaultKind.DRIFT, 1.0, 0.5)
    first, *_, last = simulate(config)

    for start, end in zip(first.readings, last.readings, strict=True):
        profile = PROFILES[start.metric_key]
        expected = 0.5 * profile.spread * 0.5 * (config.steps - 1)
        assert FaultKind.DRIFT in end.faults
        assert end.value - start.value >= expected or end.value == profile.plausible_max


def test_spikes_jump_far_from_the_healthy_centre() -> None:
    frames = simulate(single_fault(FaultKind.SPIKE, 1.0, 8.0))

    for frame in frames:
        for reading in frame.readings:
            profile = PROFILES[reading.metric_key]
            at_bound = reading.value in (profile.plausible_min, profile.plausible_max)
            assert abs(reading.value - profile.centre) >= 6 * profile.spread or at_bound


def test_a_stuck_sensor_repeats_its_previous_value() -> None:
    frames = simulate(single_fault(FaultKind.STUCK, 1.0, 3.0))

    stuck = 0
    for previous, frame in zip(frames, frames[1:], strict=False):
        for before, reading in zip(previous.readings, frame.readings, strict=True):
            if FaultKind.STUCK in reading.faults:
                stuck += 1
                assert reading.value == before.value
    assert stuck >= len(frames) - 1


def test_a_gap_skips_sequence_numbers() -> None:
    frames = simulate(single_fault(FaultKind.GAP, 0.4, 2.0, steps=30))
    sequences = [frame.sequence for frame in frames]

    assert tagged(frames, FaultKind.GAP)
    assert len(frames) < 30
    for previous, frame in zip(frames, frames[1:], strict=False):
        jumped = frame.sequence > previous.sequence + 1
        assert jumped == (FaultKind.GAP in frame.faults)
    assert sequences == sorted(sequences)


def test_a_duplicate_repeats_the_same_delivery() -> None:
    config = single_fault(FaultKind.DUPLICATE, 1.0, 1.0, steps=6)
    identity = DeviceIdentity(component_id=COMPONENT)
    frames = simulate(config)

    assert len(frames) == 12
    for original, copy in zip(frames[::2], frames[1::2], strict=True):
        assert FaultKind.DUPLICATE in copy.faults and FaultKind.DUPLICATE not in original.faults
        first_iot, again_iot = iot_delivery(original, identity), iot_delivery(copy, identity)
        assert first_iot["message"]["payload_b64"] == again_iot["message"]["payload_b64"]
        assert again_iot["message"]["received_at_ms"] > first_iot["message"]["received_at_ms"]


def test_out_of_order_frames_arrive_after_newer_ones() -> None:
    frames = simulate(single_fault(FaultKind.OUT_OF_ORDER, 0.4, 2.0, steps=30))

    late = tagged(frames, FaultKind.OUT_OF_ORDER)
    assert late
    for frame in late:
        earlier = frames[: frame.index]
        assert any(item.observed_at > frame.observed_at for item in earlier)
    assert sorted(frame.step for frame in frames) == list(range(30))


def test_clock_skew_moves_event_time_off_the_receive_clock() -> None:
    config = single_fault(FaultKind.CLOCK_SKEW, 1.0, 600.0)
    frames = simulate(config)

    for frame in frames:
        assert FaultKind.CLOCK_SKEW in frame.faults
        assert frame.observed_at - (config.start + config.interval * frame.step) == timedelta(
            seconds=600
        )
        assert QualityFlag.CLOCK_SKEW_FUTURE in classify(frame, 0).flags


def test_out_of_range_readings_leave_the_plausible_range() -> None:
    frames = simulate(single_fault(FaultKind.OUT_OF_RANGE, 1.0, 1.0))

    for frame in frames:
        for index, reading in enumerate(frame.readings):
            profile = PROFILES[reading.metric_key]
            assert not profile.plausible_min <= reading.value <= profile.plausible_max
            assert classify(frame, index).state is QualityState.OUT_OF_RANGE


def test_profiles_cover_the_generated_catalog() -> None:
    catalog = json.loads((ROOT / "testdata" / "metric_catalog.json").read_text(encoding="utf-8"))

    assert list(PROFILES) == [item["metric_key"] for item in catalog["metrics"]]
    for profile in PROFILES.values():
        assert profile.plausible_min <= profile.centre <= profile.plausible_max
        assert 0 < profile.spread


def test_configs_reject_impossible_settings() -> None:
    with pytest.raises(ValueError, match="rate"):
        Fault(FaultKind.SPIKE, 1.5, 1.0)
    with pytest.raises(ValueError, match="too small"):
        Fault(FaultKind.GAP, 0.5, 0.0)
    with pytest.raises(ValueError, match="one day"):
        Fault(FaultKind.CLOCK_SKEW, 0.5, 90_000.0)
    with pytest.raises(ValueError, match="once"):
        SimulationConfig(seed=1, faults=(Fault(FaultKind.GAP, 0.1, 1.0),) * 2)
    with pytest.raises(ValueError, match="time window"):
        SimulationConfig(seed=1, start=SIM_EPOCH.replace(year=2261, month=12, day=30))
    with pytest.raises(ValueError, match="unknown metrics"):
        simulate(SimulationConfig(seed=1, metrics=("water.unknown",)))


class _Stream:
    def __init__(self, failing_at: int | None = None) -> None:
        self.puts: list[tuple[str, bytes, str]] = []
        self.failing_at = failing_at

    def put_record(self, *, StreamName: str, Data: bytes, PartitionKey: str) -> dict[str, str]:
        if self.failing_at is not None and len(self.puts) == self.failing_at:
            raise RuntimeError("stream unavailable")
        self.puts.append((StreamName, Data, PartitionKey))
        return {"SequenceNumber": f"s-{len(self.puts)}"}


def test_stream_name_puts_each_message_unchanged_keyed_by_the_device_integration(
    capsys: pytest.CaptureFixture[str],
) -> None:
    stream = _Stream()
    config = SimulationConfig(seed=3, steps=3, faults=(Fault(FaultKind.DUPLICATE, 1.0, 1.0),))
    expected = deliveries(config, DeviceIdentity(component_id=COMPONENT))

    assert (
        main(
            [
                "--seed",
                "3",
                "--steps",
                "3",
                "--fault",
                "duplicate:1",
                "--component-id",
                COMPONENT,
                "--stream-name",
                STREAM_NAME,
            ],
            client_factory=lambda: stream,
            sleep=lambda seconds: None,
            clock=lambda: datetime(2100, 1, 1, tzinfo=UTC),
        )
        == 0
    )

    assert len(stream.puts) == len(expected) == 6
    for (name, data, key), item in zip(stream.puts, expected, strict=True):
        assert name == STREAM_NAME
        assert json.loads(data) == item["message"]
        assert key == item["message"]["device_integration_id"]
        assert ProviderIngressMessage.model_validate_json(data)
    assert capsys.readouterr().out.count("sequence_number=") == 6


def test_a_stream_failure_stops_the_run_with_the_error() -> None:
    stream = _Stream(failing_at=1)
    config = SimulationConfig(seed=3, steps=3)

    with pytest.raises(RuntimeError, match="stream unavailable"):
        send_deliveries(deliveries(config, DeviceIdentity()), stream, STREAM_NAME)

    assert len(stream.puts) == 1


def test_a_live_stream_run_paces_deliveries_on_the_simulated_timeline() -> None:
    stream = _Stream()
    start = datetime(2030, 1, 1, tzinfo=UTC)
    elapsed: list[float] = []

    def clock() -> datetime:
        return start + timedelta(seconds=sum(elapsed))

    arguments = ["--steps", "3", "--interval-seconds", "60", "--start", "2030-01-01T00:00:00Z"]

    assert (
        main(
            [*arguments, "--stream-name", STREAM_NAME],
            client_factory=lambda: stream,
            clock=clock,
            sleep=elapsed.append,
        )
        == 0
    )
    assert elapsed == [60.0, 60.0]
    assert len(stream.puts) == 3


def test_sending_without_a_schedule_never_sleeps() -> None:
    stream = _Stream()
    slept: list[float] = []
    items = deliveries(SimulationConfig(seed=1, steps=3), DeviceIdentity())

    send_deliveries(items, stream, STREAM_NAME, sleep=slept.append)

    assert slept == []
    assert len(stream.puts) == 3


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        ["--emit", "jsonl", "--stream-name", STREAM_NAME],
        ["--emit", "csv"],
        ["--target", "http://127.0.0.1:9/ingest/v2/observations"],
        ["--emit", "jsonl", "--entry-point", "iot"],
        ["--emit", "jsonl", "--external-device-id", "sensor-sim-01"],
        ["--emit", "jsonl", "--fault", "bogus"],
        ["--emit", "jsonl", "--fault", "spike:2"],
        ["--emit", "jsonl", "--fault", "spike:0.1:1:2"],
        ["--emit", "jsonl", "--start", "2026-01-01T00:00:00"],
        ["--emit", "jsonl", "--start", "yesterday"],
        ["--emit", "jsonl", "--metrics", "water.unknown"],
        ["--emit", "jsonl", "--steps", "0"],
    ],
)
def test_the_cli_refuses_bad_usage(arguments: list[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(arguments)
    assert raised.value.code == 2


def test_start_now_is_accepted_for_live_targets(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--emit", "jsonl", "--steps", "1", "--start", "now"]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 1


@pytest.mark.parametrize(
    "other",
    [
        DeviceIdentity(device_integration_id="di_" + "6" * 32),
        DeviceIdentity(component_id=COMPONENT),
        DeviceIdentity(with_sequence=False),
        DeviceIdentity(principal_id="f" * 64),
    ],
)
def test_a_different_identity_changes_every_delivery(other: DeviceIdentity) -> None:
    config = SimulationConfig(seed=5, steps=3)
    base = jsonl(item["message"] for item in deliveries(config, DeviceIdentity()))
    changed = jsonl(item["message"] for item in deliveries(config, other))

    assert set(base).isdisjoint(changed)


def test_the_simulator_has_no_https_surface() -> None:
    source = SCRIPT.read_text(encoding="utf-8")

    for removed in ("EntryPoint", "https_delivery", "lpi_", "Authorization", "/ingest/v2"):
        assert removed not in source
    assert not hasattr(sensor_sim, "TOKEN_ENV")


def test_the_readme_rehearsal_sends_observations_after_the_seeded_deployment_started() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(r"python scripts/dev/sensor_sim\.py ((?:.*\\\n)*.*)", readme)
    assert match
    argv = shlex.split(match.group(1).replace("\\\n", " "))
    arguments = sensor_sim.build_parser().parse_args(
        [item.replace("<device_integration_id>", "di_" + "1" * 32) for item in argv]
    )
    assert arguments.stream_name
    assert arguments.start > datetime.now(UTC) - timedelta(minutes=1)


def test_the_stream_client_uses_the_worker_local_kinesis_configuration(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_ENV", "local")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("KINESIS_ENDPOINT_URL", "http://localhost:4568")
    captured: dict[str, Any] = {}

    def fake_client(service: str, **kwargs: Any) -> object:
        captured["service"] = service
        captured.update(kwargs)
        return object()

    monkeypatch.setattr("scripts.dev.sensor_sim.boto3.client", fake_client)
    sensor_sim.stream_client()
    assert captured == {
        "service": "kinesis",
        "region_name": "us-east-1",
        "endpoint_url": "http://localhost:4568",
        "aws_access_key_id": "local",
        "aws_secret_access_key": "local",
    }


def test_the_default_environment_is_the_one_the_local_seed_and_worker_use(
    capsys: pytest.CaptureFixture[str],
) -> None:
    worker = WorkerSettings(_env_file=None).environment_name
    api = Settings(_env_file=None).environment_name

    assert sensor_sim.DEFAULT_ENVIRONMENT == worker == api
    assert sensor_sim.main(["--emit", "jsonl", "--steps", "1"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines
    for line in lines:
        assert json.loads(line)["message"]["client_id"].startswith(f"lp-{worker}-")


@settings(deadline=None)
@given(simulation_configs(), st.integers(0, 24), st.integers(1, 24), st.floats(-1e3, 1e3))
def test_an_excursion_changes_only_the_readings_it_covers(
    config: SimulationConfig, first_step: int, steps: int, value: float
) -> None:
    metric_key = config.metrics[0]
    excursion = Excursion(metric_key, value, first_step, steps)
    profile = PROFILES[metric_key]
    plain = simulate(config)
    disturbed = simulate(replace(config, excursion=excursion))

    assert len(plain) == len(disturbed)
    for before, after in zip(plain, disturbed, strict=True):
        assert replace(after, readings=before.readings) == before
        for old, new in zip(before.readings, after.readings, strict=True):
            if excursion.covers(after.step, new.metric_key):
                assert new.value == profile.emitted(profile.clamp(value))
            else:
                assert new == old


@pytest.mark.parametrize(
    "text",
    [
        "water.ph:9",
        "water.ph:nan:0:1",
        "water.ph:9:-1:1",
        "water.ph:9:0:0",
        "water.ph:9:0:1:2",
        "water.turbidity:9:0:1",
    ],
)
def test_an_unusable_excursion_is_a_usage_error(
    text: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as error:
        main(["--emit", "jsonl", "--excursion", text])

    assert error.value.code == 2
    assert "excursion" in capsys.readouterr().err


def test_the_excursion_option_reaches_the_emitted_messages(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--emit", "jsonl", "--steps", "3", "--excursion", "water.ph:4.5:1:1"]) == 0
    values = [
        observation["value"]
        for line in capsys.readouterr().out.splitlines()
        for observation in json.loads(line)["device_payload"]["observations"]
        if observation["metric_key"] == "water.ph"
    ]
    assert values[1] == 4.5 and values[0] > 6 and values[2] > 6
