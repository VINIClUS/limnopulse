import json
import os
import re
import subprocess
import sys
import threading
import urllib.error
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings

from limnopulse_core.adapters.aws_iot_naming import AwsIotThingNaming, device_topics
from limnopulse_core.adapters.dynamodb_v2 import idempotency_key_hash
from limnopulse_core.domain.ids import is_canonical_id
from limnopulse_core.domain.ingestion import (
    CONNECTOR_VERSION_PATTERN,
    ComponentIngestState,
    IngestObservationBatch,
    ProviderObservationBatch,
    SequenceEvent,
    carries_ownership_field,
    classify_component_sequence,
)
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.provider_ingress import (
    ProviderIngressMessage,
    normalize_principal,
    provider_ingress_id,
)
from limnopulse_core.domain.telemetry_v2 import QualityFlag, QualityState, SourceObservation
from limnopulse_workers.domain.telemetry_quality import classify_quality
from limnopulse_workers.domain.telemetry_units import convert_to_canonical
from scripts.dev.sensor_sim import (
    SIM_EPOCH,
    TOKEN_ENV,
    DeviceIdentity,
    EntryPoint,
    Fault,
    FaultKind,
    Frame,
    SimulationConfig,
    deliveries,
    https_delivery,
    iot_delivery,
    jsonl,
    load_profiles,
    main,
    parse_target,
    simulate,
)
from tests.support.sensor_sim_strategies import device_identities, simulation_configs

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "dev" / "sensor_sim.py"
PROFILES = load_profiles()
COMPONENT = "cmp_" + "3" * 32
TOKEN = "lpi_ic_" + "a" * 32 + "_" + "S" * 43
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


@pytest.mark.parametrize("entry_point", ["https", "iot"])
def test_the_same_seed_writes_byte_identical_jsonl_in_separate_processes(entry_point: str) -> None:
    arguments = ["--seed", "1", "--emit", "jsonl", "--steps", "25", "--entry-point", entry_point]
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
    assert jsonl(deliveries(config, identity, EntryPoint.IOT)) == jsonl(
        iot_delivery(frame, identity) for frame in frames
    )
    naming = AwsIotThingNaming(identity.environment)
    integration = identity.device_integration_id

    for frame in frames:
        https = https_delivery(frame, config, identity)
        iot = iot_delivery(frame, identity)
        batch = IngestObservationBatch.model_validate(https["body"])
        message = ProviderIngressMessage.model_validate(iot["message"])
        document = json.loads(message.payload())

        assert len(batch.observations) == len(config.metrics)
        assert idempotency_key_hash(https["headers"]["Idempotency-Key"])
        assert re.fullmatch(CONNECTOR_VERSION_PATTERN, https["headers"]["X-Connector-Version"])
        assert document == iot["device_payload"] == {"observations": https["body"]["observations"]}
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
            for item in https["body"]["observations"]:
                SourceObservation.model_validate(item)
        for index, reading in enumerate(frame.readings):
            state = classify(frame, index).state
            assert (state is QualityState.OUT_OF_RANGE) == (
                FaultKind.OUT_OF_RANGE in reading.faults
            )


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
        first, again = (
            https_delivery(original, config, identity),
            https_delivery(copy, config, identity),
        )
        assert (first["body"], first["idempotency_key"]) == (
            again["body"],
            again["idempotency_key"],
        )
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


class _Recorder(BaseHTTPRequestHandler):
    server: "_IngestServer"

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.requests.append((dict(self.headers), json.loads(body)))
        status = self.server.statuses.pop(0) if self.server.statuses else 202
        answer = {"ingress_id": "ing_" + "1" * 32, "accepted_observations": 3, "replayed": False}
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(answer).encode())

    def log_message(self, format: str, *args: Any) -> None:
        return None


class _IngestServer(ThreadingHTTPServer):
    requests: list[tuple[dict[str, str], Any]]
    statuses: list[int]


@pytest.fixture
def ingest_server() -> Iterator[_IngestServer]:
    server = _IngestServer(("127.0.0.1", 0), _Recorder)
    server.requests, server.statuses = [], []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()


def url_of(server: _IngestServer) -> str:
    return f"http://127.0.0.1:{server.server_address[1]}/ingest/v2/observations"


def test_target_posts_each_delivery_with_the_connector_token(
    ingest_server: _IngestServer,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    arguments = [
        "--seed",
        "3",
        "--steps",
        "3",
        "--fault",
        "duplicate:1",
        "--component-id",
        COMPONENT,
    ]
    config = SimulationConfig(seed=3, steps=3, faults=(Fault(FaultKind.DUPLICATE, 1.0, 1.0),))
    expected = deliveries(config, DeviceIdentity(component_id=COMPONENT), EntryPoint.HTTPS)

    assert main([*arguments, "--target", url_of(ingest_server)]) == 0

    assert len(ingest_server.requests) == len(expected) == 6
    for (headers, body), item in zip(ingest_server.requests, expected, strict=True):
        assert headers["Authorization"] == f"Bearer {TOKEN}"
        assert headers["Idempotency-Key"] == item["idempotency_key"]
        assert headers["X-Connector-Version"] == item["headers"]["X-Connector-Version"]
        assert body == item["body"]
    output = capsys.readouterr()
    assert TOKEN not in output.out + output.err
    assert output.out.count("status=202") == 6


def test_target_fails_when_a_delivery_is_refused(
    ingest_server: _IngestServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    ingest_server.statuses.append(409)

    assert main(["--seed", "3", "--steps", "2", "--target", url_of(ingest_server)]) == 1
    assert len(ingest_server.requests) == 2


def test_target_reports_transport_failures(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)

    def unreachable(request: Any, timeout: float) -> Any:
        raise urllib.error.URLError("refused")

    target = "http://127.0.0.1:9/ingest/v2/observations"
    assert main(["--steps", "2", "--target", target], opener=unreachable) == 1
    assert capsys.readouterr().out.count("failed in transport: URLError") == 2


@pytest.mark.parametrize(
    "arguments",
    [
        ["--target", "http://127.0.0.1:9/ingest/v2/observations"],
        ["--target", "http://127.0.0.1:9/ingest/v2/observations", "--entry-point", "iot"],
        ["--target", "http://example.com/ingest/v2/observations"],
        ["--target", "https://ingest.example/other"],
        ["--target", "https://user:pw@ingest.example/ingest/v2/observations"],
        ["--target", "https://ingest.example/ingest/v2/observations?x=1"],
        ["--target", "file:///etc/passwd"],
        ["--emit", "jsonl", "--fault", "bogus"],
        ["--emit", "jsonl", "--fault", "spike:2"],
        ["--emit", "jsonl", "--fault", "spike:0.1:1:2"],
        ["--emit", "jsonl", "--start", "2026-01-01T00:00:00"],
        ["--emit", "jsonl", "--start", "yesterday"],
        ["--emit", "jsonl", "--metrics", "water.unknown"],
        ["--emit", "jsonl", "--steps", "0"],
    ],
)
def test_the_cli_refuses_bad_usage(arguments: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(TOKEN_ENV, raising=False)
    if "iot" in arguments:
        monkeypatch.setenv(TOKEN_ENV, TOKEN)

    with pytest.raises(SystemExit) as raised:
        main(arguments)
    assert raised.value.code == 2


def test_start_now_is_accepted_for_live_targets(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--emit", "jsonl", "--steps", "1", "--start", "now"]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 1


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("https://ingest.example/ingest/v2/observations", "https://ingest.example"),
        ("https://ingest.example:8443/ingest/v2/observations", "https://ingest.example:8443"),
        ("HTTP://127.0.0.1:9/ingest/v2/observations", "http://127.0.0.1:9"),
        ("http://[::1]:9/ingest/v2/observations", "http://[::1]:9"),
    ],
)
def test_targets_are_rebuilt_from_validated_parts(value: str, expected: str) -> None:
    assert parse_target(value) == expected + "/ingest/v2/observations"


@pytest.mark.parametrize(
    "other",
    [
        DeviceIdentity(external_device_id="sensor-sim-02"),
        DeviceIdentity(component_id=COMPONENT),
        DeviceIdentity(with_sequence=False),
    ],
)
def test_a_different_request_identity_gets_different_idempotency_keys(
    other: DeviceIdentity,
) -> None:
    config = SimulationConfig(seed=5, steps=3, faults=(Fault(FaultKind.DUPLICATE, 1.0, 1.0),))
    base = deliveries(config, DeviceIdentity(), EntryPoint.HTTPS)
    changed = deliveries(config, other, EntryPoint.HTTPS)

    assert {item["idempotency_key"] for item in base}.isdisjoint(
        item["idempotency_key"] for item in changed
    )
    for items in (base, changed):
        by_step: dict[int, set[str]] = {}
        for item in items:
            by_step.setdefault(item["step"], set()).add(item["idempotency_key"])
        assert all(len(keys) == 1 for keys in by_step.values())


def test_a_live_target_paces_deliveries_on_the_simulated_timeline(
    ingest_server: _IngestServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    start = datetime(2030, 1, 1, tzinfo=UTC)
    elapsed: list[float] = []

    def clock() -> datetime:
        return start + timedelta(seconds=sum(elapsed))

    arguments = ["--steps", "3", "--interval-seconds", "60", "--start", "2030-01-01T00:00:00Z"]

    assert (
        main([*arguments, "--target", url_of(ingest_server)], clock=clock, sleep=elapsed.append)
        == 0
    )
    assert elapsed == [60.0, 60.0]
    assert len(ingest_server.requests) == 3
