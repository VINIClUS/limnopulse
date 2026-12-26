import argparse
import base64
import hashlib
import json
import math
import os
import random
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

import boto3

from limnopulse_core.adapters.aws_iot_naming import DEVICE_TOPIC_ROOT, AwsIotThingNaming
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.provider_ingress import PROVIDER_INGRESS_SCHEMA, ProviderStream
from limnopulse_core.domain.telemetry_v2 import (
    MAX_TELEMETRY_TIME,
    MIN_TELEMETRY_TIME,
    MetricValueType,
)
from limnopulse_core.domain.v2_common import format_utc_timestamp
from limnopulse_workers.settings import WorkerSettings, kinesis_client_kwargs

CATALOG_PATH = Path(__file__).resolve().parents[2] / "testdata" / "metric_catalog.json"
SIM_EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
DEFAULT_METRICS = ("water.temperature", "water.ph", "water.dissolved_oxygen")
DEFAULT_DEVICE_INTEGRATION_ID = "di_" + "5" * 32
DEFAULT_ENVIRONMENT = "local"
MAX_CLOCK_SKEW_SECONDS = 86_400.0
TIME_MARGIN = timedelta(days=2)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
HEALTHY_READINGS: Mapping[str, tuple[float, float]] = {
    "water.temperature": (27.0, 0.8),
    "water.ph": (7.2, 0.15),
    "water.dissolved_oxygen": (6.0, 0.4),
    "water.turbidity": (25.0, 5.0),
    "water.salinity": (5.0, 0.5),
    "device.battery_voltage": (3.7, 0.05),
    "device.rssi": (-70.0, 4.0),
}


class FaultKind(StrEnum):
    NOISE = "noise"
    DRIFT = "drift"
    SPIKE = "spike"
    STUCK = "stuck"
    GAP = "gap"
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    CLOCK_SKEW = "clock_skew"
    OUT_OF_RANGE = "out_of_range"


COUNTED_FAULTS = frozenset(
    {FaultKind.STUCK, FaultKind.GAP, FaultKind.DUPLICATE, FaultKind.OUT_OF_ORDER}
)
DEFAULT_MAGNITUDES: Mapping[FaultKind, float] = {
    FaultKind.NOISE: 3.0,
    FaultKind.DRIFT: 0.5,
    FaultKind.SPIKE: 8.0,
    FaultKind.STUCK: 3.0,
    FaultKind.GAP: 1.0,
    FaultKind.DUPLICATE: 1.0,
    FaultKind.OUT_OF_ORDER: 1.0,
    FaultKind.CLOCK_SKEW: 600.0,
    FaultKind.OUT_OF_RANGE: 1.0,
}


@dataclass(frozen=True)
class Fault:
    kind: FaultKind
    rate: float
    magnitude: float

    def __post_init__(self) -> None:
        if not 0.0 <= self.rate <= 1.0:
            raise ValueError(f"{self.kind} rate must be within [0, 1]")
        if not math.isfinite(self.magnitude):
            raise ValueError(f"{self.kind} magnitude must be finite")
        if self.kind is FaultKind.CLOCK_SKEW:
            if abs(self.magnitude) > MAX_CLOCK_SKEW_SECONDS:
                raise ValueError("clock_skew magnitude must be within one day")
        elif self.magnitude < (1.0 if self.kind in COUNTED_FAULTS else 0.0):
            raise ValueError(f"{self.kind} magnitude is too small")

    @property
    def count(self) -> int:
        return max(1, int(self.magnitude))


@dataclass(frozen=True)
class SensorProfile:
    metric_key: str
    source_unit: str
    integer: bool
    plausible_min: float
    plausible_max: float
    centre: float
    spread: float

    def clamp(self, value: float) -> float:
        return min(max(value, self.plausible_min), self.plausible_max)

    def emitted(self, value: float) -> float | int:
        return round(value) if self.integer else round(value, 3)


@dataclass(frozen=True)
class Excursion:
    metric_key: str
    value: float
    first_step: int
    steps: int

    def __post_init__(self) -> None:
        if not math.isfinite(self.value):
            raise ValueError("excursion value must be finite")
        if self.first_step < 0 or self.steps < 1:
            raise ValueError("an excursion covers at least one step from step 0 on")

    def covers(self, step: int, metric_key: str) -> bool:
        return (
            metric_key == self.metric_key and self.first_step <= step < self.first_step + self.steps
        )


@dataclass(frozen=True)
class Silence:
    first_step: int
    steps: int | None = None
    metric_key: str | None = None

    def __post_init__(self) -> None:
        if self.first_step < 0 or (self.steps is not None and self.steps < 1):
            raise ValueError("a silence covers at least one step from step 0 on")

    def covers(self, step: int, metric_key: str) -> bool:
        return (
            self.metric_key in (None, metric_key)
            and self.first_step <= step
            and (self.steps is None or step < self.first_step + self.steps)
        )


@dataclass(frozen=True)
class Outage:
    first_step: int
    steps: int

    def __post_init__(self) -> None:
        if self.first_step < 0 or self.steps < 1:
            raise ValueError("an outage covers at least one step from step 0 on")

    @property
    def reconnection_step(self) -> int:
        return self.first_step + self.steps

    def covers(self, step: int) -> bool:
        return self.first_step <= step < self.reconnection_step


@dataclass(frozen=True)
class LevelShift:
    metric_key: str
    relative_change: float
    first_step: int

    def __post_init__(self) -> None:
        if not math.isfinite(self.relative_change):
            raise ValueError("the relative change of a level shift must be finite")
        if self.first_step < 0:
            raise ValueError("a level shift starts at step 0 or later")

    def covers(self, step: int, metric_key: str) -> bool:
        return metric_key == self.metric_key and step >= self.first_step


@dataclass(frozen=True)
class SimulationConfig:
    seed: int
    steps: int = 10
    interval: timedelta = timedelta(minutes=1)
    start: datetime = SIM_EPOCH
    metrics: tuple[str, ...] = DEFAULT_METRICS
    faults: tuple[Fault, ...] = ()
    first_sequence: int = 1
    excursion: Excursion | None = None
    silences: tuple[Silence, ...] = ()
    outage: Outage | None = None
    level_shift: LevelShift | None = None

    def __post_init__(self) -> None:
        if self.steps < 1:
            raise ValueError("steps must be at least 1")
        if self.interval <= timedelta(0):
            raise ValueError("interval must be positive")
        if not self.metrics or len(set(self.metrics)) != len(self.metrics):
            raise ValueError("metrics must be distinct and not empty")
        if len({fault.kind for fault in self.faults}) != len(self.faults):
            raise ValueError("each fault kind may be configured once")
        if self.start.tzinfo is None or self.start.utcoffset() is None:
            raise ValueError("start must be timezone-aware")
        end = self.start + self.interval * self.steps
        if self.start < MIN_TELEMETRY_TIME + TIME_MARGIN or end > MAX_TELEMETRY_TIME - TIME_MARGIN:
            raise ValueError("the simulated span must stay inside the telemetry time window")
        if self.first_sequence < 0:
            raise ValueError("first_sequence must not be negative")
        if self.excursion is not None and self.excursion.metric_key not in self.metrics:
            raise ValueError("the excursion metric must be simulated")
        if any(item.metric_key not in (None, *self.metrics) for item in self.silences):
            raise ValueError("the silence metric must be simulated")
        if self.outage is not None and self.outage.reconnection_step >= self.steps:
            raise ValueError("the outage must reconnect inside the simulated steps")
        if self.level_shift is not None and self.level_shift.metric_key not in self.metrics:
            raise ValueError("the level shift metric must be simulated")

    def delivery_step(self, step: int) -> int:
        if self.outage is not None and self.outage.covers(step):
            return self.outage.reconnection_step
        return step

    def fault(self, kind: FaultKind) -> Fault | None:
        return next((fault for fault in self.faults if fault.kind is kind), None)

    def fingerprint(self) -> str:
        description: dict[str, Any] = {
            "seed": self.seed,
            "steps": self.steps,
            "interval_us": self.interval // timedelta(microseconds=1),
            "start": format_utc_timestamp(self.start),
            "metrics": list(self.metrics),
            "faults": [[fault.kind.value, fault.rate, fault.magnitude] for fault in self.faults],
            "first_sequence": self.first_sequence,
        }
        if self.excursion is not None:
            description["excursion"] = asdict(self.excursion)
        if self.silences:
            description["silences"] = [asdict(silence) for silence in self.silences]
        if self.outage is not None:
            description["outage"] = asdict(self.outage)
        if self.level_shift is not None:
            description["level_shift"] = asdict(self.level_shift)
        canonical = json.dumps(description, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]


@dataclass(frozen=True)
class Reading:
    metric_key: str
    value: float | int
    source_unit: str
    faults: frozenset[FaultKind]


@dataclass(frozen=True)
class Frame:
    index: int
    step: int
    sequence: int
    observed_at: datetime
    received_at: datetime
    readings: tuple[Reading, ...]
    faults: frozenset[FaultKind]

    def all_faults(self) -> list[str]:
        kinds = set(self.faults).union(*(reading.faults for reading in self.readings))
        return sorted(kind.value for kind in kinds)


@dataclass(frozen=True)
class DeviceIdentity:
    component_id: str | None = None
    device_integration_id: str = DEFAULT_DEVICE_INTEGRATION_ID
    environment: str = DEFAULT_ENVIRONMENT
    principal_id: str | None = None
    with_sequence: bool = True

    def principal(self) -> str:
        if self.principal_id is not None:
            return self.principal_id
        seed = f"limnopulse-sensor-sim:{self.device_integration_id}".encode()
        return hashlib.sha256(seed).hexdigest()


def load_profiles(path: Path = CATALOG_PATH) -> dict[str, SensorProfile]:
    document = json.loads(path.read_text(encoding="utf-8"))
    profiles: dict[str, SensorProfile] = {}
    for item in document["metrics"]:
        key = str(item["metric_key"])
        definition = metric_definition(key, version=str(document["catalog_version"]))
        if definition is None:
            raise ValueError(f"{key} is not in the domain metric catalog")
        span = definition.plausible_max - definition.plausible_min
        centre, spread = HEALTHY_READINGS.get(
            key, ((definition.plausible_min + definition.plausible_max) / 2, span / 100)
        )
        profiles[key] = SensorProfile(
            metric_key=key,
            source_unit=definition.canonical_unit,
            integer=definition.value_type is MetricValueType.INTEGER,
            plausible_min=definition.plausible_min,
            plausible_max=definition.plausible_max,
            centre=centre,
            spread=spread,
        )
    return profiles


class _Simulation:
    def __init__(self, config: SimulationConfig, profiles: Mapping[str, SensorProfile]) -> None:
        unknown = sorted(set(config.metrics) - set(profiles))
        if unknown:
            raise ValueError(f"unknown metrics: {unknown}")
        self.config = config
        self.profiles = [profiles[key] for key in config.metrics]
        self.rng = random.Random(config.seed)
        self.drift: dict[str, float] = {}
        self.last: dict[str, float] = {}
        self.stuck: dict[str, int] = {}
        self.measured: dict[str, int] = {}
        self.received: list[datetime] = []

    def fires(self, kind: FaultKind) -> Fault | None:
        fault = self.config.fault(kind)
        if fault is None or self.rng.random() >= fault.rate:
            return None
        return fault

    def reading(self, profile: SensorProfile, step: int) -> Reading:
        key = profile.metric_key
        tags: set[FaultKind] = set()
        value = profile.centre + self.rng.gauss(0.0, profile.spread / 4)
        if noise := self.fires(FaultKind.NOISE):
            value += self.rng.gauss(0.0, profile.spread * noise.magnitude)
            tags.add(FaultKind.NOISE)
        if drift := self.fires(FaultKind.DRIFT):
            self.drift[key] = self.drift.get(key, 0.0) + profile.spread * drift.magnitude
        if self.drift.get(key, 0.0):
            value += self.drift[key]
            tags.add(FaultKind.DRIFT)
        if spike := self.fires(FaultKind.SPIKE):
            value += self.rng.choice((-1.0, 1.0)) * profile.spread * spike.magnitude
            tags.add(FaultKind.SPIKE)
        if self.stuck.get(key, 0) > 0 and key in self.last:
            self.stuck[key] -= 1
            value = self.last[key]
            tags = {FaultKind.STUCK}
        elif (stuck := self.fires(FaultKind.STUCK)) and key in self.last:
            self.stuck[key] = stuck.count - 1
            value = self.last[key]
            tags = {FaultKind.STUCK}
        value = profile.clamp(value)
        if out_of_range := self.fires(FaultKind.OUT_OF_RANGE):
            beyond = profile.spread * (1.0 + out_of_range.magnitude)
            if self.rng.random() < 0.5:
                value = profile.plausible_min - beyond
            else:
                value = profile.plausible_max + beyond
            tags.add(FaultKind.OUT_OF_RANGE)
        else:
            self.last[key] = value
            if FaultKind.STUCK not in tags:
                self.measured[key] = step
        return Reading(key, profile.emitted(value), profile.source_unit, frozenset(tags))

    def during_excursion(self, reading: Reading, step: int) -> Reading:
        excursion = self.config.excursion
        if excursion is None or not excursion.covers(step, reading.metric_key):
            return reading
        profile = next(item for item in self.profiles if item.metric_key == reading.metric_key)
        value = profile.emitted(profile.clamp(excursion.value))
        return replace(reading, value=value, faults=frozenset())

    def frames(self) -> list[Frame]:
        config = self.config
        frames: list[Frame] = []
        dropping = 0
        after_gap = False
        for step in range(config.steps):
            at = config.start + config.interval * step
            readings = tuple(
                self.shifted(self.during_excursion(self.reading(profile, step), step), step)
                for profile in self.profiles
            )
            tags: set[FaultKind] = set()
            observed = at
            if skew := self.fires(FaultKind.CLOCK_SKEW):
                observed = at + timedelta(seconds=skew.magnitude)
                tags.add(FaultKind.CLOCK_SKEW)
            received = at + timedelta(milliseconds=self.rng.randint(200, 3000))
            self.received.append(received)
            if dropping == 0 and (gap := self.fires(FaultKind.GAP)):
                dropping = gap.count
            if dropping > 0:
                dropping -= 1
                after_gap = True
                continue
            if after_gap:
                tags.add(FaultKind.GAP)
                after_gap = False
            frame = Frame(
                index=0,
                step=step,
                sequence=config.first_sequence + step,
                observed_at=observed,
                received_at=received,
                readings=readings,
                faults=frozenset(tags),
            )
            frames.append(frame)
        return frames

    def stream(self, frames: list[Frame]) -> list[Frame]:
        keyed: list[tuple[float, Frame]] = []
        for position, frame in enumerate(frames):
            delay = self.fires(FaultKind.OUT_OF_ORDER)
            keyed.append((position + (delay.count + 0.5 if delay else 0.0), frame))
        ordered = [frame for _, frame in sorted(keyed, key=lambda pair: pair[0])]
        emitted: list[Frame] = []
        for frame in ordered:
            emitted.append(frame)
            if duplicate := self.fires(FaultKind.DUPLICATE):
                for _ in range(duplicate.count):
                    lag = timedelta(milliseconds=self.rng.randint(100, 5000))
                    emitted.append(
                        replace(
                            frame,
                            received_at=frame.received_at + lag,
                            faults=frame.faults | {FaultKind.DUPLICATE},
                        )
                    )
        return emitted

    def shifted(self, reading: Reading, step: int) -> Reading:
        shift = self.config.level_shift
        excursion = self.config.excursion
        stuck = FaultKind.STUCK in reading.faults
        measured_at = self.measured[reading.metric_key] if stuck else step
        if (
            shift is None
            or not shift.covers(measured_at, reading.metric_key)
            or FaultKind.OUT_OF_RANGE in reading.faults
            or (excursion is not None and excursion.covers(step, reading.metric_key))
        ):
            return reading
        profile = next(item for item in self.profiles if item.metric_key == reading.metric_key)
        value = profile.clamp(reading.value * (1.0 + shift.relative_change))
        return replace(reading, value=profile.emitted(value))

    def disturbed(self, frames: list[Frame]) -> list[Frame]:
        measured: list[Frame] = []
        for frame in frames:
            readings = tuple(
                reading
                for reading in frame.readings
                if not any(
                    silence.covers(frame.step, reading.metric_key)
                    for silence in self.config.silences
                )
            )
            if readings:
                measured.append(replace(frame, readings=readings))
        return self.labelled(self.buffered(measured))

    def labelled(self, frames: list[Frame]) -> list[Frame]:
        labelled: list[Frame] = []
        newest = -1
        for frame in frames:
            if frame.step < newest:
                frame = replace(frame, faults=frame.faults | {FaultKind.OUT_OF_ORDER})
            newest = max(newest, frame.step)
            labelled.append(frame)
        return labelled

    def buffered(self, frames: list[Frame]) -> list[Frame]:
        outage = self.config.outage
        if outage is None:
            return frames
        received = self.received[outage.reconnection_step]
        held = [
            replace(frame, received_at=received) for frame in frames if outage.covers(frame.step)
        ]
        live = [frame for frame in frames if not outage.covers(frame.step)]
        flush = next(
            (
                position
                for position, frame in enumerate(live)
                if frame.step >= outage.reconnection_step
            ),
            len(live),
        )
        return [*live[:flush], *held, *live[flush:]]


def simulate(
    config: SimulationConfig, profiles: Mapping[str, SensorProfile] | None = None
) -> tuple[Frame, ...]:
    simulation = _Simulation(config, load_profiles() if profiles is None else profiles)
    emitted = simulation.disturbed(simulation.stream(simulation.frames()))
    return tuple(replace(frame, index=index) for index, frame in enumerate(emitted))


def _observations(frame: Frame, identity: DeviceIdentity) -> list[dict[str, Any]]:
    observations: list[dict[str, Any]] = []
    for reading in frame.readings:
        item: dict[str, Any] = {
            "metric_key": reading.metric_key,
            "value": reading.value,
            "source_unit": reading.source_unit,
            "observed_at": format_utc_timestamp(frame.observed_at),
        }
        if identity.with_sequence:
            item["sequence"] = frame.sequence
        if identity.component_id is not None:
            item["component_id"] = identity.component_id
        observations.append(item)
    return observations


def iot_delivery(frame: Frame, identity: DeviceIdentity) -> dict[str, Any]:
    payload = {"observations": _observations(frame, identity)}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    integration = identity.device_integration_id
    stream = ProviderStream.TELEMETRY.value
    return {
        "index": frame.index,
        "step": frame.step,
        "faults": frame.all_faults(),
        "topic": f"{DEVICE_TOPIC_ROOT}/{integration}/{stream}",
        "device_payload": payload,
        "message": {
            "schema": PROVIDER_INGRESS_SCHEMA,
            "payload_b64": base64.b64encode(encoded).decode("ascii"),
            "device_integration_id": integration,
            "stream": stream,
            "client_id": AwsIotThingNaming(identity.environment).identity_name(integration),
            "principal_id": identity.principal(),
            "received_at_ms": (frame.received_at - EPOCH) // timedelta(milliseconds=1),
        },
    }


def deliveries(
    config: SimulationConfig,
    identity: DeviceIdentity,
    profiles: Mapping[str, SensorProfile] | None = None,
) -> list[dict[str, Any]]:
    return [iot_delivery(frame, identity) for frame in simulate(config, profiles)]


def jsonl(items: Iterable[Mapping[str, Any]]) -> list[str]:
    return [
        json.dumps(item, sort_keys=True, separators=(",", ":"), allow_nan=False) for item in items
    ]


Clock = Callable[[], datetime]
Sleeper = Callable[[float], None]


def _now() -> datetime:
    return datetime.now(UTC)


def send_time(config: SimulationConfig, item: Mapping[str, Any]) -> datetime:
    return config.start + config.delivery_step(int(item["step"])) * config.interval


class StreamClient(Protocol):
    def put_record(
        self, *, StreamName: str, Data: bytes, PartitionKey: str
    ) -> Mapping[str, Any]: ...


def stream_client() -> StreamClient:
    client: StreamClient = boto3.client("kinesis", **kinesis_client_kwargs(WorkerSettings()))
    return client


def send_deliveries(
    items: Sequence[Mapping[str, Any]],
    client: StreamClient,
    stream_name: str,
    send_at: Callable[[Mapping[str, Any]], datetime] | None = None,
    clock: Clock = _now,
    sleep: Sleeper = time.sleep,
) -> None:
    for item in items:
        if send_at is not None:
            wait = (send_at(item) - clock()).total_seconds()
            if wait > 0:
                sleep(wait)
        message = item["message"]
        body = json.dumps(message, separators=(",", ":"), allow_nan=False)
        response = client.put_record(
            StreamName=stream_name,
            Data=body.encode("utf-8"),
            PartitionKey=message["device_integration_id"],
        )
        print(
            f"delivery {item['index']} step={item['step']} "
            f"sequence_number={response.get('SequenceNumber')}"
        )


def parse_fault(text: str) -> Fault:
    kind_text, *numbers = text.split(":")
    try:
        kind = FaultKind(kind_text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"unknown fault kind {kind_text!r}") from None
    if len(numbers) > 2:
        raise argparse.ArgumentTypeError("a fault is KIND[:RATE[:MAGNITUDE]]")
    try:
        rate = float(numbers[0]) if numbers else 0.2
        magnitude = float(numbers[1]) if len(numbers) > 1 else DEFAULT_MAGNITUDES[kind]
        return Fault(kind, rate, magnitude)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from None


def parse_excursion(text: str) -> Excursion:
    try:
        metric_key, value, first_step, steps = text.split(":")
        return Excursion(metric_key, float(value), int(first_step), int(steps))
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"an excursion is METRIC:VALUE:FIRST_STEP:STEPS ({error})"
        ) from None


def parse_silence(text: str) -> Silence:
    try:
        first_step, _, rest = text.partition(":")
        steps, _, metric_key = rest.partition(":")
        return Silence(int(first_step), int(steps) if steps else None, metric_key or None)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"a silence is FIRST_STEP[:[STEPS][:METRIC]] ({error})"
        ) from None


def parse_outage(text: str) -> Outage:
    try:
        first_step, steps = text.split(":")
        return Outage(int(first_step), int(steps))
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"an outage is FIRST_STEP:STEPS ({error})") from None


def parse_level_shift(text: str) -> LevelShift:
    try:
        metric_key, relative_change, first_step = text.split(":")
        return LevelShift(metric_key, float(relative_change), int(first_step))
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"a level shift is METRIC:RELATIVE_CHANGE:FIRST_STEP ({error})"
        ) from None


def parse_start(text: str) -> datetime:
    if text == "now":
        return datetime.now(UTC).replace(microsecond=0)
    try:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid start {text!r}") from None
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError("start must carry a UTC offset")
    return value.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sensor_sim.py",
        description="Deterministic water-quality sensor simulator for the AWS IoT ingest path.",
    )
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--emit", choices=["jsonl"])
    output.add_argument("--stream-name", metavar="NAME")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--steps", type=int, default=10)
    parser.add_argument("--interval-seconds", type=float, default=60.0)
    parser.add_argument("--start", type=parse_start, default=SIM_EPOCH)
    parser.add_argument("--metrics", default=",".join(DEFAULT_METRICS))
    parser.add_argument("--fault", type=parse_fault, action="append", default=[])
    parser.add_argument("--excursion", type=parse_excursion)
    parser.add_argument("--silence", type=parse_silence, action="append", default=[])
    parser.add_argument("--outage", type=parse_outage)
    parser.add_argument("--level-shift", type=parse_level_shift)
    parser.add_argument("--component-id")
    parser.add_argument("--device-integration-id", default=DEFAULT_DEVICE_INTEGRATION_ID)
    parser.add_argument("--environment", default=DEFAULT_ENVIRONMENT)
    parser.add_argument("--principal-id")
    parser.add_argument("--no-sequence", action="store_true")
    return parser


def _write_lines(lines: Sequence[str]) -> None:
    try:
        for line in lines:
            sys.stdout.write(line + "\n")
        sys.stdout.flush()
    except BrokenPipeError:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())


def main(
    argv: Sequence[str] | None = None,
    client_factory: Callable[[], StreamClient] = stream_client,
    clock: Clock = _now,
    sleep: Sleeper = time.sleep,
) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        config = SimulationConfig(
            seed=arguments.seed,
            steps=arguments.steps,
            interval=timedelta(seconds=arguments.interval_seconds),
            start=arguments.start,
            metrics=tuple(item.strip() for item in arguments.metrics.split(",") if item.strip()),
            faults=tuple(arguments.fault),
            excursion=arguments.excursion,
            silences=tuple(arguments.silence),
            outage=arguments.outage,
            level_shift=arguments.level_shift,
        )
        identity = DeviceIdentity(
            component_id=arguments.component_id,
            device_integration_id=arguments.device_integration_id,
            environment=arguments.environment,
            principal_id=arguments.principal_id,
            with_sequence=not arguments.no_sequence,
        )
        items = deliveries(config, identity)
    except ValueError as error:
        parser.error(str(error))
    if arguments.emit == "jsonl":
        _write_lines(jsonl(items))
        return 0
    send_deliveries(
        items,
        client_factory(),
        arguments.stream_name,
        send_at=lambda item: send_time(config, item),
        clock=clock,
        sleep=sleep,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
