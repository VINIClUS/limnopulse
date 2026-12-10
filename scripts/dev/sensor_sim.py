import argparse
import base64
import hashlib
import json
import math
import os
import random
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from limnopulse_core.adapters.aws_iot_naming import DEVICE_TOPIC_ROOT, AwsIotThingNaming
from limnopulse_core.domain.ingestion import epoch_microseconds
from limnopulse_core.domain.metric_catalog import metric_definition
from limnopulse_core.domain.provider_ingress import PROVIDER_INGRESS_SCHEMA, ProviderStream
from limnopulse_core.domain.telemetry_v2 import (
    MAX_TELEMETRY_TIME,
    MIN_TELEMETRY_TIME,
    MetricValueType,
)
from limnopulse_core.domain.v2_common import format_utc_timestamp

CATALOG_PATH = Path(__file__).resolve().parents[2] / "testdata" / "metric_catalog.json"
CONNECTOR_VERSION = "limnopulse-sensor-sim/1"
TOKEN_ENV = "SENSOR_SIM_INGEST_TOKEN"
SIM_EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
DEFAULT_METRICS = ("water.temperature", "water.ph", "water.dissolved_oxygen")
DEFAULT_EXTERNAL_DEVICE_ID = "sensor-sim-01"
DEFAULT_DEVICE_INTEGRATION_ID = "di_" + "5" * 32
DEFAULT_ENVIRONMENT = "dev"
MAX_CLOCK_SKEW_SECONDS = 86_400.0
TIME_MARGIN = timedelta(days=2)
TIMEOUT_SECONDS = 20
INGEST_PATH = "/ingest/v2/observations"
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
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


class EntryPoint(StrEnum):
    HTTPS = "https"
    IOT = "iot"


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
class SimulationConfig:
    seed: int
    steps: int = 10
    interval: timedelta = timedelta(minutes=1)
    start: datetime = SIM_EPOCH
    metrics: tuple[str, ...] = DEFAULT_METRICS
    faults: tuple[Fault, ...] = ()
    first_sequence: int = 1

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

    def fault(self, kind: FaultKind) -> Fault | None:
        return next((fault for fault in self.faults if fault.kind is kind), None)

    def fingerprint(self) -> str:
        description = {
            "seed": self.seed,
            "steps": self.steps,
            "interval_us": self.interval // timedelta(microseconds=1),
            "start": format_utc_timestamp(self.start),
            "metrics": list(self.metrics),
            "faults": [[fault.kind.value, fault.rate, fault.magnitude] for fault in self.faults],
            "first_sequence": self.first_sequence,
        }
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
    external_device_id: str = DEFAULT_EXTERNAL_DEVICE_ID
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

    def fires(self, kind: FaultKind) -> Fault | None:
        fault = self.config.fault(kind)
        if fault is None or self.rng.random() >= fault.rate:
            return None
        return fault

    def reading(self, profile: SensorProfile) -> Reading:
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
        return Reading(key, profile.emitted(value), profile.source_unit, frozenset(tags))

    def frames(self) -> list[Frame]:
        config = self.config
        frames: list[Frame] = []
        dropping = 0
        after_gap = False
        for step in range(config.steps):
            at = config.start + config.interval * step
            readings = tuple(self.reading(profile) for profile in self.profiles)
            tags: set[FaultKind] = set()
            observed = at
            if skew := self.fires(FaultKind.CLOCK_SKEW):
                observed = at + timedelta(seconds=skew.magnitude)
                tags.add(FaultKind.CLOCK_SKEW)
            received = at + timedelta(milliseconds=self.rng.randint(200, 3000))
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
        newest = -1
        for frame in ordered:
            if frame.step < newest:
                frame = replace(frame, faults=frame.faults | {FaultKind.OUT_OF_ORDER})
            newest = max(newest, frame.step)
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
        return [replace(frame, index=index) for index, frame in enumerate(emitted)]


def simulate(
    config: SimulationConfig, profiles: Mapping[str, SensorProfile] | None = None
) -> tuple[Frame, ...]:
    simulation = _Simulation(config, load_profiles() if profiles is None else profiles)
    return tuple(simulation.stream(simulation.frames()))


def idempotency_key(config: SimulationConfig, identity: DeviceIdentity, step: int) -> str:
    request = {
        "config": config.fingerprint(),
        "external_device_id": identity.external_device_id,
        "component_id": identity.component_id,
        "with_sequence": identity.with_sequence,
    }
    encoded = json.dumps(request, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return f"sim-{hashlib.sha256(encoded).hexdigest()[:12]}-{step:06d}"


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


def https_delivery(
    frame: Frame, config: SimulationConfig, identity: DeviceIdentity
) -> dict[str, Any]:
    key = idempotency_key(config, identity, frame.step)
    return {
        "entry_point": EntryPoint.HTTPS.value,
        "index": frame.index,
        "step": frame.step,
        "faults": frame.all_faults(),
        "idempotency_key": key,
        "headers": {
            "Content-Type": "application/json",
            "Idempotency-Key": key,
            "X-Connector-Version": CONNECTOR_VERSION,
        },
        "body": {
            "external_device_id": identity.external_device_id,
            "observations": _observations(frame, identity),
        },
    }


def iot_delivery(frame: Frame, identity: DeviceIdentity) -> dict[str, Any]:
    payload = {"observations": _observations(frame, identity)}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    integration = identity.device_integration_id
    stream = ProviderStream.TELEMETRY.value
    return {
        "entry_point": EntryPoint.IOT.value,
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
            "received_at_ms": epoch_microseconds(frame.received_at) // 1000,
        },
    }


def deliveries(
    config: SimulationConfig,
    identity: DeviceIdentity,
    entry_point: EntryPoint,
    profiles: Mapping[str, SensorProfile] | None = None,
) -> list[dict[str, Any]]:
    frames = simulate(config, profiles)
    if entry_point is EntryPoint.IOT:
        return [iot_delivery(frame, identity) for frame in frames]
    return [https_delivery(frame, config, identity) for frame in frames]


def jsonl(items: Iterable[Mapping[str, Any]]) -> list[str]:
    return [
        json.dumps(item, sort_keys=True, separators=(",", ":"), allow_nan=False) for item in items
    ]


Opener = Callable[[urllib.request.Request, float], Any]


def _open(request: urllib.request.Request, timeout: float) -> Any:
    return urllib.request.urlopen(request, timeout=timeout)


Clock = Callable[[], datetime]
Sleeper = Callable[[float], None]


def _now() -> datetime:
    return datetime.now(UTC)


def send_time(config: SimulationConfig, item: Mapping[str, Any]) -> datetime:
    return config.start + int(item["step"]) * config.interval


def post_deliveries(
    items: Sequence[Mapping[str, Any]],
    url: str,
    token: str,
    opener: Opener = _open,
    send_at: Callable[[Mapping[str, Any]], datetime] | None = None,
    clock: Clock = _now,
    sleep: Sleeper = time.sleep,
) -> int:
    failures = 0
    for item in items:
        if send_at is not None:
            wait = (send_at(item) - clock()).total_seconds()
            if wait > 0:
                sleep(wait)
        body = json.dumps(item["body"], separators=(",", ":"), allow_nan=False).encode("utf-8")
        request = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={**item["headers"], "Authorization": f"Bearer {token}"},
        )
        try:
            with opener(request, TIMEOUT_SECONDS) as response:
                status = int(response.status)
                answer = json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as error:
            status, answer = error.code, {}
        except (urllib.error.URLError, TimeoutError) as error:
            print(f"delivery {item['index']} failed in transport: {type(error).__name__}")
            failures += 1
            continue
        print(
            f"delivery {item['index']} step={item['step']} status={status} "
            f"ingress_id={answer.get('ingress_id')} replayed={answer.get('replayed')}"
        )
        if status != 202:
            failures += 1
    return 1 if failures else 0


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


def parse_target(value: str) -> str:
    parts = urlsplit(value)
    host = parts.hostname or ""
    if parts.scheme == "https" and host:
        scheme = "https"
    elif parts.scheme == "http" and host in LOOPBACK_HOSTS:
        scheme = "http"
    else:
        raise argparse.ArgumentTypeError("--target must be https, or http on a loopback host")
    if parts.username or parts.password or parts.query or parts.fragment:
        raise argparse.ArgumentTypeError("--target takes no credentials, query or fragment")
    if parts.path != INGEST_PATH:
        raise argparse.ArgumentTypeError(f"--target path must be {INGEST_PATH}")
    netloc = f"[{host}]" if ":" in host else host
    if parts.port is not None:
        netloc = f"{netloc}:{parts.port}"
    return urlunsplit((scheme, netloc, INGEST_PATH, "", ""))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sensor_sim.py",
        description="Deterministic water-quality sensor simulator for the v2 ingest paths.",
    )
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--emit", choices=["jsonl"])
    output.add_argument("--target", metavar="URL", type=parse_target)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--steps", type=int, default=10)
    parser.add_argument("--interval-seconds", type=float, default=60.0)
    parser.add_argument("--start", type=parse_start, default=SIM_EPOCH)
    parser.add_argument("--metrics", default=",".join(DEFAULT_METRICS))
    parser.add_argument("--fault", type=parse_fault, action="append", default=[])
    parser.add_argument(
        "--entry-point", choices=[item.value for item in EntryPoint], default="https"
    )
    parser.add_argument("--external-device-id", default=DEFAULT_EXTERNAL_DEVICE_ID)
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
    opener: Opener = _open,
    clock: Clock = _now,
    sleep: Sleeper = time.sleep,
) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    entry_point = EntryPoint(arguments.entry_point)
    try:
        config = SimulationConfig(
            seed=arguments.seed,
            steps=arguments.steps,
            interval=timedelta(seconds=arguments.interval_seconds),
            start=arguments.start,
            metrics=tuple(item.strip() for item in arguments.metrics.split(",") if item.strip()),
            faults=tuple(arguments.fault),
        )
        identity = DeviceIdentity(
            external_device_id=arguments.external_device_id,
            component_id=arguments.component_id,
            device_integration_id=arguments.device_integration_id,
            environment=arguments.environment,
            principal_id=arguments.principal_id,
            with_sequence=not arguments.no_sequence,
        )
        items = deliveries(config, identity, entry_point)
    except ValueError as error:
        parser.error(str(error))
    if arguments.emit == "jsonl":
        _write_lines(jsonl(items))
        return 0
    if entry_point is not EntryPoint.HTTPS:
        parser.error("--target posts to the HTTPS ingress; IoT-direct publishes need AWS IoT")
    token = os.environ.get(TOKEN_ENV, "").strip()
    if not token:
        parser.error(f"{TOKEN_ENV} must hold the connector's ingest token")
    return post_deliveries(
        items,
        arguments.target,
        token,
        opener,
        send_at=lambda item: send_time(config, item),
        clock=clock,
        sleep=sleep,
    )


if __name__ == "__main__":
    sys.exit(main())
