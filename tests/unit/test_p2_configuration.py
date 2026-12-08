import re
from pathlib import Path

import pytest
from pydantic import ValidationError

from limnopulse_api.core import config
from limnopulse_api.core.config import Settings

ROOT = Path(__file__).resolve().parents[2]
ENV_EXAMPLE = ROOT / ".env.example"
ENV_EXAMPLES = (ENV_EXAMPLE, ROOT / ".env.production.example")
README = ROOT / "README.md"
ARCHITECTURE = ROOT / "docs/architecture.md"

REMOVED_FLAGS = {
    "API_V2_ENABLED": "api_v2_enabled",
    "API_V2_TELEMETRY_ENABLED": "api_v2_telemetry_enabled",
    "TELEMETRY_V2_WRITE_ENABLED": "telemetry_v2_write_enabled",
    "TELEMETRY_LEGACY_DUAL_WRITE_ENABLED": "telemetry_legacy_dual_write_enabled",
    "V1_TELEMETRY_READ_SOURCE": "v1_telemetry_read_source",
    "V1_POND_DEVICE_PROJECTION_ENABLED": "v1_pond_device_projection_enabled",
}
DOCUMENTED_P2_SWITCHES = (
    "TELEMETRY_V2_WRITE_ENABLED",
    "TELEMETRY_LEGACY_DUAL_WRITE_ENABLED",
    "API_V2_TELEMETRY_ENABLED",
    "V1_TELEMETRY_READ_SOURCE",
)
DEV_CLI = "scripts/dev/ingest_reading_v2.py"
REMOVED_README_SENTENCE = "There are no `/v2` telemetry"
KEPT_README_GUARANTEE = "does not change any `/v1` path"
P2_HEADING = r"^(?P<level>#{2,3}) .*\b(?:P2|Phase 2)\b.*$"
HEADING = r"^#{2,3} .+$"
DRY_RUN = re.compile(r"dry[- ]run")
ARCHITECTURE_HEADINGS_BEFORE_P2_08 = (
    "## V4 architecture baseline",
    "## Delivery status",
    "## System view",
    "## Canonical names",
    "## M1 v2 domain foundation (behind disabled rollout flags)",
    "## Authentication and tenant authorization",
    "## Phase 3A: Alert Rule configuration",
    "## Phase 3B: evaluation",
    "## Phase 3C-A: email delivery",
    "## Phase 3C-B: Telegram binding and delivery",
    "## Security boundaries",
)


@pytest.fixture(autouse=True)
def _isolate_flag_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in REMOVED_FLAGS:
        monkeypatch.delenv(name, raising=False)


def _settings(**overrides: object) -> Settings:
    return Settings(_env_file=None, app_env="test", auth_mode="dev", **overrides)


def test_removed_rollout_flags_are_not_settings() -> None:
    assert set(REMOVED_FLAGS.values()).isdisjoint(Settings.model_fields)


def test_the_telemetry_read_source_type_is_gone() -> None:
    assert not hasattr(config, "TelemetryReadSource")


@pytest.mark.parametrize("env_name", sorted(REMOVED_FLAGS))
def test_a_removed_flag_left_in_the_environment_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, env_name: str
) -> None:
    baseline = _settings().model_dump()
    monkeypatch.setenv(env_name, "true")

    assert _settings().model_dump() == baseline


def test_settings_validation_errors_never_echo_secret_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "zq9x-influx-token-must-not-leak"
    for field in Settings.model_fields:
        if field == "influxdb_token":
            break
        monkeypatch.delenv(field.upper(), raising=False)
    monkeypatch.setenv("INFLUXDB_TOKEN", secret)
    monkeypatch.setenv("INGEST_V2_ENABLED", "true")
    monkeypatch.delenv("SQS_TELEMETRY_INGRESS_QUEUE_URL", raising=False)

    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None)

    assert "zq9x" not in str(exc_info.value)
    assert "INGEST_V2_ENABLED" in str(exc_info.value)


def _env_assignments(path: Path) -> dict[str, str]:
    assignments: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        name, value = stripped.split("=", 1)
        assert name not in assignments, f"duplicate {path.name} entry: {name}"
        assignments[name] = value
    return assignments


@pytest.mark.parametrize("example", ENV_EXAMPLES, ids=lambda path: path.name)
def test_env_examples_neither_assign_nor_mention_a_removed_flag(example: Path) -> None:
    text = example.read_text(encoding="utf-8")

    assert set(_env_assignments(example)).isdisjoint(REMOVED_FLAGS)
    for name in REMOVED_FLAGS:
        assert name not in text, name


def test_env_example_loads(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for name in _env_assignments(ENV_EXAMPLE):
        monkeypatch.delenv(name, raising=False)

    settings = Settings(_env_file=ENV_EXAMPLE)

    assert settings.ingest_v2_enabled is False


def _mask_fenced_code(text: str) -> str:
    masked: list[str] = []
    fence: str | None = None
    for line in text.splitlines(keepends=True):
        stripped = line.lstrip()
        marker = stripped[:3]
        opens_or_closes = marker in ("```", "~~~") and (fence is None or marker == fence)
        inside = fence is not None or opens_or_closes
        if opens_or_closes:
            fence = marker if fence is None else None
        body = line.rstrip("\r\n")
        masked.append(" " * len(body) + line[len(body) :] if inside else line)
    return "".join(masked)


def _headings(text: str) -> list[str]:
    return re.findall(HEADING, _mask_fenced_code(text), flags=re.MULTILINE)


def _section_span(text: str) -> tuple[int, int]:
    searchable = _mask_fenced_code(text)
    match = re.search(P2_HEADING, searchable, flags=re.MULTILINE)
    assert match is not None, f"missing section heading matching {P2_HEADING!r}"
    level = len(match.group("level"))
    following = re.search(rf"^#{{1,{level}}} ", searchable[match.end() :], flags=re.MULTILINE)
    end = match.end() + following.start() if following else len(text)
    return match.start(), end


def _section(text: str) -> str:
    start, end = _section_span(text)
    return text[start:end]


def _assert_documents_p2_rollout(section: str) -> None:
    for env_name in DOCUMENTED_P2_SWITCHES:
        assert env_name in section, env_name
    assert DEV_CLI in section
    assert "D16" in section
    assert "ships dark" in section.lower()
    assert "rollback" in section.lower()
    assert "restart" in section.lower()
    assert "ALERT_EVALUATOR_TELEMETRY_SOURCE" in section


def test_readme_replaces_the_no_v2_telemetry_sentence() -> None:
    readme = README.read_text(encoding="utf-8")

    assert REMOVED_README_SENTENCE not in readme
    assert KEPT_README_GUARANTEE in readme
    assert "API_V2_TELEMETRY_ENABLED" in readme


def test_readme_p2_section_documents_switches_cli_d16_and_rollback() -> None:
    section = _section(README.read_text(encoding="utf-8"))

    _assert_documents_p2_rollout(section)


def test_readme_p2_section_documents_the_both_switches_off_dry_run() -> None:
    section = " ".join(_section(README.read_text(encoding="utf-8")).split()).lower()

    assert DRY_RUN.search(section), "the README P2 section must describe the CLI dry run"


def test_section_search_ignores_headings_inside_fenced_code() -> None:
    text = (
        "## Intro\n\n```bash\n## P2 not a heading\n# comment\n```\n\n"
        "## P2 telemetry\n\nbody\n\n```sh\n# still the P2 body\n```\n\nmore\n\n## Next\n"
    )

    section = _section(text)

    assert section.startswith("## P2 telemetry")
    assert "# still the P2 body" in section and "more" in section
    assert "## Next" not in section
    assert _headings(text) == ["## Intro", "## P2 telemetry", "## Next"]


def test_architecture_adds_a_p2_section_and_keeps_its_pinned_header() -> None:
    architecture = ARCHITECTURE.read_text(encoding="utf-8")

    assert "**Version:** 1.4" in architecture
    assert "**Updated:** 2026-08-25" in architecture
    _assert_documents_p2_rollout(_section(architecture))


def test_architecture_keeps_every_existing_section_in_order() -> None:
    architecture = ARCHITECTURE.read_text(encoding="utf-8")
    headings = _headings(architecture)

    remaining = iter(headings)
    for expected in ARCHITECTURE_HEADINGS_BEFORE_P2_08:
        assert expected in remaining, f"existing section missing or reordered: {expected}"
    start, _ = _section_span(architecture)
    p2_heading = architecture[start:].splitlines()[0]
    assert p2_heading in headings
    assert p2_heading not in ARCHITECTURE_HEADINGS_BEFORE_P2_08
