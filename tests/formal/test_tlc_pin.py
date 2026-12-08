from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TLC_SCRIPT = ROOT / "scripts/dev/tlc.sh"
PINNED_JAR_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
PINNED_JAR_SHA256 = "28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"


def _assignment(name: str) -> str:
    text = TLC_SCRIPT.read_text(encoding="utf-8")
    values = re.findall(rf'^{name}="([^"]*)"$', text, flags=re.MULTILINE)
    assert len(values) == 1, name
    return str(values[0])


def test_tlc_runner_downloads_tla2tools_v1_8_0() -> None:
    assert _assignment("JAR_URL") == PINNED_JAR_URL


def test_tlc_runner_pins_the_tla2tools_sha256() -> None:
    assert _assignment("JAR_SHA256") == PINNED_JAR_SHA256
    assert 'sha256sum -c' in TLC_SCRIPT.read_text(encoding="utf-8")
