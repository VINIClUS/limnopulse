from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
ROLES_PATH = ROOT / "ops/workers/roles.yaml"
OUTPUT_PATH = ROOT / "internal/workermonitor/roles.json"


def render(roles_path: Path = ROLES_PATH) -> bytes:
    table: dict[str, Any] = yaml.safe_load(roles_path.read_text(encoding="utf-8"))
    return (json.dumps(table, indent=2, sort_keys=True) + "\n").encode("ascii")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="roles_json")
    parser.add_argument("--write", action="store_true")
    arguments = parser.parse_args(argv)
    rendered = render()
    if arguments.write:
        OUTPUT_PATH.write_bytes(rendered)
        return 0
    if not OUTPUT_PATH.is_file() or OUTPUT_PATH.read_bytes() != rendered:
        print(
            f"{OUTPUT_PATH.relative_to(ROOT)} drifted from roles.yaml; rerun with --write"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
