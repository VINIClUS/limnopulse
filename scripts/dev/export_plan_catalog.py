import argparse
import json
from pathlib import Path

from limnopulse_core.domain.plans import LAUNCH_CATALOG, catalog_digest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/plan_catalog.json"


def render() -> str:
    document = {
        "catalog_digest": catalog_digest(LAUNCH_CATALOG),
        "plan_versions": [
            {
                "plan_version_id": plan.plan_version_id,
                "digest": plan.digest,
                **plan.model_dump(mode="json"),
            }
            for plan in LAUNCH_CATALOG
        ],
    }
    return json.dumps(document, ensure_ascii=False, indent=2) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    rendered = render()
    if args.check:
        return int(not OUTPUT_PATH.exists() or OUTPUT_PATH.read_text(encoding="utf-8") != rendered)
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(rendered, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
