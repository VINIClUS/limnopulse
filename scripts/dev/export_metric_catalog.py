import argparse
import json
from pathlib import Path

from limnopulse_core.domain.metric_catalog import metric_catalog, metric_presentation_pt_br
from limnopulse_core.domain.telemetry_v2 import METRIC_CATALOG_VERSION

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = REPOSITORY_ROOT / "testdata/metric_catalog.json"


def _metric_entry(metric_key: str) -> dict[str, str]:
    presentation = metric_presentation_pt_br(metric_key)
    if presentation is None:
        raise ValueError(f"metric {metric_key} has no pt-BR presentation")
    return {
        "metric_key": metric_key,
        "label_pt_br": presentation.label_pt_br,
        "display_unit": presentation.display_unit,
    }


def render() -> str:
    document = {
        "catalog_version": METRIC_CATALOG_VERSION,
        "metrics": [
            _metric_entry(definition.metric_key)
            for definition in metric_catalog(METRIC_CATALOG_VERSION)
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
