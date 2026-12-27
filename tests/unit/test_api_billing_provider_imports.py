import shutil
from pathlib import Path

import pytest

from tests.support.package_imports import imported_modules, modules_in, package_sources

SOURCE = package_sources()["limnopulse_api"]
ADAPTER = "limnopulse_core.adapters.stripe_billing"
SDK = "stripe"
ALLOWED = {
    "limnopulse_api.adapters.stripe_composition",
    "limnopulse_api.api.v1.routers.health",
}


def provider_importers(source: Path) -> set[str]:
    return {
        module
        for module, path in modules_in(source).items()
        for target in imported_modules(module, path)
        if target == ADAPTER or target.startswith(f"{ADAPTER}.") or target.split(".")[0] == SDK
    }


def test_only_the_composition_and_the_readiness_import_the_provider_adapter() -> None:
    assert provider_importers(SOURCE) == ALLOWED


@pytest.mark.parametrize(
    "text",
    [
        "import stripe\n",
        "from limnopulse_core.adapters.stripe_billing import StripeBillingProvider\n",
        "from limnopulse_core.adapters import stripe_billing\n",
    ],
)
def test_a_planted_import_fails(text: str, tmp_path: Path) -> None:
    scratch = tmp_path / "limnopulse_api"
    shutil.copytree(SOURCE, scratch, ignore=shutil.ignore_patterns("__pycache__"))
    (scratch / "planted.py").write_text(text, encoding="utf-8")
    assert provider_importers(scratch) == {*ALLOWED, "limnopulse_api.planted"}
