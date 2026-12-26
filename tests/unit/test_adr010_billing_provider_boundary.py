import json
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi import FastAPI
from pydantic import BaseModel, Field

from limnopulse_api.core.config import Settings
from limnopulse_api.main import create_app
from tests.support.package_imports import package_sources
from tests.unit.test_adr001_notification_provider_boundary import v2_document

PROVIDER = "stripe"
SOURCES = package_sources()
GUARDED = {
    "core_domain": SOURCES["limnopulse_core"] / "domain",
    "core_repositories": SOURCES["limnopulse_core"] / "repositories",
    "api_domain": SOURCES["limnopulse_api"] / "domain",
    "api_repositories": SOURCES["limnopulse_api"] / "repositories",
    "api_v2": SOURCES["limnopulse_api"] / "api" / "v2",
    "workers_domain": SOURCES["limnopulse_workers"] / "domain",
}


def _names_provider(text: str) -> bool:
    return PROVIDER in text.casefold()


def _files(directory: Path) -> Iterator[tuple[str, Path]]:
    for path in sorted(directory.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            yield path.relative_to(directory).as_posix(), path


def provider_leaks(directory: Path) -> list[str]:
    names = [name for name, _ in _files(directory) if _names_provider(name)]
    mentions = [
        f"{name}:{number}"
        for name, path in _files(directory)
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1)
        if _names_provider(line)
    ]
    return names + mentions


def provider_in_v2_contract(app: FastAPI) -> list[str]:
    return sorted(
        key for key, value in v2_document(app).items() if _names_provider(key + json.dumps(value))
    )


def _app() -> FastAPI:
    return create_app(Settings(_env_file=None, app_env="test", auth_mode="dev"))


@pytest.mark.parametrize("area", sorted(GUARDED))
def test_the_billing_provider_stays_out(area: str) -> None:
    assert list(_files(GUARDED[area]))
    assert provider_leaks(GUARDED[area]) == []


def test_the_v2_contract_never_names_the_billing_provider() -> None:
    assert provider_in_v2_contract(_app()) == []


def _copy(tmp_path: Path, area: str) -> Path:
    scratch = tmp_path / area
    shutil.copytree(GUARDED[area], scratch, ignore=shutil.ignore_patterns("__pycache__"))
    return scratch


@pytest.mark.parametrize("area", sorted(GUARDED))
def test_a_planted_mention_or_module_name_fails(tmp_path: Path, area: str) -> None:
    scratch = _copy(tmp_path, area)
    (scratch / "planted.py").write_text('CUSTOMER = "StripeCustomer"\n', encoding="utf-8")
    (scratch / "Stripe_client.py").write_text("", encoding="utf-8")

    assert provider_leaks(scratch) == ["Stripe_client.py", "planted.py:1"]


class _Leaking(BaseModel):
    customer: str = Field(description="Stripe customer")


class _Wrapper(BaseModel):
    nested: _Leaking


def test_a_planted_v2_route_or_nested_schema_fails() -> None:
    app = _app()
    app.add_api_route("/v2/stripe", lambda: None)
    app.add_api_route("/v2/planted", lambda: None, response_model=_Wrapper)

    assert provider_in_v2_contract(app) == ["#/components/schemas/_Leaking", "/v2/stripe"]
