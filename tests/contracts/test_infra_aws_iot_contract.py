import json
import re
from functools import cache
from pathlib import Path
from typing import Any

from tests.unit.test_opentofu_infra import _parse_hcl_body, _resources, _unquote

ROOT = Path(__file__).resolve().parents[2]
VECTORS = ROOT / "testdata" / "infra"
TOFU_DIR = ROOT / "infra" / "opentofu"
IOT_TF = TOFU_DIR / "iot.tf"
PLACEHOLDERS = ("REGION", "ACCOUNT")


@cache
def _aws_iot() -> dict[str, Any]:
    return json.loads((VECTORS / "aws_iot.json").read_text(encoding="utf-8"))


def _blocks(name: str) -> list[Any]:
    return _parse_hcl_body((TOFU_DIR / name).read_text(encoding="utf-8"))[1]


def test_the_deployed_device_policy_is_the_proven_vector() -> None:
    deployed = (TOFU_DIR / "policies" / "device-policy.json").read_bytes()

    assert deployed == (VECTORS / "device_policy.json").read_bytes()


def test_the_module_substitutes_exactly_the_placeholders_the_proof_models() -> None:
    text = IOT_TF.read_text(encoding="utf-8")
    loaded = re.findall(
        r'replace\(\s*replace\(\s*file\("\$\{path\.module\}/policies/device-policy\.json"\)'
        r',\s*"([A-Z]+)",\s*[^,]+\),\s*"([A-Z]+)",',
        text,
    )
    assert len(loaded) == 1
    assert tuple(loaded[0]) == PLACEHOLDERS
    assert text.count("policies/device-policy.json") == 1
    assert "templatefile(" not in text
    policy = (VECTORS / "device_policy.json").read_text(encoding="utf-8")
    assert all(placeholder in policy for placeholder in PLACEHOLDERS)


def test_the_environment_name_is_validated_with_the_provider_identity_pattern() -> None:
    (environment,) = [
        block
        for block in _blocks("variables.tf")
        if block.kind == "variable" and block.labels == ("environment",)
    ]
    (validation,) = environment.nested("validation")
    pattern = _aws_iot()["environment_name_pattern"]

    assert validation.attrs["condition"] == f'can(regex("{pattern}", var.environment))'
    assert "error_message" in validation.attrs


def test_the_telemetry_rule_sql_is_the_core_rule() -> None:
    rule = _resources(_blocks("iot.tf"), "aws_iot_topic_rule")["telemetry"]

    assert _unquote(rule.attrs["sql"]) == _aws_iot()["telemetry_rule_sql"]


def test_the_presence_rule_sql_is_the_core_rule_for_the_environment() -> None:
    rule = _resources(_blocks("iot.tf"), "aws_iot_topic_rule")["presence"]
    expected = _aws_iot()["presence_rule_sql"]
    sql = _unquote(rule.attrs["sql"])

    assert sql.count("${var.environment}") == 1
    assert sql.replace("${var.environment}", expected["environment"]) == expected["sql"]
