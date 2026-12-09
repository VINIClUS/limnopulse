from __future__ import annotations

import json
import re
from typing import Any

from scripts.workers import roles_json
from tests.support.worker_roles import ROOT, load_roles

GO_TABLE = ROOT / "internal/workermonitor/roles.json"
GO_TABLE_SOURCE = ROOT / "internal/workermonitor/table.go"
GO_STRUCT = re.compile(r"^type (\w+) struct \{\n(.*?)^\}", re.MULTILINE | re.DOTALL)
GO_FIELD = re.compile(r"^\t(\w+)\s+[^\s`]+(?:\s+`([^`]*)`)?", re.MULTILINE)
GO_JSON_KEY = re.compile(r'json:"([^",]*)')


def go_json_keys(source: str) -> dict[str, set[str]]:
    keys: dict[str, set[str]] = {}
    for struct, body in GO_STRUCT.findall(source):
        keys[struct] = set()
        for field, tag in GO_FIELD.findall(body):
            match = GO_JSON_KEY.search(tag)
            keys[struct].add(match.group(1) if match and match.group(1) else field)
    return keys


def test_go_json_keys_reads_options_any_case_and_untagged_fields() -> None:
    source = (
        "type Sample struct {\n"
        '\tA int `json:"extra,omitempty"`\n'
        '\tB int `json:"Extra2"`\n'
        '\tC int `yaml:"c" json:"plain"`\n'
        '\tD int `json:",string"`\n'
        "\tE int\n"
        "}\n"
    )
    assert go_json_keys(source) == {"Sample": {"extra", "Extra2", "plain", "D", "E"}}


def test_embedded_role_table_is_the_rendering_of_roles_yaml() -> None:
    assert GO_TABLE.read_bytes() == roles_json.render()
    assert json.loads(GO_TABLE.read_text(encoding="utf-8")) == load_roles()


def test_drift_check_fails_when_the_embedded_table_is_stale(
    tmp_path: Any, monkeypatch: Any, capsys: Any
) -> None:
    stale = tmp_path / "roles.json"
    stale.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(roles_json, "OUTPUT_PATH", stale)
    monkeypatch.setattr(roles_json, "ROOT", tmp_path)
    assert roles_json.main([]) == 1
    assert "drifted" in capsys.readouterr().out
    assert roles_json.main(["--write"]) == 0
    assert roles_json.main([]) == 0


def test_every_key_the_go_table_decodes_exists_in_roles_yaml() -> None:
    keys = go_json_keys(GO_TABLE_SOURCE.read_text(encoding="utf-8"))
    table = load_roles()
    assert keys["Table"] <= set(table)
    assert keys["UnitHealth"] <= set(table["unit_health"])
    monitored = [role for role in table["roles"] if role["unit_health"] == "kubernetes"]
    assert monitored
    for role in monitored:
        assert keys["Role"] - {"workload", "schedule_seconds"} <= set(role), role["name"]
        assert "workload" in role
        assert keys["Workload"] <= set(role["workload"]), role["name"]


def test_monitored_roles_are_exactly_the_go_workloads() -> None:
    roles = {role["name"]: role for role in load_roles()["roles"]}
    monitored = {name for name, role in roles.items() if role["unit_health"] == "kubernetes"}
    assert monitored == {
        name
        for name, role in roles.items()
        if role["lifecycle"] in {"oneshot", "continuous"}
    }
    for name in monitored:
        kind = "CronJob" if roles[name]["lifecycle"] == "oneshot" else "Deployment"
        assert roles[name]["workload"]["kind"] == kind, name
