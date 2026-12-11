import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MOVED_PREFIXES = ("infra/", "ops/vps/", "ops/lab/")
MODULE_SUFFIXES = (".tf", ".tf.json", ".tfvars", ".hcl")


def _misplaced(root: Path) -> list[str]:
    tracked = subprocess.run(
        ["git", "-C", str(root), "ls-files"], check=True, capture_output=True, text=True
    ).stdout.splitlines()
    return sorted(
        path
        for path in tracked
        if path.startswith(MOVED_PREFIXES) or path.endswith(MODULE_SUFFIXES)
    )


def test_infrastructure_source_lives_in_limnopulse_infra() -> None:
    assert _misplaced(ROOT) == []


def test_a_planted_module_or_host_unit_is_reported(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    for name in (
        "infra/opentofu/main.tf",
        "deploy/extra.tf",
        "deploy/backend.hcl",
        "ops/lab/deploy",
        "ops/vps/pilot-sim/pilot_sim.py",
        "ops/workers/roles.yaml",
        "compose/elasticmq/elasticmq.conf",
    ):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(tmp_path), "add", "."], check=True)

    assert _misplaced(tmp_path) == [
        "deploy/backend.hcl",
        "deploy/extra.tf",
        "infra/opentofu/main.tf",
        "ops/lab/deploy",
        "ops/vps/pilot-sim/pilot_sim.py",
    ]
