from __future__ import annotations

import re
from collections import Counter
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
ROLES_PATH = ROOT / "ops/workers/roles.yaml"
OPENTOFU_DIR = ROOT / "infra/opentofu"

ADR_ROLES = (
    "alert-evaluator",
    "notification-relay",
    "email-worker",
    "ses-feedback-worker",
    "telegram-worker",
    "worker-monitor",
    "limnopulse-admin",
    "telemetry-ingest",
    "aws-iot-provisioning",
)
EXIT_CODES = {
    "success": 0,
    "runtime_failure": 1,
    "partial_run": 2,
    "configuration_error": 78,
}
GO_UNIT_ENVIRONMENT = {"GOTRACEBACK": "crash", "LIMNOPULSE_SUPERVISOR": "kubernetes"}
SES_CONSUMERS = frozenset({"email-worker", "ses-feedback-worker"})
SES_ROUTING_ALARM = {
    "name": "ses-events-routing-dlq",
    "queue": "ses_events_routing_dlq",
    "gate_variable": "email_delivery",
}
AWS_CREDENTIALS = ("aws-access-key-id", "aws-secret-access-key")
LIFECYCLES = {"continuous", "oneshot", "cli", "python"}
GO_LIFECYCLES = {"continuous", "oneshot", "cli"}
GO_IMAGE = "go-workers"
PYTHON_IMAGE = "python-workers"
COMMON_FIELDS = (
    "name",
    "entrypoint",
    "lifecycle",
    "work",
    "iam_principal",
    "unit_health",
    "queues",
    "alarms",
)
LIFECYCLE_FIELDS = {
    "oneshot": (
        "schedule_seconds",
        "timeout_start_seconds",
        "workload",
        "credentials",
        "enable_variable",
        "rollback",
    ),
    "continuous": (
        "single_instance",
        "stall_after_seconds",
        "timeout_stop_seconds",
        "workload",
        "credentials",
        "enable_variable",
        "rollback",
    ),
    "cli": ("unit_health_reason", "rollback"),
    "python": (
        "workload",
        "liveness_file",
        "enable_variable",
        "unit_health_reason",
    ),
}
WORKLOAD_FIELDS = {
    "CronJob": {
        "kind",
        "image",
        "command",
        "schedule",
        "active_deadline_seconds",
        "termination_grace_seconds",
        "strategy",
    },
    "Deployment": {
        "kind",
        "image",
        "command",
        "healthcheck",
        "termination_grace_seconds",
        "strategy",
    },
}
CRONJOB_SCHEDULE = "* * * * *"
CRONJOB_GRACE_SECONDS = 30
GO_DEPLOYMENT_GRACE_SECONDS = 60
PYTHON_DEPLOYMENT_GRACE_SECONDS = 90
GO_COMMAND_ARGUMENTS = {"alert-evaluator": ["run"]}
STRATEGIES = {"Recreate", "RollingUpdate"}
WORKLOAD_HEALTH_ROLES = ("oneshot", "continuous")
QUEUE_ALARMS = ("queue-age", "queue-depth", "queue-dlq")
SNAKE = re.compile(r"^[a-z][a-z0-9_]*$")
KEBAB = re.compile(r"^[a-z][a-z0-9-]*$")


def load_roles(path: Path = ROLES_PATH) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def snake(name: str) -> str:
    return name.replace("-", "_")


def roles_by_name(table: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {role["name"]: role for role in table["roles"]}


def opentofu_names(directory: Path = OPENTOFU_DIR) -> tuple[set[str], set[str]]:
    source = "\n".join(path.read_text(encoding="utf-8") for path in directory.glob("*.tf"))
    queues = set(re.findall(r'^resource "aws_sqs_queue" "(\w+)"', source, flags=re.MULTILINE))
    variables = set(re.findall(r'^variable "(\w+)"', source, flags=re.MULTILINE))
    return queues, variables


def validate_roles(table: dict[str, Any], opentofu_dir: Path = OPENTOFU_DIR) -> list[str]:
    problems: list[str] = []
    problems += _validate_top_level(table)
    if not isinstance(table.get("roles"), list):
        return problems + ["roles must be a list"]
    names = [role.get("name") for role in table["roles"]]
    if tuple(names) != ADR_ROLES:
        problems.append(f"roles must be exactly the ADR-020 roles in order: {names}")
    for role in table["roles"]:
        problems += _validate_role(role)
    problems += _validate_uniqueness(table["roles"])
    problems += _validate_queues(table, opentofu_dir)
    return problems


def _validate_top_level(table: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    if table.get("schema_version") != 1:
        problems.append("schema_version must be 1")
    if table.get("exit_codes") != EXIT_CODES:
        problems.append(f"exit_codes must be exactly {EXIT_CODES}")
    for key in ("unit_health", "standalone_alarms"):
        if key not in table:
            problems.append(f"missing top-level field: {key}")
    health = table.get("unit_health", {})
    if (health.get("namespace"), health.get("metric"), health.get("dimension")) != (
        "Limnopulse/Workers",
        "UnitHealthy",
        "Role",
    ):
        problems.append("unit_health must publish Limnopulse/Workers UnitHealthy by Role")
    if health.get("published_when") != "workload_enabled":
        problems.append("unit_health must publish only for enabled workloads")
    if health.get("treat_missing_data") != "breaching":
        problems.append("unit_health alarms must treat missing data as breaching")
    stale = health.get("oneshot_stale_after_intervals")
    if type(stale) is not int or stale < 1:
        problems.append("unit_health oneshot_stale_after_intervals must be a positive integer")
    if health.get("oneshot_success_exit_codes") != [EXIT_CODES["success"]]:
        problems.append("unit_health counts only exit 0 as a successful one-shot run")
    if table.get("go_unit_environment") != GO_UNIT_ENVIRONMENT:
        problems.append(f"go_unit_environment must be exactly {GO_UNIT_ENVIRONMENT}")
    for removed in ("paths", "bundle", "activation", "deploy", "shared_lifecycles"):
        if removed in table:
            problems.append(f"{removed} no longer exists: delivery is Kubernetes only")
    alarms = table.get("standalone_alarms", [])
    if SES_ROUTING_ALARM not in alarms:
        problems.append(f"the SES routing DLQ needs its own standalone alarm: {SES_ROUTING_ALARM}")
    return problems


def _validate_role(role: dict[str, Any]) -> list[str]:
    name = role.get("name", "<unnamed>")
    problems = [f"{name}: missing field {field}" for field in COMMON_FIELDS if field not in role]
    lifecycle = role.get("lifecycle")
    if lifecycle not in LIFECYCLES:
        return problems + [f"{name}: unknown lifecycle {lifecycle!r}"]
    problems += [
        f"{name}: missing field {field}"
        for field in LIFECYCLE_FIELDS[lifecycle]
        if field not in role
    ]
    if problems:
        return problems
    if not KEBAB.match(name):
        problems.append(f"{name}: role names are kebab-case")
    if not SNAKE.match(role["iam_principal"]):
        problems.append(f"{name}: iam_principal must be an OpenTofu identifier")
    for queue in role["queues"]:
        if not SNAKE.match(str(queue.get("queue"))) or queue.get("access") not in {
            "consume",
            "produce",
        }:
            problems.append(f"{name}: invalid queue entry {queue}")
    if lifecycle in GO_LIFECYCLES:
        problems += _validate_go_role(name, role)
    if lifecycle in WORKLOAD_HEALTH_ROLES:
        problems += _validate_workload_health_role(name, role)
    else:
        if role["unit_health"] != "none":
            problems.append(f"{name}: a {lifecycle} role publishes no workload health")
        if not str(role.get("unit_health_reason") or "").strip():
            problems.append(f"{name}: unit_health none needs a reason")
        if "unit-health" in role["alarms"]:
            problems.append(f"{name}: a role without workload health has no unit-health alarm")
    if "workload" in role:
        problems += _validate_workload(name, role)
    if lifecycle == "oneshot":
        if role["schedule_seconds"] != 60:
            problems.append(f"{name}: one-shot roles run every 60 s")
        if not 0 < role["timeout_start_seconds"] < role["schedule_seconds"]:
            problems.append(f"{name}: a one-shot run must end before the next tick")
    if lifecycle == "continuous":
        if not 0 < role["stall_after_seconds"]:
            problems.append(f"{name}: stall_after_seconds must be positive")
        if role["timeout_stop_seconds"] <= 0:
            problems.append(f"{name}: timeout_stop_seconds must be positive")
        if not isinstance(role["single_instance"], bool):
            problems.append(f"{name}: single_instance must be a boolean")
        if not any(queue["access"] == "consume" for queue in role["queues"]):
            problems.append(f"{name}: a continuous worker consumes a queue")
    if lifecycle in {"continuous", "python"}:
        missing = [alarm for alarm in QUEUE_ALARMS if alarm not in role["alarms"]]
        if missing:
            problems.append(f"{name}: consumer queue alarms missing: {missing}")
    if lifecycle == "python":
        if not str(role["liveness_file"]).startswith("/tmp/"):
            problems.append(f"{name}: liveness_file lives under the container's /tmp")
    if name == "ses-feedback-worker" and role.get("single_instance") is not True:
        problems.append("ses-feedback-worker runs as a single instance")
    return problems


def _validate_go_role(name: str, role: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    if role["entrypoint"] != f"cmd/{name}":
        problems.append(f"{name}: entrypoint must be cmd/{name}")
    rollback = role["rollback"]
    epoch, floor = rollback.get("epoch"), rollback.get("floor")
    if not (type(epoch) is int and type(floor) is int and epoch >= 1 and 0 <= floor <= epoch):
        problems.append(f"{name}: rollback needs integers with 0 <= floor <= epoch >= 1")
    return problems


def _validate_workload_health_role(name: str, role: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    credentials = role["credentials"]
    if len(set(credentials)) != len(credentials) or not all(
        KEBAB.match(credential) for credential in credentials
    ):
        problems.append(f"{name}: credential names must be unique kebab-case")
    if not set(AWS_CREDENTIALS) <= set(credentials):
        problems.append(f"{name}: a workload receives its AWS keys as credential files")
    if role["enable_variable"] != f"{snake(name)}_enabled":
        problems.append(f"{name}: enable_variable must be {snake(name)}_enabled")
    if role["unit_health"] != "kubernetes":
        problems.append(f"{name}: a workload role publishes kubernetes unit health")
    if "unit-health" not in role["alarms"]:
        problems.append(f"{name}: a workload role has a unit-health alarm")
    return problems


def _validate_workload(name: str, role: dict[str, Any]) -> list[str]:
    workload = role["workload"]
    lifecycle = role["lifecycle"]
    kind = workload.get("kind")
    if kind not in WORKLOAD_FIELDS:
        return [f"{name}: workload kind must be CronJob or Deployment"]
    problems: list[str] = []
    if set(workload) != WORKLOAD_FIELDS[kind]:
        problems.append(
            f"{name}: a {kind} workload declares exactly {sorted(WORKLOAD_FIELDS[kind])}"
        )
        return problems
    expected_kind = "CronJob" if lifecycle == "oneshot" else "Deployment"
    if kind != expected_kind:
        problems.append(f"{name}: a {lifecycle} role runs as a {expected_kind}")
    expected_image = PYTHON_IMAGE if lifecycle == "python" else GO_IMAGE
    if workload["image"] != expected_image:
        problems.append(f"{name}: workload image must be {expected_image}")
    command = workload["command"]
    if lifecycle == "python":
        module = role["entrypoint"].removeprefix("python -m ")
        expected_command = ["python", "-m", module]
    else:
        expected_command = [f"/usr/local/bin/{name}", *GO_COMMAND_ARGUMENTS.get(name, [])]
    if command != expected_command:
        problems.append(f"{name}: workload command must be {expected_command}")
    if kind == "Deployment" and workload["healthcheck"] != [*expected_command, "healthcheck"]:
        problems.append(
            f"{name}: workload healthcheck must be {[*expected_command, 'healthcheck']}"
        )
    if kind == "CronJob":
        if workload["schedule"] != CRONJOB_SCHEDULE:
            problems.append(f"{name}: workload schedule must be {CRONJOB_SCHEDULE!r}")
        if workload["active_deadline_seconds"] != role["timeout_start_seconds"]:
            problems.append(f"{name}: active_deadline_seconds must equal timeout_start_seconds")
    expected_grace = {
        "oneshot": CRONJOB_GRACE_SECONDS,
        "continuous": GO_DEPLOYMENT_GRACE_SECONDS,
        "python": PYTHON_DEPLOYMENT_GRACE_SECONDS,
    }[lifecycle]
    if workload["termination_grace_seconds"] != expected_grace:
        problems.append(f"{name}: termination_grace_seconds must be {expected_grace}")
    if workload["strategy"] not in STRATEGIES:
        problems.append(f"{name}: workload strategy must be Recreate or RollingUpdate")
    elif kind == "Deployment":
        single = lifecycle == "python" or role.get("single_instance") is True
        expected_strategy = "Recreate" if single else "RollingUpdate"
        if workload["strategy"] != expected_strategy:
            problems.append(f"{name}: workload strategy must be {expected_strategy}")
    if lifecycle == "continuous" and not (
        role["timeout_stop_seconds"] < workload["termination_grace_seconds"]
    ):
        problems.append(f"{name}: the drain must end before the termination grace period")
    return problems


def _validate_uniqueness(roles: list[dict[str, Any]]) -> list[str]:
    problems: list[str] = []
    for field in ("name", "iam_principal"):
        counts = Counter(role.get(field) for role in roles)
        problems += [f"duplicate {field}: {value}" for value, count in counts.items() if count > 1]
    return problems


def _validate_queues(table: dict[str, Any], opentofu_dir: Path) -> list[str]:
    problems: list[str] = []
    queues, variables = opentofu_names(opentofu_dir)
    consumers: dict[str, set[str]] = {}
    for role in table["roles"]:
        name = role.get("name")
        for queue in role.get("queues", []):
            if queue.get("queue") not in queues:
                problems.append(f"{name}: queue {queue.get('queue')} is not an OpenTofu SQS queue")
            if queue.get("queue") == SES_ROUTING_ALARM["queue"]:
                problems.append(f"{name}: no role reads the SES routing DLQ")
            if queue.get("access") == "consume":
                consumers.setdefault(queue.get("queue"), set()).add(name)
        if "enable_variable" in role and role["enable_variable"] not in variables:
            problems.append(
                f"{name}: enable_variable {role.get('enable_variable')} is not an OpenTofu variable"
            )
    for queue, members in consumers.items():
        if len(members) > 1:
            problems.append(f"queue {queue} has more than one consumer role: {sorted(members)}")
    for alarm in table.get("standalone_alarms", []):
        if alarm.get("queue") not in queues:
            problems.append(
                f"{alarm.get('name')}: queue {alarm.get('queue')} is not an OpenTofu SQS queue"
            )
        if alarm.get("gate_variable") not in variables:
            problems.append(
                f"{alarm.get('name')}: gate_variable {alarm.get('gate_variable')} "
                "is not an OpenTofu variable"
            )
    return problems
