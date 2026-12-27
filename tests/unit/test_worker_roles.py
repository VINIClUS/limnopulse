import copy
import re

import pytest

from limnopulse_workers import billing_liveness
from tests.support.worker_roles import (
    ADR_ROLES,
    EXIT_CODES,
    ROOT,
    load_roles,
    roles_by_name,
    validate_roles,
)

WORKERPROC = ROOT / "internal/workerproc"


@pytest.fixture
def table():
    return load_roles()


def problems_after(table, mutate) -> list[str]:
    mutated = copy.deepcopy(table)
    mutate(mutated)
    return validate_roles(mutated)


def test_roles_table_is_valid(table):
    assert validate_roles(table) == []


def test_every_adr_role_is_listed_once_in_adr_order(table):
    assert tuple(role["name"] for role in table["roles"]) == ADR_ROLES


def test_only_the_iot_rule_dlq_has_a_standalone_alarm(table):
    assert table["standalone_alarms"] == [
        {
            "name": "iot-rule-errors",
            "queue": "iot_rule_errors",
            "gate_variable": "telemetry_ingress",
        },
    ]


def test_the_relay_holds_the_provider_key_and_no_queue(table):
    relay = roles_by_name(table)["notification-relay"]

    assert relay["work"] == "outbox → notification provider"
    assert relay["credentials"] == [
        "aws-access-key-id",
        "aws-secret-access-key",
        "novu-secret-key",
    ]
    assert relay["queues"] == []


def test_the_delivery_sections_of_the_systemd_world_are_gone(table):
    for removed in ("paths", "bundle", "activation", "deploy", "shared_lifecycles"):
        assert removed not in table
    forbidden = {"units", "binary", "env_file", "watchdog_seconds", "compose_service"}
    forbidden |= {"compose_profile", "restart", "host_enable_env", "configuration_error"}
    for role in table["roles"]:
        assert not forbidden & set(role), role["name"]


def test_the_evaluator_and_relay_are_every_minute_cronjobs(table):
    roles = roles_by_name(table)
    for name in ("alert-evaluator", "notification-relay", "worker-monitor"):
        role = roles[name]
        assert role["lifecycle"] == "oneshot"
        assert role["schedule_seconds"] == 60
        assert role["workload"] == {
            "kind": "CronJob",
            "image": "go-workers",
            "command": [f"/usr/local/bin/{name}", *(["run"] if name == "alert-evaluator" else [])],
            "schedule": "* * * * *",
            "active_deadline_seconds": role["timeout_start_seconds"],
            "termination_grace_seconds": 30,
            "strategy": "RollingUpdate",
        }


@pytest.mark.parametrize(
    ("name", "module", "image", "grace", "stamp"),
    (
        ("telemetry-stream", "limnopulse_stream", "telemetry-stream", 60, "telemetry-stream"),
        (
            "aws-iot-provisioning",
            "limnopulse_workers.aws_iot_provisioning",
            "python-workers",
            90,
            "aws-iot-provisioning",
        ),
        ("billing-worker", "limnopulse_workers.billing", "python-workers", 90, "billing"),
    ),
)
def test_the_python_roles_are_recreate_deployments(table, name, module, image, grace, stamp):
    role = roles_by_name(table)[name]
    command = ["python", "-m", module]
    assert role["entrypoint"] == " ".join(command)
    assert role["workload"] == {
        "kind": "Deployment",
        "image": image,
        "command": command,
        "healthcheck": [*command, "healthcheck"],
        "termination_grace_seconds": grace,
        "strategy": "Recreate",
    }
    assert role["liveness_file"] == f"/tmp/limnopulse-{stamp}.liveness"
    assert role["unit_health"] == "none"


def test_the_billing_worker_consumes_only_its_queue_under_its_own_principal(table):
    role = roles_by_name(table)["billing-worker"]

    assert role["iam_principal"] == "billing_worker"
    assert role["enable_variable"] == "billing_worker_enabled"
    assert role["queues"] == [{"queue": "billing_events", "access": "consume"}]
    assert role["alarms"] == ["queue-age", "queue-depth", "queue-dlq"]


def test_the_billing_worker_stamps_the_liveness_file_of_its_role(table):
    role = roles_by_name(table)["billing-worker"]

    assert role["liveness_file"] == f"/tmp/{billing_liveness.LIVENESS_FILE_NAME}"


def test_the_cli_role_has_no_workload(table):
    assert "workload" not in roles_by_name(table)["limnopulse-admin"]


@pytest.mark.parametrize(
    ("role", "field"),
    (
        ("notification-relay", "iam_principal"),
        ("notification-relay", "credentials"),
        ("alert-evaluator", "workload"),
        ("worker-monitor", "enable_variable"),
        ("telemetry-stream", "unit_health_reason"),
        ("telemetry-stream", "liveness_file"),
        ("telemetry-stream", "workload"),
        ("limnopulse-admin", "rollback"),
    ),
)
def test_a_missing_field_is_rejected(table, role, field):
    def drop(mutated):
        del roles_by_name(mutated)[role][field]

    assert f"{role}: missing field {field}" in problems_after(table, drop)


@pytest.mark.parametrize(
    ("mutation", "expected"),
    (
        (
            lambda t: t["exit_codes"].update(configuration_error=2),
            "exit_codes must be exactly",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"].update(timeout_start_seconds=60),
            "alert-evaluator: a one-shot run must end before the next tick",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(
                active_deadline_seconds=40
            ),
            "alert-evaluator: active_deadline_seconds must equal timeout_start_seconds",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(
                schedule="*/5 * * * *"
            ),
            "alert-evaluator: workload schedule must be",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(kind="Deployment"),
            "alert-evaluator: a Deployment workload declares exactly",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(
                image="python-workers"
            ),
            "alert-evaluator: workload image must be go-workers",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(
                command=["/bin/alert-evaluator"]
            ),
            "alert-evaluator: workload command must be",
        ),
        (
            lambda t: roles_by_name(t)["aws-iot-provisioning"]["workload"].update(
                healthcheck=["true"]
            ),
            "aws-iot-provisioning: workload healthcheck must be",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["workload"].update(
                termination_grace_seconds=60
            ),
            "alert-evaluator: termination_grace_seconds must be 30",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-stream"]["workload"].update(
                strategy="RollingUpdate"
            ),
            "telemetry-stream: workload strategy must be Recreate",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-stream"]["workload"].update(
                termination_grace_seconds=90
            ),
            "telemetry-stream: termination_grace_seconds must be 60",
        ),
        (
            lambda t: roles_by_name(t)["worker-monitor"].update(
                iam_principal="alert_evaluator"
            ),
            "duplicate iam_principal: alert_evaluator",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-stream"].update(unit_health="kubernetes"),
            "telemetry-stream: a python role publishes no workload health",
        ),
        (
            lambda t: roles_by_name(t)["notification-relay"]["rollback"].update(floor=2),
            "notification-relay: rollback needs integers with 0 <= floor <= epoch >= 1",
        ),
        (
            lambda t: t.pop("standalone_alarms"),
            "missing top-level field: standalone_alarms",
        ),
        (
            lambda t: roles_by_name(t)["aws-iot-provisioning"].update(alarms=[]),
            "aws-iot-provisioning: consumer queue alarms missing",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"]["queues"].append(
                {"queue": "provisioning_commands", "access": "consume"}
            ),
            "queue provisioning_commands has more than one consumer role",
        ),
        (
            lambda t: t["unit_health"].update(treat_missing_data="notBreaching"),
            "unit_health alarms must treat missing data as breaching",
        ),
        (
            lambda t: t["unit_health"].update(published_when="unit_file_enabled"),
            "unit_health must publish only for enabled workloads",
        ),
        (
            lambda t: t["unit_health"].update(oneshot_stale_after_intervals=0),
            "unit_health oneshot_stale_after_intervals must be a positive integer",
        ),
        (
            lambda t: t["unit_health"].update(oneshot_success_exit_codes=[0, 2]),
            "unit_health counts only exit 0 as a successful one-shot run",
        ),
        (
            lambda t: t.update(go_unit_environment={}),
            "go_unit_environment must be exactly",
        ),
        (
            lambda t: t.update(deploy={}),
            "deploy no longer exists",
        ),
    ),
)
def test_contract_violations_are_rejected(table, mutation, expected):
    problems = problems_after(table, mutation)
    assert any(problem.startswith(expected) for problem in problems), problems


def test_go_exit_codes_match_the_table():
    source = (WORKERPROC / "exitcode.go").read_text(encoding="utf-8")
    constants = dict(re.findall(r"^\s+(Exit\w+)\s+= (\d+)$", source, flags=re.MULTILINE))
    assert {name: int(value) for name, value in constants.items()} == {
        "ExitSuccess": EXIT_CODES["success"],
        "ExitFailure": EXIT_CODES["runtime_failure"],
        "ExitPartial": EXIT_CODES["partial_run"],
        "ExitConfiguration": EXIT_CODES["configuration_error"],
    }


def test_go_reads_the_supervisor_marker_the_workloads_set(table):
    source = (WORKERPROC / "credentials.go").read_text(encoding="utf-8")
    name = re.search(r'^const SupervisorEnv = "(\w+)"$', source, flags=re.MULTILINE).group(1)
    assert table["go_unit_environment"][name] == "kubernetes"


def test_go_credential_names_cover_every_role_credential(table):
    source = (WORKERPROC / "credentials.go").read_text(encoding="utf-8")
    declared = set(re.findall(r'^\s+Credential\w+\s+= "([a-z0-9-]+)"$', source, flags=re.MULTILINE))
    used = {credential for role in table["roles"] for credential in role.get("credentials", [])}
    assert used == declared
