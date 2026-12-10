import copy
import re

import pytest

from tests.support.worker_roles import (
    ADR_ROLES,
    EXIT_CODES,
    OPENTOFU_DIR,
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


def test_the_ses_consumers_are_separate_workloads_principals_and_alarms(table):
    roles = roles_by_name(table)
    email, feedback = roles["email-worker"], roles["ses-feedback-worker"]
    assert email["iam_principal"] != feedback["iam_principal"]
    assert {queue["queue"] for queue in email["queues"]} == {"notification_jobs"}
    assert {queue["queue"] for queue in feedback["queues"]} == {"ses_events"}
    for role in (email, feedback):
        assert {"unit-health", "queue-age", "queue-depth", "queue-dlq"} <= set(role["alarms"])
    assert feedback["single_instance"] is True
    assert table["standalone_alarms"] == [
        {
            "name": "ses-events-routing-dlq",
            "queue": "ses_events_routing_dlq",
            "gate_variable": "email_delivery",
        },
        {
            "name": "iot-rule-errors",
            "queue": "iot_rule_errors",
            "gate_variable": "aws_iot",
        },
    ]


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
    ("name", "strategy"),
    (
        ("email-worker", "RollingUpdate"),
        ("ses-feedback-worker", "Recreate"),
        ("telegram-worker", "RollingUpdate"),
    ),
)
def test_the_go_consumers_are_deployments(table, name, strategy):
    assert roles_by_name(table)[name]["workload"] == {
        "kind": "Deployment",
        "image": "go-workers",
        "command": [f"/usr/local/bin/{name}"],
        "healthcheck": [f"/usr/local/bin/{name}", "healthcheck"],
        "termination_grace_seconds": 60,
        "strategy": strategy,
    }


@pytest.mark.parametrize(
    ("name", "module"),
    (
        ("telemetry-ingest", "telemetry_ingest"),
        ("aws-iot-provisioning", "aws_iot_provisioning"),
    ),
)
def test_the_python_roles_are_recreate_deployments(table, name, module):
    role = roles_by_name(table)[name]
    command = ["python", "-m", f"limnopulse_workers.{module}"]
    assert role["entrypoint"] == " ".join(command)
    assert role["workload"] == {
        "kind": "Deployment",
        "image": "python-workers",
        "command": command,
        "healthcheck": [*command, "healthcheck"],
        "termination_grace_seconds": 90,
        "strategy": "Recreate",
    }
    assert role["liveness_file"] == f"/tmp/limnopulse-{name}.liveness"
    assert role["unit_health"] == "none"


def test_the_cli_role_has_no_workload(table):
    assert "workload" not in roles_by_name(table)["limnopulse-admin"]


@pytest.mark.parametrize(
    ("role", "field"),
    (
        ("email-worker", "iam_principal"),
        ("email-worker", "credentials"),
        ("email-worker", "workload"),
        ("alert-evaluator", "workload"),
        ("worker-monitor", "enable_variable"),
        ("telemetry-ingest", "unit_health_reason"),
        ("telemetry-ingest", "liveness_file"),
        ("telemetry-ingest", "workload"),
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
            lambda t: roles_by_name(t)["email-worker"].update(timeout_stop_seconds=60),
            "email-worker: the drain must end before the termination grace period",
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
            lambda t: roles_by_name(t)["email-worker"]["workload"].update(image="python-workers"),
            "email-worker: workload image must be go-workers",
        ),
        (
            lambda t: roles_by_name(t)["email-worker"]["workload"].update(
                command=["/bin/email-worker"]
            ),
            "email-worker: workload command must be",
        ),
        (
            lambda t: roles_by_name(t)["email-worker"]["workload"].update(healthcheck=["true"]),
            "email-worker: workload healthcheck must be",
        ),
        (
            lambda t: roles_by_name(t)["email-worker"]["workload"].update(
                termination_grace_seconds=30
            ),
            "email-worker: termination_grace_seconds must be 60",
        ),
        (
            lambda t: roles_by_name(t)["ses-feedback-worker"]["workload"].update(
                strategy="RollingUpdate"
            ),
            "ses-feedback-worker: workload strategy must be Recreate",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"]["workload"].update(
                strategy="RollingUpdate"
            ),
            "telemetry-ingest: workload strategy must be Recreate",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"]["workload"].update(
                termination_grace_seconds=60
            ),
            "telemetry-ingest: termination_grace_seconds must be 90",
        ),
        (
            lambda t: roles_by_name(t)["telegram-worker"].update(iam_principal="email_worker"),
            "duplicate iam_principal: email_worker",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(unit_health="kubernetes"),
            "telemetry-ingest: a python role publishes no workload health",
        ),
        (
            lambda t: roles_by_name(t)["ses-feedback-worker"].update(single_instance=False),
            "ses-feedback-worker runs as a single instance",
        ),
        (
            lambda t: roles_by_name(t)["ses-feedback-worker"]["rollback"].update(floor=2),
            "ses-feedback-worker: rollback needs integers with 0 <= floor <= epoch >= 1",
        ),
        (
            lambda t: t.update(standalone_alarms=[]),
            "the SES routing DLQ needs its own standalone alarm",
        ),
        (
            lambda t: t["standalone_alarms"][0].update(gate_variable="telegram_delivery"),
            "the SES routing DLQ needs its own standalone alarm",
        ),
        (
            lambda t: t["standalone_alarms"][0].update(queue="ses_events_dlq"),
            "the SES routing DLQ needs its own standalone alarm",
        ),
        (
            lambda t: roles_by_name(t)["ses-feedback-worker"]["queues"].append(
                {"queue": "ses_events_routing_dlq", "access": "consume"}
            ),
            "ses-feedback-worker: no role reads the SES routing DLQ",
        ),
        (
            lambda t: roles_by_name(t)["ses-feedback-worker"]["queues"].append(
                {"queue": "notification_jobs", "access": "consume"}
            ),
            "queue notification_jobs has more than one consumer role",
        ),
        (
            lambda t: roles_by_name(t)["email-worker"]["queues"][0].update(queue="email_jobs"),
            "email-worker: queue email_jobs is not an OpenTofu SQS queue",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(enable_variable="ingest_on"),
            "telemetry-ingest: enable_variable ingest_on is not an OpenTofu variable",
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


def _opentofu_without(tmp_path, variable: str):
    """A copy of the OpenTofu module with one variable block removed."""
    directory = tmp_path / "opentofu"
    directory.mkdir()
    removed = 0
    block = re.compile(
        rf'^variable "{re.escape(variable)}" \{{\n.*?^\}}\n', re.MULTILINE | re.DOTALL
    )
    for path in sorted(OPENTOFU_DIR.glob("*.tf")):
        text, count = block.subn("", path.read_text(encoding="utf-8"))
        removed += count
        (directory / path.name).write_text(text, encoding="utf-8")
    assert removed == 1, variable
    return directory


@pytest.mark.parametrize(
    "role",
    [role["name"] for role in load_roles()["roles"] if "enable_variable" in role],
)
def test_an_enable_variable_missing_from_opentofu_is_rejected(table, tmp_path, role):
    variable = roles_by_name(table)[role]["enable_variable"]
    gated_alarms = [
        f"{alarm['name']}: gate_variable {variable} is not an OpenTofu variable"
        for alarm in table["standalone_alarms"]
        if alarm["gate_variable"] == variable
    ]

    assert validate_roles(table, _opentofu_without(tmp_path, variable)) == [
        f"{role}: enable_variable {variable} is not an OpenTofu variable",
        *gated_alarms,
    ]
