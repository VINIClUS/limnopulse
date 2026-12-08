"""ADR-020 S0: `ops/workers/roles.yaml` is the normative worker role table."""

from __future__ import annotations

import copy
import re

import pytest

from tests.support.worker_roles import (
    ADR_ROLES,
    EXIT_CODES,
    FORCED_COMMAND,
    OPENTOFU_DIR,
    ROOT,
    compose_services,
    load_credential_lines,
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


def test_no_shared_lifecycle_exists_today(table):
    assert table["shared_lifecycles"] == []


def test_the_ses_consumers_are_separate_processes_principals_and_alarms(table):
    roles = roles_by_name(table)
    email, feedback = roles["email-worker"], roles["ses-feedback-worker"]
    assert email["units"]["service"] != feedback["units"]["service"]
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


def test_each_unit_loads_credentials_from_its_own_directory(table):
    roles = roles_by_name(table)
    assert load_credential_lines(table, roles["email-worker"]) == [
        "aws-access-key-id:/etc/limnopulse/workers/credentials/email-worker/aws-access-key-id",
        "aws-secret-access-key:/etc/limnopulse/workers/credentials/email-worker/aws-secret-access-key",
    ]
    sources = [
        line.split(":", 1)[1]
        for role in table["roles"]
        if "credentials" in role
        for line in load_credential_lines(table, role)
    ]
    assert len(sources) == len(set(sources))


def test_the_forced_command_accepts_only_a_full_tag_and_bundle_digest():
    forced = re.compile(FORCED_COMMAND)
    assert forced.match(f"main-{'a' * 40} {'0' * 64}")
    for refused in (
        f"main-{'a' * 7}",
        f"main-{'a' * 40}",
        f"main-{'a' * 40} {'0' * 63}",
        f"main-{'A' * 40} {'0' * 64}",
        f"main-{'a' * 40} {'0' * 64}; true",
    ):
        assert not forced.match(refused), refused


def test_the_evaluator_and_relay_are_timer_driven_one_shots(table):
    roles = roles_by_name(table)
    for name in ("alert-evaluator", "notification-relay"):
        role = roles[name]
        assert role["lifecycle"] == "oneshot"
        assert role["units"]["timer"] == f"limnopulse-{name}.timer"
        assert role["schedule_seconds"] == 60


def test_the_deploy_starts_the_ingest_profile(table):
    ingest = roles_by_name(table)["telemetry-ingest"]
    assert ingest["compose_profile"] in table["deploy"]["compose_profiles"]


def test_the_deploy_starts_the_ingress_profile_behind_its_own_host_switch(table):
    assert table["deploy"]["profiled_services"] == [
        {
            "compose_service": "ingress",
            "compose_profile": "ingress",
            "host_enable_env": "INGRESS_ENABLED",
        }
    ]
    assert "ingress" in table["deploy"]["compose_profiles"]
    service = compose_services()["ingress"]
    assert service["profiles"] == ["ingress"]
    assert service["environment"]["INGRESS_ENABLED"] == "${INGRESS_ENABLED:-false}"


def test_the_ingest_worker_has_a_host_switch_in_its_compose_environment(table):
    ingest = roles_by_name(table)["telemetry-ingest"]
    assert ingest["host_enable_env"] == "TELEMETRY_INGEST_WORKER_ENABLED"
    assert ingest["host_enable_env"] != ingest["enable_variable"]
    service = compose_services()[ingest["compose_service"]]
    assert service["environment"][ingest["host_enable_env"]] == (
        "${TELEMETRY_INGEST_WORKER_ENABLED:-false}"
    )


def test_the_ingest_worker_runs_the_python_workers_image_and_module(table):
    ingest = roles_by_name(table)["telemetry-ingest"]
    assert ingest["image"] == "ghcr.io/viniclus/limnopulse/python-workers"
    assert ingest["image"] != table["bundle"]["oci_repository"]
    assert ingest["entrypoint"] == "python -m limnopulse_workers.telemetry_ingest"
    service = compose_services()[ingest["compose_service"]]
    assert service["image"] == f"{ingest['image']}:${{IMAGE_TAG}}"


def test_the_ingest_worker_parks_on_configuration_errors(table):
    ingest = roles_by_name(table)["telemetry-ingest"]
    assert ingest["restart"] == "unless-stopped"
    assert ingest["configuration_error"] == "park"
    assert ingest["healthcheck"] == f"{ingest['entrypoint']} healthcheck"


def test_the_provisioning_worker_is_a_profiled_compose_role_behind_its_host_switch(table):
    worker = roles_by_name(table)["aws-iot-provisioning"]
    assert worker["lifecycle"] == "compose"
    assert worker["image"] == "ghcr.io/viniclus/limnopulse/python-workers"
    assert worker["entrypoint"] == "python -m limnopulse_workers.aws_iot_provisioning"
    assert worker["compose_profile"] == "aws-iot"
    assert worker["compose_profile"] in table["deploy"]["compose_profiles"]
    assert worker["host_enable_env"] == "AWS_IOT_PROVISIONING_WORKER_ENABLED"
    assert worker["liveness_file"] == "/tmp/limnopulse-aws-iot-provisioning.liveness"
    assert worker["healthcheck"] == f"{worker['entrypoint']} healthcheck"
    assert worker["restart"] == "unless-stopped"
    assert worker["configuration_error"] == "park"
    assert worker["unit_health"] == "none"
    assert worker["alarms"] == ["queue-age", "queue-depth", "queue-dlq"]
    service = compose_services()[worker["compose_service"]]
    assert service["profiles"] == ["aws-iot"]
    assert service["image"] == f"{worker['image']}:${{IMAGE_TAG}}"
    assert service["environment"]["AWS_IOT_PROVISIONING_WORKER_ENABLED"] == (
        "${AWS_IOT_PROVISIONING_WORKER_ENABLED:-false}"
    )


@pytest.mark.parametrize(
    ("role", "field"),
    (
        ("email-worker", "iam_principal"),
        ("email-worker", "credentials"),
        ("alert-evaluator", "units"),
        ("worker-monitor", "enable_variable"),
        ("telemetry-ingest", "unit_health_reason"),
        ("telemetry-ingest", "liveness_file"),
        ("telemetry-ingest", "host_enable_env"),
        ("telemetry-ingest", "image"),
        ("limnopulse-admin", "rollback"),
    ),
)
def test_a_missing_field_is_rejected(table, role, field):
    def drop(mutated):
        del roles_by_name(mutated)[role][field]

    assert f"{role}: missing field {field}" in problems_after(table, drop)


def test_an_undeclared_shared_lifecycle_is_rejected(table):
    def share(mutated):
        roles = roles_by_name(mutated)
        roles["ses-feedback-worker"]["units"]["service"] = roles["email-worker"]["units"][
            "service"
        ]

    problems = problems_after(table, share)
    assert any(problem.startswith("undeclared shared lifecycle") for problem in problems)


def share_email_and_telegram(mutated, justification: str) -> None:
    roles = roles_by_name(mutated)
    roles["telegram-worker"]["units"]["service"] = roles["email-worker"]["units"]["service"]
    mutated["shared_lifecycles"] = [
        {"roles": ["email-worker", "telegram-worker"], "justification": justification}
    ]


def test_a_declared_shared_lifecycle_needs_a_justification(table):
    problems = problems_after(table, lambda t: share_email_and_telegram(t, " "))
    assert "shared lifecycle ['email-worker', 'telegram-worker'] has no justification" in (
        problems
    )
    assert not any(problem.startswith("undeclared shared lifecycle") for problem in problems)


def test_a_justified_shared_lifecycle_is_accepted(table):
    def share(mutated):
        share_email_and_telegram(mutated, "test fixture: one process serves both lanes")

    assert problems_after(table, share) == []


def test_the_ses_consumers_cannot_declare_a_shared_lifecycle(table):
    def share(mutated):
        roles = roles_by_name(mutated)
        roles["ses-feedback-worker"]["units"]["service"] = roles["email-worker"]["units"][
            "service"
        ]
        mutated["shared_lifecycles"] = [
            {
                "roles": ["email-worker", "ses-feedback-worker"],
                "justification": "test fixture: one process serves both queues",
            }
        ]

    assert any(
        problem.startswith("the SES consumers never share a lifecycle")
        for problem in problems_after(table, share)
    )


def test_a_declared_lifecycle_that_shares_nothing_is_rejected(table):
    def declare(mutated):
        mutated["shared_lifecycles"] = [
            {"roles": ["email-worker", "telegram-worker"], "justification": "stale entry"}
        ]

    assert "declared shared lifecycle ['email-worker', 'telegram-worker'] shares no process" in (
        problems_after(table, declare)
    )


def test_a_duplicate_unit_is_rejected(table):
    def duplicate(mutated):
        roles = roles_by_name(mutated)
        roles["worker-monitor"]["units"]["timer"] = roles["alert-evaluator"]["units"]["timer"]

    assert "duplicate unit: limnopulse-alert-evaluator.timer" in problems_after(table, duplicate)


@pytest.mark.parametrize(
    ("mutation", "expected"),
    (
        (
            lambda t: t["exit_codes"].update(configuration_error=2),
            "exit_codes must be exactly",
        ),
        (
            lambda t: roles_by_name(t)["email-worker"].update(stall_after_seconds=120),
            "email-worker: the stall exit must fire before the systemd watchdog",
        ),
        (
            lambda t: roles_by_name(t)["alert-evaluator"].update(timeout_start_seconds=60),
            "alert-evaluator: a one-shot run must end before the next tick",
        ),
        (
            lambda t: roles_by_name(t)["telegram-worker"].update(iam_principal="email_worker"),
            "duplicate iam_principal: email_worker",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(unit_health="systemd"),
            "telemetry-ingest: a compose role publishes no unit health",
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
            lambda t: t["deploy"].update(compose_profiles=[]),
            "telemetry-ingest: its Compose profile must be in the deploy profile list",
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
            lambda t: roles_by_name(t)["telemetry-ingest"].update(compose_service="ingest"),
            "telemetry-ingest: compose_service ingest is not in compose.production.yaml",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(compose_profile="workers"),
            "telemetry-ingest: compose.production.yaml does not put it in profile workers",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(
                host_enable_env="TELEMETRY_INGEST_ENABLED"
            ),
            (
                "telemetry-ingest: host_enable_env TELEMETRY_INGEST_ENABLED is not in its "
                "compose.production.yaml environment"
            ),
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(
                host_enable_env="telemetry_ingest_worker_enabled"
            ),
            "telemetry-ingest: host_enable_env must be an environment variable name",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(
                host_enable_env="TELEMETRY_INGEST_WORKER_ENABLED\n"
            ),
            "telemetry-ingest: host_enable_env must be an environment variable name",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(restart="on-failure:5"),
            "telemetry-ingest: a Compose worker restarts unless-stopped",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(
                image="ghcr.io/viniclus/limnopulse/api"
            ),
            (
                "telemetry-ingest: compose.production.yaml runs it from another image than "
                "ghcr.io/viniclus/limnopulse/api:${IMAGE_TAG}"
            ),
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(
                image="ghcr.io/viniclus/limnopulse/workers"
            ),
            "telemetry-ingest: image must not be the workers bundle repository",
        ),
        (
            lambda t: roles_by_name(t)["telemetry-ingest"].update(configuration_error="restart"),
            "telemetry-ingest: a Compose worker parks after a configuration error",
        ),
        (
            lambda t: t["unit_health"].update(treat_missing_data="notBreaching"),
            "unit_health alarms must treat missing data as breaching",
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
            lambda t: t["paths"].update(credential_source="/etc/limnopulse/workers/{credential}"),
            "paths must be exactly",
        ),
        (
            lambda t: t["bundle"].update(checksum_manifest="MD5SUMS"),
            "bundle layout must be",
        ),
        (
            lambda t: t["activation"]["exit_codes"].update(floor_refused=1),
            "activation exit_codes must be exactly",
        ),
        (
            lambda t: t["activation"].update(sudoers="limnopulse-deploy ALL=(ALL) NOPASSWD: ALL"),
            "activation sudoers must be exactly",
        ),
        (
            lambda t: t["deploy"].update(forced_command="^main-[0-9a-f]+$"),
            "deploy forced_command must be exactly",
        ),
        (
            lambda t: t.update(go_unit_environment={}),
            "go_unit_environment must be exactly",
        ),
        (
            lambda t: t["deploy"]["compose_profiles"].append("spare"),
            "deploy profile spare starts no role and no profiled service",
        ),
        (
            lambda t: t["deploy"]["profiled_services"][0].update(compose_profile="edge"),
            "ingress: its Compose profile must be in the deploy profile list",
        ),
        (
            lambda t: t["deploy"]["profiled_services"][0].update(compose_service="edge-ingress"),
            "edge-ingress: compose_service edge-ingress is not in compose.production.yaml",
        ),
        (
            lambda t: t["deploy"]["profiled_services"][0].update(host_enable_env="INGRESS_ON"),
            "ingress: host_enable_env INGRESS_ON is not in its compose.production.yaml environment",
        ),
        (
            lambda t: t["deploy"]["profiled_services"][0].update(host_enable_env="ingress_on"),
            "ingress: host_enable_env must be an environment variable name",
        ),
        (
            lambda t: t["deploy"]["profiled_services"][0].update(extra=True),
            "ingress: a profiled service declares exactly",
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


def test_go_reads_the_supervisor_marker_the_units_set(table):
    source = (WORKERPROC / "credentials.go").read_text(encoding="utf-8")
    name = re.search(r'^const SupervisorEnv = "(\w+)"$', source, flags=re.MULTILINE).group(1)
    assert table["go_unit_environment"][name] == "systemd"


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
