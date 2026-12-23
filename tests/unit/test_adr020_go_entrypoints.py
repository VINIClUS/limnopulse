"""ADR-020 S1: one Go executable per worker role, checked against ops/workers/roles.yaml."""

import re
from pathlib import Path

import pytest

from tests.support.go_sources import MODULE, closure, closure_files, strip_comments
from tests.support.worker_roles import load_roles, roles_by_name

ROOT = Path(__file__).resolve().parents[2]
# The roles S1 gives an entrypoint; worker-monitor is S2's.
S1_ROLES = (
    "alert-evaluator",
    "notification-relay",
    "limnopulse-admin",
)
ONESHOT_ROLES = ("alert-evaluator", "notification-relay")
WORKERPROC = MODULE + "internal/workerproc"
RETIRED_SDK_PACKAGE = re.compile(
    r"^github\.com/aws/aws-sdk-go-v2/service/(?:ses(?:v2)?|sqs|secretsmanager)(?:/|$)"
)
# Bare names, so a function value (`nap := time.Sleep`) counts as much as a call.
TIMER_NAMES = r"(?:Sleep|Tick|NewTicker|NewTimer|After|AfterFunc|Ticker|Timer)\b"
ENV_NAMES = r"(?:Getenv|LookupEnv|Environ|ExpandEnv)\b"
# A main names os.LookupEnv once, as the value of its dependencies' LookupEnv field, and
# never reads the env any other way.
MAIN_ENV_READS = r"(?:Getenv|Environ|ExpandEnv)\b"
# A secret's env key is named exactly once by its loader and once by the main that maps it to
# a credential, and nowhere else.
SECRET_KEYS = {
    "INFLUXDB_TOKEN": {"internal/alertevaluator/config.go", "cmd/alert-evaluator/main.go"},
    "NOVU_SECRET_KEY": {
        "internal/notifications/relay/config/config.go",
        "cmd/notification-relay/main.go",
    },
}
REQUIRED_LABEL = re.compile(r'\{name: "[A-Z_]+", value:')


# Every configuration error names its setting, so a 78 exit's failure line can (ADR-020).
SETTING_LOADERS = (
    "internal/alertevaluator/config.go",
    "internal/notifications/relay/config/config.go",
    "cmd/limnopulse-admin/main.go",
)
ERROR_CALL = re.compile(r'(?:fmt\.Errorf|errors\.New)\(\s*"((?:[^"\\]|\\.)*)"(?:\s*,\s*([\w.]+))?')
# What workercmd.Settings reads: an env key, a --flag, "<flag> must|is|may ..." or a credential.
NAMED_SETTING = re.compile(
    r"[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+|(?:^|[\s(])--[a-z]"
    r"|^[a-z][a-z0-9]*(?:-[a-z0-9]+)+ (?:must|is|may)\b|credential"
)
# A message whose leading %s is a setting name passed by the loader.
NAME_ARGUMENT = re.compile(r"(?:^|\.)(?:key|name|flag|flagName)$")
# Argument-shape errors name no setting; they are argv mistakes.
ARGV_ERRORS = re.compile(r"positional arguments|^expected a command: ")


def _production_files(directory: Path) -> list[Path]:
    return sorted(
        path for path in directory.glob("*.go") if not path.name.endswith("_test.go")
    )


def _production_source(directory: Path) -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in _production_files(directory))


def _role(name: str) -> dict:
    return roles_by_name(load_roles())[name]


def _main(name: str) -> str:
    return (ROOT / "cmd" / name / "main.go").read_text(encoding="utf-8")


@pytest.mark.parametrize("name", S1_ROLES)
def test_each_role_has_its_own_executable(name: str) -> None:
    role = _role(name)
    assert role["entrypoint"] == f"cmd/{name}"
    main = _main(name)
    assert re.search(r"^package main$", main, re.MULTILINE)
    assert "func main() {" in main


@pytest.mark.parametrize("name", ONESHOT_ROLES)
def test_oneshot_closures_never_sleep_poll_or_supervise(name: str) -> None:
    for file in closure_files(f"cmd/{name}"):
        assert "ReceiveMessage" not in file.code, file.relative
        assert not file.uses("time", TIMER_NAMES), file.relative


@pytest.mark.parametrize("name", S1_ROLES)
def test_roles_read_settings_only_through_their_lookup(name: str) -> None:
    main = MODULE + f"cmd/{name}"
    lookups = []
    for file in closure_files(f"cmd/{name}"):
        if file.package == main:
            assert not file.uses("os", MAIN_ENV_READS), file.relative
            assert not file.uses("syscall", ENV_NAMES), file.relative
            lookups += [(file, found) for found in file.references("os", r"LookupEnv\b")]
        elif file.package != WORKERPROC:
            assert not file.uses("os", ENV_NAMES), file.relative
            assert not file.uses("syscall", ENV_NAMES), file.relative
        for key, allowed in SECRET_KEYS.items():
            # A second literal in an allowed file is a second read, e.g. deps.LookupEnv(key).
            count = REQUIRED_LABEL.sub("{value:", file.code).count(f'"{key}"')
            assert count == (1 if file.relative in allowed else 0), (key, file.relative, count)
    # Exactly one os.LookupEnv in the whole main package: the injected lookup itself.
    assert len(lookups) == 1, [(file.relative, found) for file, found in lookups]
    file, found = lookups[0]
    assert found != "."
    assert re.search(rf"(?<![\w.])LookupEnv:\s*{re.escape(found)}\b", file.code), file.relative


@pytest.mark.parametrize("name", ONESHOT_ROLES)
def test_oneshot_roles_have_no_loop_sleep_or_supervisor(name: str) -> None:
    assert _role(name)["lifecycle"] == "oneshot"
    main = _production_source(ROOT / "cmd" / name)
    for forbidden in ("for {", "time.Sleep", "ReceiveMessage"):
        assert forbidden not in main
    assert "signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)" in main
    assert "workercmd.AWSLoaderFromEnv(deps.LookupEnv)" in main


def test_alert_evaluator_is_run_only_and_the_backfills_moved_to_the_admin() -> None:
    evaluator = _main("alert-evaluator")
    admin = _production_source(ROOT / "cmd" / "limnopulse-admin")
    assert 'args[0] != "run"' in evaluator
    for command in (
        "backfill-schedule",
        "backfill-active-alert-index",
    ):
        assert f'"{command}"' not in evaluator
        assert f'case "{command}":' in admin
    assert _role("limnopulse-admin")["lifecycle"] == "cli"
    assert "workercmd.AWSLoaderFromEnv(deps.LookupEnv)" in admin


def test_secrets_come_from_their_credentials_when_loaded() -> None:
    assert "influxdb-token" in _role("alert-evaluator")["credentials"]
    assert "novu-secret-key" in _role("notification-relay")["credentials"]
    evaluator = _main("alert-evaluator")
    relay = _main("notification-relay")
    assert (
        "workercmd.SecretLookup(deps.LookupEnv, creds, workerproc.CredentialInfluxDBToken, "
        '"INFLUXDB_TOKEN")' in evaluator
    )
    assert "alertevaluator.LoadRunConfig(args[1:], lookup)" in evaluator
    assert re.search(
        r"workercmd\.SecretLookup\(\s*deps\.LookupEnv, creds, "
        r'workerproc\.CredentialNovuSecretKey, "NOVU_SECRET_KEY",\s*\)',
        relay,
    )
    assert "relayconfig.Load(args, lookup)" in relay
    # AWS clients load only through workercmd, which applies the LoadCredential= keys.
    for directory in [ROOT / "cmd" / name for name in S1_ROLES] + [
        ROOT / "internal/notifications/relay/compose",
    ]:
        assert "LoadDefaultConfig" not in _production_source(directory), directory
    assert "creds.AWSLoadOptions()" in _production_source(ROOT / "internal/workercmd")


@pytest.mark.parametrize(
    "loader",
    (
        "internal/alertevaluator/config.go",
        "internal/notifications/relay/config/config.go",
        "cmd/limnopulse-admin/main.go",
    ),
)
def test_flag_errors_are_configuration_errors_and_help_is_not(loader: str) -> None:
    source = (ROOT / loader).read_text(encoding="utf-8")
    assert "workerflag.Parse(fs, " in source
    assert "fs.Parse(" not in source
    assert "flag.ExitOnError" not in source
    workerflag = _production_source(ROOT / "internal/workerflag")
    assert "workerproc.ParseFlags(fs, args)" in workerflag
    assert "return &Help{Usage: usage.String()}" in workerflag
    # A help request prints the usage and exits 0; everything else fails through workercmd.
    assert "errors.As(err, &help)" in _production_source(ROOT / "internal/workercmd")


def test_admin_commands_parse_through_the_shared_helper() -> None:
    for name in ("alerts.go",):
        source = (ROOT / "cmd/limnopulse-admin" / name).read_text(encoding="utf-8")
        assert "if err := parse(fs, args); err != nil {" in source
        assert "ParseFlags" not in source
        assert "fs.Parse(" not in source


@pytest.mark.parametrize("name", S1_ROLES)
def test_no_role_links_a_retired_delivery_sdk_or_a_provider_sdk(name: str) -> None:
    linked = closure(f"cmd/{name}")
    assert linked
    assert not [package for package in linked if RETIRED_SDK_PACKAGE.search(package)]
    assert not [
        package
        for package in linked
        if "novu" in package.lower() and not package.startswith(MODULE)
    ]


def test_the_legacy_duplication_exclusion_lives_only_as_long_as_cmd_notifications() -> None:
    properties = (ROOT / "sonar-project.properties").read_text(encoding="utf-8")
    exclusions = re.findall(r"^sonar\.cpd\.exclusions=.*$", properties, re.MULTILINE)
    legacy = ["sonar.cpd.exclusions=cmd/notifications/**"]
    assert exclusions == (legacy if (ROOT / "cmd/notifications").exists() else [])


@pytest.mark.parametrize("loader", SETTING_LOADERS)
def test_each_configuration_error_names_its_setting(loader: str) -> None:
    code = strip_comments((ROOT / loader).read_text(encoding="utf-8"))
    # A message built elsewhere (errors.New(check.message)) would escape this check.
    calls = re.findall(r"(?:fmt\.Errorf|errors\.New)\(", code)
    messages = ERROR_CALL.findall(code)
    assert messages, loader
    assert len(messages) == len(calls), loader
    for message, argument in messages:
        if NAMED_SETTING.search(message) or ARGV_ERRORS.search(message):
            continue
        assert re.match(r"(?:--)?%s\b", message) and NAME_ARGUMENT.search(argument), message


def test_shard_errors_name_the_shard_flags() -> None:
    for path in ("internal/alertevaluator/schedule.go", "internal/notifications/schedule.go"):
        messages = [m for m, _ in ERROR_CALL.findall((ROOT / path).read_text(encoding="utf-8"))]
        shard = [message for message in messages if "shard" in message]
        assert len(shard) == 2, path
        assert all(message.startswith(("--shard-count ", "--shard ")) for message in shard), shard
