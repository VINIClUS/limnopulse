# Verification

LimnoPulse exposes the same credential-free verification boundaries to local
contributors and GitHub Actions. The gates reproduce repository dependency and
configuration inputs; they do not promise byte-identical local toolchains.

## Prerequisites

Install GNU Make, Python 3.12 or newer, uv, the Go version declared by
`go.mod`, OpenTofu 1.10.0 or newer (required for the S3 backend's native
locking used by `infra/opentofu/backend.example.hcl`), and Docker with the
Compose plugin. The uv and OpenTofu binaries can be overridden with the `UV`
and `TOFU` Make variables when a controlled local binary is required. The workers
unit tests also need `systemd-analyze` from systemd 255 or newer; without it they
skip locally and fail in CI.

## Local gates

- `make verify-python` checks that `uv.lock` matches `pyproject.toml`, syncs
  the `dev` extra from the lock, and runs the normal repository pytest suite.
- `make verify-go` runs all repository Go tests with the race detector using
  `go.mod` and `go.sum`.
- `make verify-tofu` initializes `infra/opentofu` with the configured backend
  disabled, checks recursive formatting, and validates the configuration.
- `make verify-compose` parses and validates `compose.yaml` quietly. It does
  not start, build, pull, or create services.
- `make verify-compose-production` parses `compose.production.yaml` with
  `.env.production.example` and a dummy image tag. It does not start, build,
  pull, or create services. The build workflow uses this same target.
- `make verify` runs these five boundaries plus `make lint` and `make formal`.
  Frontend checks remain separate: run `npm ci`, `npm test`, `npm run typecheck`
  and `npm run build` inside `frontend/` with Node 22, matching CI.

`tests/unit/test_vps_deploy.py` executes the real deployment script in a
temporary stack, replacing only Docker and SSH at the command boundary.
It covers literal workflow inputs, promotion, pull/up failures, health
timeout, rollback failure and first-deployment cleanup without deleting
volumes. It never connects to the VPS.

Build jobs for pull requests use read-only repository access and do not
persist checkout credentials. Only the separate publishers, gated on a push
to `main`, receive `packages: write`: `publish` uses the same four-image matrix
(`api`, `frontend`, `ingress`, `python-workers`) and build steps as `image`, and `workers-publish` the same
steps as `workers-bundle` (below). The parse-only production gate remains
read-only. `tests/unit/test_build_workflow.py` pins them.

## Engineering practice gates

[AGENTS.md](../AGENTS.md) says when each practice applies. These gates enforce
the practices, and each runs as a blocking job in `verify.yml`.

- **Typing.** `make typecheck` runs `mypy --strict` over the four workspace
  packages and `scripts`. `make go-lint` runs `go vet` and staticcheck
  2026.2.2. The `frontend` job runs `npm run typecheck`.
- **Lint.** `make lint` runs ruff with the rules E, F, I, B, UP, SIM, RUF and
  ERA. ERA rejects commented-out code.
- **Import boundaries and architecture.** These run inside
  `make verify-python`:
  - `tests/unit/test_import_boundaries.py` gives every workspace package a
    forbidden-import rule.
  - `tests/unit/test_go_import_boundaries.py` allow-lists the imports between
    top-level `internal/` packages. No `internal/` package imports `cmd/`, and
    `metriccatalog` imports no other internal package.
    `internal/notifications` never imports `internal/alertevaluator`, which may
    import only the root notifications model. The `workerproc`, `workerflag` and
    `workercmd` plumbing imports no domain package.
  - `tests/unit/test_adr020_go_entrypoints.py`, `tests/unit/test_no_scan_guard.py`
    and `tests/contracts/test_api_has_no_provider_client.py` guard the ADR rules.

  Each checker has planted-violation cases.
- **Dead code.** `make deadcode` runs two tools:
  - vulture 2.16, configured in `[tool.vulture]` in `pyproject.toml`. It scans
    the four `packages/*/src` trees, `scripts` and `tests`, so code used only by
    tests counts as used. Framework entrypoints are listed in
    `ignore_decorators` and `ignore_names`.
  - `scripts/dev/go_deadcode.sh`, which runs
    `golang.org/x/tools/cmd/deadcode@v0.53.0 -test ./...` and fails on any
    report.

  The `frontend` job runs `npm run knip` (knip 6.55.0, configured in
  `frontend/knip.json`), which also reports unused files, exports and
  dependencies. `make deadcode` is not part of `make verify`.
- **Unused dependencies.** `make deps` runs deptry 0.25.1 once per workspace
  member with that member's `pyproject.toml`, because deptry does not walk uv
  workspaces, and then `go mod tidy -diff`. `uvicorn` is ignored in `api` and
  `ingress` because only their container entrypoints use it. `make deps` is
  not part of `make verify`.
- **Contract tests.** Go and Python assert the same vectors in `testdata/`.
  `scripts/dev/export_metric_catalog.py`,
  `scripts/dev/export_telemetry_v2_vectors.py` and
  `scripts/dev/export_v1_openapi.py` regenerate them; with `--check` they fail
  on drift. The v1 HTTP contract is the golden
  `tests/contracts/openapi/v1.json`.
- **Property-based tests.** They run inside the existing gates:
  - Python uses hypothesis 6.170.36 in `tests/unit/test_*_properties.py`. The
    profiles live in `tests/conftest.py`: `ci` (derandomized, 200 examples, no
    deadline) loads when `CI=true`, and `dev` (100 examples) loads otherwise.
    A failure prints a `@reproduce_failure` blob. Shared strategies are in
    `tests/support/property_strategies.py`.
  - Go uses `pgregory.net/rapid` v1.3.0 in `*_property_test.go`. Replay a
    failure with
    `go test ./internal/alertevaluator -run <Test> -rapid.seed=<n>`; the
    `-rapid.*` flags go after the package path.
  - The frontend uses fast-check 4.11.0 in `*.test.ts` under `npm test`.
- **Sensor simulation.** `scripts/dev/sensor_sim.py` is a seeded simulator. The
  same `--seed` gives byte-identical output.
  - Its sensor profiles come from `testdata/metric_catalog.json`.
  - `--fault KIND[:RATE[:MAGNITUDE]]` adds noise, drift, spike, stuck, gap,
    duplicate, out_of_order, clock_skew or out_of_range faults.
  - `--entry-point https|iot` selects the HTTPS ingress or the AWS IoT-direct
    message.
  - `--emit jsonl` writes the payloads to standard output. `--target URL` posts
    them with `Authorization: Bearer $SENSOR_SIM_INGEST_TOKEN` and exits 0 only
    when every delivery returns 202. A live run needs `--start now`.

  Run it with:

  ```
  python scripts/dev/sensor_sim.py --seed 1 --fault duplicate --emit jsonl
  ```

  `tests/unit/test_sensor_sim.py` checks that every payload validates against
  the ingress and worker models. `tests/support/sensor_sim_strategies.py`
  exposes the fault model as a hypothesis strategy.
  `tests/ingestion/test_sensor_sim_scenarios.py` drives duplicates, out-of-order
  readings, out-of-range values and gaps through the real worker under
  `make verify-ingestion`.
- **Formal checks.** `make formal` model-checks `formal/tla` with the pinned
  TLC runner `scripts/dev/tlc.sh`. Every `formal/tla/expect-fail` config must
  produce exactly the violation named on its first line. It then runs
  `tests/formal`: TLA+ conformance tests and the z3 device-policy proof. TLC
  needs Java on `PATH`.

## Workers bundle gate

ADR-020 ships the Go workers as static executables in one workers bundle per
release, never as container images (`ops/workers/README.md`). The normal
`make verify-python` suite checks it without Go:

- `tests/unit/test_workers_units.py` requires `ops/workers/systemd` to equal
  the rendering of `ops/workers/roles.yaml` (`make workers-units`), checks
  every unit setting against the table, runs `systemd-analyze verify` on all
  units and pins each service's `systemd-analyze security` exposure.
- `tests/unit/test_workers_bundle.py` packs bundles from fake executables
  with `scripts/workers/build_bundle.py`, checks the layout and that two
  builds produce the same bytes, and runs the S4 activation helper's `stage`
  and `activate` against one.

Real executables are built only in CI. The `workers-bundle` job of the build
workflow runs `make workers-binaries` and `make workers-bundle`, rebuilds from
a second checkout with an empty Go build cache and requires identical
tarballs. It then verifies the bundle with `--static-elf` and runs
`scripts/workers/smoke_units.sh` as root on the disposable runner, which
installs the units on its systemd and starts each one once. The trivy
workflow's `workers` job scans the executables with a rootfs scan.

Leave rollout variables unset for the normal test command so each test can
choose its settings. Keep local `.env` rollout flags absent or at their
documented defaults.

The Python suite includes `tests/integration/test_notifications_local.py`, but
that multiprocess integration remains opt-in. It is skipped unless
`RUN_NOTIFICATION_INTEGRATION=1` is set after its required local services have
been started explicitly.

## InfluxDB integration gate

`make verify-influx` runs the real-InfluxDB integration tests against
InfluxDB 2.7.11: the Python tests in `tests/influx/` and every Go test named
`TestInfluxIntegration`, both with `RUN_INFLUX_INTEGRATION=1`.
`make verify-influx` is not part of `make verify`. Without that variable the
default `make verify-python` and `make verify-go` skip these tests, so they
never need InfluxDB. The CI `influx` job runs the target against a throwaway
InfluxDB 2.7.11 service container, `influxdb:2.7.11@sha256:d92a10e9e75aff18eca38ff3a8f0b4a800706a5dd44d1b0ece264af04458525b`.
It is pinned by digest because the `influxdb:2.7.11-alpine` tag was rebuilt
with InfluxDB 2.7.12, and the integration tests must run the same 2.7.11 as
the local runner. Go integration tests run with `-count=1`, so a cached result
never stands in for a run against the server. The dev token `local-dev-token` is
a fixed, non-secret default that exists only in throwaway instances (that CI
service container and the local influxd below); no repository secret is used.

The harness reads `INFLUX_INTEGRATION_URL` (default `http://127.0.0.1:8086`),
`INFLUX_INTEGRATION_TOKEN` (default `local-dev-token`) and
`INFLUX_INTEGRATION_ORG` (default `limnopulse`); an empty value counts as
unset. Python tests use `tests/support/influx_harness.py`: the
`influx_bucket` fixture gives each test a uniquely named bucket with no
retention rule, deleted at teardown, and `influx_clients` and `write_lines`
write to it synchronously. Go tests in `internal/alertevaluator/influx` use
`newIntegrationBucket` and `writeLines`, which create and delete buckets
through `BucketsAPI()`.

To run the gate locally without Docker:

```
scripts/dev/run_local_influxd.sh
make verify-influx
```

`scripts/dev/run_local_influxd.sh` downloads
`influxdb2-2.7.11_linux_amd64.tar.gz`, checks its SHA-256
`8d7872013cad3524fb728ca8483d0adc30125ad1af262ab826dcf5d1801159cf` and
unpacks it into `${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/influxd`. It
starts influxd on `127.0.0.1:8086`, leaves it running in the background with
`influxd.pid` and `influxd.log` in that directory, waits for `/health`,
checks that the server is v2.7.11 and onboards the default org and token
through `POST /api/v2/setup`. A re-run reuses the instance it started, and an
"onboarding has already been completed" conflict counts as success unless
the cached instance was onboarded with a different org or token. It refuses
to start when another server (for example the compose InfluxDB) already
answers on the port. `INFLUXD_PORT` overrides the port; then also set
`INFLUX_INTEGRATION_URL=http://127.0.0.1:$INFLUXD_PORT` for the tests. Stop it
with `kill "$(cat "${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/influxd/influxd.pid")"`.

Rules for integration tests: every Flux query string a task introduces must
be executed by at least one integration test, because InfluxDB 2.7.11 panics
on some syntactically valid chains. Tests use absolute `range` bounds;
relative-window code paths are tested with data seeded relative to a `now`
captured once per test, and every comparison asserts the result is non-empty
first.

## Ingestion integration gate

`make verify-ingestion` runs the P3 ingestion harness tests in `tests/ingestion/`
against ElasticMQ 1.6.16 (an SQS emulator), DynamoDB Local 3.3.2 and InfluxDB
2.7.11. It sets both `RUN_INGESTION_INTEGRATION=1` and
`RUN_INFLUX_INTEGRATION=1`: the reused `influx_bucket` fixture skips without the
second flag, so the Influx-backed tests would otherwise be skipped silently.
Under the gate, `tests/ingestion/conftest.py` turns any skip or `xfail` in that
directory into a failure (an xfail hides a failing test just as silently). `make verify-ingestion` is not part of `make verify`, and the
default `make verify-python` skips `tests/ingestion` cleanly without
`RUN_INGESTION_INTEGRATION=1`, so it never needs these services.

The CI `ingestion` job runs the target against three throwaway service
containers, each pinned by digest:

- `softwaremill/elasticmq-native:1.6.16@sha256:8383f29ad746c12981ca2128f689a4b4a93815235f1a7851d2f165316503d132`, on port 9324;
- `amazon/dynamodb-local:3.3.2@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86`,
  mapped `8001:8000` to match the harness default;
- the same InfluxDB 2.7.11 digest and onboarding as the `influx` job.

No credentials are involved: the harness clients carry dummy credentials set in
code, so the workflow names no AWS credential variable.

The harness, `tests/support/ingestion_harness.py`, reads
`INGESTION_SQS_URL` (default `http://127.0.0.1:9324`) and
`INGESTION_DYNAMODB_URL` (default `http://127.0.0.1:8001`); an empty value
counts as unset. The InfluxDB variables are those of the InfluxDB gate above. It
provides:

- `sqs_client()`, `dynamodb_client()` and `wait_until_ready()`. Tests that use
  the services wait once for both emulators to answer before their first call.
- The `ingestion_queue_pair` factory fixture. `make(max_receive_count=2,
  visibility_seconds=2)` creates a uniquely named source queue whose
  `RedrivePolicy` points at its own DLQ, and both are deleted at teardown.
- The `ingestion_tables` fixture: a uniquely named domain and audit table pair.
  They have exactly the key schemas and GSIs of `scripts/dev/init_dynamodb.py`,
  built by its `table_request()`, and are deleted at teardown. TTL is **not**
  enabled on them (`ensure_table(..., enable_ttl=False)`), because DynamoDB
  Local deletes expired items within seconds once TTL is on. Expiry is tested by
  advancing an injected clock, never by waiting for the emulator.
- `ToggleableTcpProxy`, a loopback TCP forwarder placed in front of InfluxDB to
  simulate an outage without stopping a service. `down()` closes the listener,
  so new connections are refused at once, and resets every established
  forwarded socket, so pooled keep-alive connections cannot bypass it. `up()`
  listens again on the same port.

ElasticMQ 1.6.16 counts message size in characters (1,048,576 at most) and
ignores `MaximumMessageSize`. The 262,144-byte SQS limit is therefore enforced
and tested in the P3 adapter, not in the emulator.

ElasticMQ 1.6.16 is also more lenient than SQS on visibility: it accepts
`ChangeMessageVisibility` on a message that is not in flight (SQS answers
`MessageNotInflight`) and a visibility of 43201 s (SQS allows at most 43200).
Neither can be caught against the emulator, so the unit fake,
`FakeIngressQueue` in `tests/support/ingestion_fakes.py`, refuses both, and the
P3 adapter clamps a visibility to 43200 before calling SQS. The fake's
`send_raw` applies the same size guard as the adapter, and the unit DynamoDB
fake rejects an unaliased reserved word (`state`, `status`, ...) as DynamoDB
does.

To run the gate locally without Docker (Linux x86_64, Java 17 or newer):

```
scripts/dev/run_local_elasticmq.sh
scripts/dev/run_local_dynamodb.sh
scripts/dev/run_local_influxd.sh
make verify-ingestion
```

`scripts/dev/run_local_elasticmq.sh` downloads `elasticmq-server-1.6.16.jar`,
checks its SHA-256
`30a81f56a40b670fafc3f32b0f09f3baf59ad2645edaf17bc2e79170c75479f2` and starts
it on `127.0.0.1:${ELASTICMQ_PORT:-9324}`. Its generated config uses strict SQS
limits and declares no queues. It waits for `ListQueues` to answer.

`scripts/dev/run_local_dynamodb.sh` downloads
`v2.x/dynamodb_local_latest.tar.gz`, checks its SHA-256
`7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b`
(DynamoDB Local 3.3.2) and starts it with `-inMemory` on port
`${DYNAMODB_LOCAL_PORT:-8001}`. DynamoDB Local has no bind-address flag, so it
listens on `0.0.0.0` (every interface), unlike the other two runners, which
bind `127.0.0.1`; run it only on a trusted network or behind a host firewall. That URL always serves the latest release, so a
checksum mismatch stops the script with a message asking for a deliberate
re-pin of the checksum, the CI digest and this page.

Both runners keep their files (download, PID, port and log) under
`${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/`, leave the server running in the
background, and reuse the instance they started on a re-run. They refuse to
start when another server already answers on the port. With a non-default
`ELASTICMQ_PORT` or `DYNAMODB_LOCAL_PORT`, also set `INGESTION_SQS_URL` or
`INGESTION_DYNAMODB_URL` for the tests. Stop a runner with
`kill "$(cat "${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/elasticmq/elasticmq.pid")"`,
or the same with `dynamodb-local/dynamodb-local.pid`.

Every ingestion integration test creates its own queues, tables and buckets and
removes them afterwards.

## Safety and readiness boundary

These gates use no AWS credentials. OpenTofu initialization has its backend
disabled, and verification never runs `tofu plan` or `tofu apply`. Compose is
parsed only and does not start services. Public package and provider registries
may still be contacted to install locked dependencies or provider plugins, so
credential-free does not mean offline.

Passing these checks does not establish AWS sandbox or production readiness.
Cloud deployment, remote-state configuration, environment smoke tests, and
operational readiness remain a later gate.
