# Verification

LimnoPulse exposes the same credential-free verification boundaries to local
contributors and GitHub Actions. The gates reproduce repository dependency and
configuration inputs; they do not promise byte-identical local toolchains.

## Prerequisites

Install GNU Make, Python 3.12 or newer, uv, the Go version declared by
`go.mod`, and Docker with the Compose plugin. The uv binary can be overridden
with the `UV` Make variable when a controlled local binary is required.
OpenTofu is verified in `limnopulse-infra`, not here.

## Local gates

- `make verify-python` checks that `uv.lock` matches `pyproject.toml` and that
  `packages/stream/uv.lock` matches its project, syncs the `dev` extra from the
  lock, fetches the checksummed Kinesis connector jar
  (`scripts/dev/fetch_flink_connector.sh`), and runs the normal repository
  pytest suite. The stream package's pure modules run in this suite; the
  PyFlink job itself runs only under `make verify-stream`.
- `make verify-go` runs all repository Go tests with the race detector using
  `go.mod` and `go.sum`.
- `make verify-compose` parses and validates `compose.yaml` quietly. It does
  not start, build, pull, or create services.
- `make verify` runs these three boundaries plus `make lint` and `make formal`.
  Frontend checks remain separate: run `npm ci`, `npm test`, `npm run typecheck`
  and `npm run build` inside `frontend/` with Node 22, matching CI.

Build jobs for pull requests use read-only repository access, do not
persist checkout credentials and never push: the `image` job builds the five
images (`api`, `frontend`, `python-workers`, `go-workers`, `telemetry-stream`) as a
pre-merge gate for the Dockerfiles. Images are built, signed and promoted
in-cluster by Argo Workflows and Argo CD (epic #180), not by GitHub Actions.
`tests/unit/test_build_workflow.py` pins this, and the trivy workflow scans
each of the five images, `go-workers` and `telemetry-stream` included.

`scripts/workers/roles_json.py` renders `ops/workers/roles.yaml` into
`internal/workermonitor/roles.json`, which worker-monitor embeds;
`tests/unit/test_worker_monitor_table.py` fails when the two drift.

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
- **Billing acceptance (P4).** `tests/contracts/test_p4_acceptance_gate.py` maps every
  sentence of the normative sections of ADR-010 and ADR-025 (Decision, Implementation gate
  and the Consequences of ADR-025) to a clause with its proof, or marks it as context, in
  `tests/support/p4_acceptance_clauses.yaml`. A changed sentence, a missing test or a
  skipped one fails. `tests/integration/test_stripe_mock.py` needs `RUN_STRIPE_MOCK=1`
  and stripe-mock 0.208.0 on `127.0.0.1:12111`; CI does not run it. No gate calls Stripe.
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
  workspaces, and then `go mod tidy -diff`. `uvicorn` is ignored in `api`
  because only its container entrypoint uses it. `make deps` is
  not part of `make verify`.
- **Contract tests.** Go and Python assert the same vectors in `testdata/`.
  `scripts/dev/export_metric_catalog.py`,
  `scripts/dev/export_telemetry_v2_vectors.py`,
  `scripts/dev/export_notification_handoff_vectors.py` and
  `scripts/dev/export_v1_openapi.py` regenerate them; with `--check` they fail
  on drift. The v1 HTTP contract is the golden
  `tests/contracts/openapi/v1.json`.
  `tests/unit/test_notification_handoff_contract.py` checks every Novu trigger in the
  vectors against the payload schema of its workflow in `ops/novu/workflows/`. No gate
  calls Novu; `scripts/dev/novu_workflows.py check` compares a real environment and
  needs its key ([notifications runbook](runbooks/notifications-novu.md)).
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
  - Every delivery is the `provider-ingress@1` message the AWS IoT telemetry
    Rule sends, the only device ingress (ADR-022).
  - `--emit jsonl` writes the messages to standard output. `--stream-name NAME`
    puts them on that Kinesis stream with the device integration id as the
    partition key, as the Rule does (`KINESIS_ENDPOINT_URL` selects
    kinesis-mock), paced by `--interval-seconds`. A live run needs `--start now`.

  Run it with:

  ```
  python scripts/dev/sensor_sim.py --seed 1 --fault duplicate --emit jsonl
  ```

  `tests/unit/test_sensor_sim.py` checks that every message validates against
  the worker models. `tests/support/sensor_sim_strategies.py`
  exposes the fault model as a hypothesis strategy.
  `tests/ingestion/test_sensor_sim_scenarios.py` drives duplicates, out-of-order
  readings, out-of-range values and gaps through the real retry queue under
  `make verify-ingestion`, and `tests/stream` runs the duplicate and
  out-of-order faults through the PyFlink job under `make verify-stream`.
- **Formal checks.** `make formal` model-checks `formal/tla` with the pinned
  TLC runner `scripts/dev/tlc.sh`. Every `formal/tla/expect-fail` config must
  produce exactly the violation named on its first line. It then runs
  `tests/formal`: TLA+ conformance tests and the z3 device-policy proof. TLC
  needs Java on `PATH`. `TLC_JOBS` sets how many configs run at once: 1 by
  default, 4 in CI.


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
against kinesis-mock 0.4.13 (a Kinesis emulator), moto 5.2.7 (an S3 emulator),
DynamoDB Local 3.3.2, InfluxDB 2.7.11 and ElasticMQ 1.6.16 (an SQS emulator, kept
for the provisioning work queue). The telemetry scenarios drive the same
`KeyedRetryQueue` that the stream job runs, built by `build_ingest_queue`, with
records put on a real stream and dead letters written to a real bucket. It sets
both `RUN_INGESTION_INTEGRATION=1` and `RUN_INFLUX_INTEGRATION=1`: the reused
`influx_bucket` fixture skips without the second flag, so the Influx-backed tests
would otherwise be skipped silently.
Under the gate, `tests/ingestion/conftest.py` turns any skip or `xfail` in that
directory into a failure (an xfail hides a failing test just as silently). `make verify-ingestion` is not part of `make verify`, and the
default `make verify-python` skips `tests/ingestion` cleanly without
`RUN_INGESTION_INTEGRATION=1`, so it never needs these services.

`make verify-stream` runs `tests/stream/` in the separate `packages/stream`
environment (it has its own lock). Each test starts the real PyFlink job,
`python -m limnopulse_stream`, as a subprocess against the same emulators, minus
ElasticMQ, and needs Java 17 or newer on `PATH` (CI and the image use 21). The tests cover a SIGKILL followed by a
restore from the retained checkpoint, a re-put duplicate that writes nothing
twice, a poison record that lands in the dead-letter prefix, a clean exit 0 on
SIGTERM, the simulator's duplicate and out-of-order faults, and a 1.2 GiB
RSS ceiling for the whole process group. The target sets
`RUN_STREAM_INTEGRATION=1`, under which a missing prerequisite (Java, PyFlink,
the connector jar, the emulator flags) fails instead of skipping; without it
the directory skips. It is not part of `make verify` either.

The CI `ingestion` job runs both targets against throwaway service containers,
each pinned by digest, after installing Temurin 21:

- `ghcr.io/etspaceman/kinesis-mock:0.4.13@sha256:244b8b16b63a8d387c5aeb2b7cb7371d98dd42056c3c65b16f4417642bc34132`, on port 4568;
- `motoserver/moto:5.2.7@sha256:9d6a02f85c40484818cece7a5f54cb27ca4a5eabcfe395c8da1462dcd4997219`, on port 5000;
- `softwaremill/elasticmq-native:1.6.16@sha256:8383f29ad746c12981ca2128f689a4b4a93815235f1a7851d2f165316503d132`, on port 9324;
- `amazon/dynamodb-local:3.3.2@sha256:6ada631ec7aa5fc83446855eb17233e3dad184fec47477e8140c6c569cfe0c86`,
  mapped `8001:8000` to match the harness default;
- the same InfluxDB 2.7.11 digest and onboarding as the `influx` job.

No credentials are involved: the harness clients carry dummy credentials set in
code, so the workflow names no AWS credential variable.

The harness, `tests/support/ingestion_harness.py`, reads
`INGESTION_KINESIS_URL` (default `http://127.0.0.1:4568`),
`INGESTION_S3_URL` (default `http://127.0.0.1:5000`),
`INGESTION_SQS_URL` (default `http://127.0.0.1:9324`) and
`INGESTION_DYNAMODB_URL` (default `http://127.0.0.1:8001`); an empty value
counts as unset. The InfluxDB variables are those of the InfluxDB gate above. It
provides:

- `kinesis_client()`, `s3_client()`, `sqs_client()`, `dynamodb_client()` and
  `wait_until_ready()`. Tests that use the services wait once for the emulators
  to answer before their first call.
- The `ingestion_stream` fixture: a uniquely named, active one-shard stream,
  deleted at teardown.
- The `ingestion_bucket` fixture: a uniquely named bucket, emptied and deleted
  at teardown.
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

The 1 MiB Kinesis record limit (data plus partition key) is enforced and tested
in the Kinesis adapter, and the unit fake, `FakeIngressStream` in
`tests/support/ingestion_fakes.py`, applies the same guard. ElasticMQ 1.6.16 is
more lenient than SQS on visibility: it accepts a visibility of 43201 s (SQS
allows at most 43200), so the SQS work queue adapter clamps a visibility to
43200 before calling SQS. The unit DynamoDB fake rejects an unaliased reserved
word (`state`, `status`, ...) as DynamoDB does.

To run both gates locally (Linux x86_64; Docker for the Kinesis and S3
emulators, Java 17 or newer for ElasticMQ, DynamoDB Local and the stream job):

```
scripts/dev/run_local_kinesis.sh
scripts/dev/run_local_s3.sh
scripts/dev/run_local_elasticmq.sh
scripts/dev/run_local_dynamodb.sh
scripts/dev/run_local_influxd.sh
make verify-ingestion
make verify-stream
```

`scripts/dev/run_local_kinesis.sh` and `scripts/dev/run_local_s3.sh` start the
two digest-pinned images above as the containers `limnopulse-kinesis-mock`
(`127.0.0.1:${KINESIS_MOCK_PORT:-4568}`, with the stream `lp-local-telemetry`)
and `limnopulse-s3-emulator` (`127.0.0.1:${S3_EMULATOR_PORT:-5000}`). They
reuse a running container and wait for its health endpoint. Stop them with
`docker rm -f limnopulse-kinesis-mock limnopulse-s3-emulator`.

`scripts/dev/fetch_flink_connector.sh` downloads
`flink-sql-connector-aws-kinesis-streams-6.1.0-2.2.jar` from Maven Central,
checks its SHA-256
`204d13acc347dd70a385d2b0e384d7a2cdb3d7731ce31bfea5bd5f9b7466e515`, keeps it
under `${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/flink/` and prints its path.
`make verify-stream` passes that path to the job as
`TELEMETRY_STREAM_CONNECTOR_JAR`. `make verify-python` passes it too, so
`tests/unit/test_iam_kinesis_consumer.py` checks the declared Kinesis grants
against the connector's calls instead of skipping.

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
listens on `0.0.0.0` (every interface), unlike the other runners, which
bind `127.0.0.1`; run it only on a trusted network or behind a host firewall. That URL always serves the latest release, so a
checksum mismatch stops the script with a message asking for a deliberate
re-pin of the checksum, the CI digest and this page.

The ElasticMQ and DynamoDB Local runners keep their files (download, PID, port
and log) under `${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/`, leave the server
running in the background, and reuse the instance they started on a re-run.
Every runner refuses to start when another server already answers on its port.
With a non-default `KINESIS_MOCK_PORT`, `S3_EMULATOR_PORT`, `ELASTICMQ_PORT` or
`DYNAMODB_LOCAL_PORT`, also set the matching `INGESTION_*_URL` for the tests.
Stop a Java runner with
`kill "$(cat "${XDG_CACHE_HOME:-$HOME/.cache}/limnopulse/elasticmq/elasticmq.pid")"`,
or the same with `dynamodb-local/dynamodb-local.pid`.

Every ingestion integration test creates its own streams, buckets, queues and
tables and removes them afterwards.

## Safety and readiness boundary

These gates use no AWS credentials. OpenTofu and every `tofu plan` live in
`limnopulse-infra`. Compose is parsed only and does not start services. Public package registries may still be contacted to install locked
dependencies, so credential-free does not mean offline.

Passing these checks does not establish AWS sandbox or production readiness.
Cloud deployment, remote-state configuration, environment smoke tests, and
operational readiness remain a later gate.
