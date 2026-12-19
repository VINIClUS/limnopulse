# Limnopulse

FastAPI and one-shot Go evaluation runtime for Limnopulse telemetry and alerts.

## Local Setup

Docker Compose is the development runtime for local dependencies. Cloud infrastructure lives in the private `limnopulse-infra` repository; this repository exports the contract it checks to `testdata/infra/`.

```bash
cp .env.example .env
uv sync --locked --extra dev
. .venv/bin/activate
docker compose up -d redis dynamodb-local influxdb elasticmq
# creates LimnopulseDomain and LimnopulseAudit and enables expires_at TTL
python scripts/dev/init_dynamodb.py
python scripts/dev/seed_local.py
python -m uvicorn limnopulse_api.main:app --reload --host 0.0.0.0 --port 8000
```

## Local Auth

With `APP_ENV=local` and `AUTH_MODE=dev`, use:

```text
X-Dev-User-Sub: local-user-001
X-Dev-User-Email: local@example.test
```

Dev headers authenticate identity only. Tenant access still requires an active membership in `LimnopulseDomain`.

## Telemetry Reads

Telemetry is read only through the `/v2` routes of [P2 Canonical Telemetry](#p2-canonical-telemetry); `/v1` has no telemetry route.

The API checks active tenant membership before querying InfluxDB. Clients never access InfluxDB directly.

## Alert Rules

Phase 3A exposes tenant-scoped rule configuration:

```text
GET   /v1/tenants/{tenant_id}/alert-rules
POST  /v1/tenants/{tenant_id}/alert-rules
PATCH /v1/tenants/{tenant_id}/alert-rules/{rule_id}
POST  /v1/tenants/{tenant_id}/alert-rules/{rule_id}/replace
```

All active tenant roles may list rules. Only owner and admin roles may create, patch, or replace them. Creation validates that the asset exists and that an optional component is currently deployed on that asset. `metric_key` must be in the metric catalog, and a `device.*` metric key requires a `component_id`.

Example creation body:

```json
{
  "asset_id": "ast_001",
  "component_id": "cmp_001",
  "metric_key": "water.dissolved_oxygen",
  "name": "Low dissolved oxygen",
  "operator": "<",
  "threshold": 5.0,
  "aggregation": "min",
  "window": "5m",
  "duration": "3m",
  "severity": "critical",
  "channels": ["email", "telegram"],
  "cooldown_seconds": 1800,
  "enabled": true
}
```

PATCH accepts `expected_version` plus at least one mutable field. Tenant, asset, optional component, and metric key form the semantic identity and cannot be patched. To change identity, call `/replace` with a complete replacement body, `expected_version`, and an `Idempotency-Key` header between 8 and 128 characters. The same key and payload replays the result for 24 hours; reusing the key with another payload returns `409`.

Phase 3B evaluates rules and transactionally stores opening and recovery
outboxes. Phase 3C-A relays eligible email outboxes to SQS and delivers them
through SES. Phase 3C-B adds verified Telegram binding and a separate Telegram
queue/worker without changing the email delivery contract.

## Alert Events and Evaluation

Phase 3B exposes durable incident reads and administrative transitions:

```text
GET  /v1/tenants/{tenant_id}/alert-events
GET  /v1/tenants/{tenant_id}/alert-events/{event_id}
POST /v1/tenants/{tenant_id}/alert-events/{event_id}/acknowledge
POST /v1/tenants/{tenant_id}/alert-events/{event_id}/resolve
```

All tenant roles may read. Members, admins and owners may acknowledge; only
admins and owners may manually resolve. Mutations require `expected_version`.

Run one local evaluation after initializing DynamoDB and telemetry:

```bash
scripts/dev/run_worker.sh alert-evaluator run
```

`scripts/dev/run_worker.sh <role>` builds `cmd/<role>` with the Go toolchain and runs it
with the local settings in `scripts/dev/workers/<role>.env`, which point at the
emulators' host ports; a variable already set in your shell wins. Compose runs no Go
worker (ADR-020): production runs the same executables from the `go-workers` image as
Kubernetes CronJobs and Deployments (epic #180).

The process exits after the owned work is complete. In production a CronJob
starts it every 60 seconds.
See [Phase 3B evaluator operations](docs/alert-evaluator-phase-3b.md) for replay,
sharding, schedule backfill, scheduler examples, exit codes and metrics.
Before switching consumers to the active-alert index, follow the tenant-by-tenant
rollout in [active-alert index operations](docs/alert-active-index-rollout.md).

## Email Notifications

Phase 3C-A adds a one-shot notification relay plus the continuous email worker and
SES feedback worker, each its own process (ADR-020). For a deterministic local run,
initialize DynamoDB, start the fake email worker and the feedback worker (each in its
own terminal), and invoke the relay:

```bash
docker compose up -d dynamodb-local elasticmq
python scripts/dev/init_dynamodb.py
scripts/dev/run_worker.sh email-worker
scripts/dev/run_worker.sh ses-feedback-worker
scripts/dev/run_worker.sh notification-relay
```

The local email worker uses a fake successful sender; it never contacts SES. The
relay has no loop; in production a CronJob starts it every 60 seconds. DynamoDB holds
the authoritative delivery and attempt state, while SQS remains an at-least-once
transport. Phase 3C-A adds no public Delivery or Attempt API.

See [Phase 3C-A notification operations](docs/notifications-phase-3c-a.md) for
cloud rollout order, relay backfill, SES prerequisites, replay, metrics, DLQ
recovery, rollback and PII limits.

## Telegram Notifications

Phase 3C-B keeps Telegram enrollment in FastAPI and delivery in its own Go
worker. The public `POST /webhooks/telegram` route authenticates Telegram with
`X-Telegram-Bot-Api-Secret-Token`; it does not use Cognito and does not enable a
preference. `/start <token>` only verifies the separate binding. Issuing the
one-time token and changing `telegram_enabled` remain tenant-scoped,
Cognito-authenticated operations with active membership checks.
Hosted FastAPI requires an environment-specific `TELEGRAM_BOT_USERNAME`; the
`limnopulse_local_bot` default is accepted only in local and test environments.

```text
GET    /v1/tenants/{tenant_id}/me/telegram-binding
POST   /v1/tenants/{tenant_id}/me/telegram-binding-token
DELETE /v1/tenants/{tenant_id}/me/telegram-binding
POST   /webhooks/telegram
```

For local delivery, start the WireMock Bot API and the emulators, then the dedicated
queue consumer (in its own terminal) and the relay:

```bash
docker compose --profile notifications up -d \
  redis dynamodb-local elasticmq telegram-bot-api-fake
scripts/dev/run_worker.sh telegram-worker
scripts/dev/run_worker.sh notification-relay
```

DynamoDB owns binding, destination, preferences, deliveries, attempts and
idempotency. Redis is only a fail-closed Telegram rate limiter. Telegram jobs
contain no chat ID or rendered message, and Telegram jobs never enter the email
queue. See [Phase 3C-B Telegram operations](docs/notifications-phase-3c-b.md)
for secrets, backfill, rollout, rollback, retry semantics and DLQ handling.

## M1 v2 Domain API

The M1 `/v2` domain API is always mounted, and `/v1` Pond/Device writes always dual-write to v2 records and lazily provision them; `/v1` reads stay on the legacy `POND#`/`DEVICE#` rows. A `/v1` device create or patch without a `pond_id` returns `409`. `/v1` Pond responses carry `asset_id`, and Device responses `default_component_id`.

The M1 route groups:

```text
GET/POST  /v2/tenants/{tenant_id}/sites
GET/PATCH /v2/tenants/{tenant_id}/sites/{site_id}
GET/POST  /v2/tenants/{tenant_id}/assets
GET/PATCH /v2/tenants/{tenant_id}/assets/{asset_id}
GET/POST  /v2/tenants/{tenant_id}/devices
GET/PATCH /v2/tenants/{tenant_id}/devices/{device_id}
GET/POST  /v2/tenants/{tenant_id}/devices/{device_id}/components
GET/POST  /v2/tenants/{tenant_id}/devices/{device_id}/integrations
GET/PATCH /v2/tenants/{tenant_id}/components/{component_id}
GET/POST  /v2/tenants/{tenant_id}/components/{component_id}/capabilities
GET/POST  /v2/tenants/{tenant_id}/integration-accounts
GET/POST  /v2/tenants/{tenant_id}/deployments
POST      /v2/tenants/{tenant_id}/deployments/{deployment_id}/end
```

`/v2` also mounts the four P2 telemetry routes (see [P2 Canonical Telemetry](#p2-canonical-telemetry)) and the five device credential routes of the [AWS IoT direct adapter](#v4-p5-aws-iot-direct-adapter). There are no health, calibration, billing, notification-destination or device command routes.

## P2 Canonical Telemetry

P2 adds canonical metric observations in the InfluxDB `observation_numeric` measurement (in the existing `INFLUXDB_BUCKET_RAW` bucket) and an ack-safe normalizer pipeline. It is the only telemetry model. Four tenant routes read it, each requiring tenant membership with a read role:

```text
GET /v2/tenants/{tenant_id}/metric-definitions
GET /v2/tenants/{tenant_id}/observations
GET /v2/tenants/{tenant_id}/observations/latest
GET /v2/tenants/{tenant_id}/observations/summary
```

The dev CLI `scripts/dev/ingest_reading_v2.py` writes one batch through the pipeline. It builds the trusted source context from its arguments only; a tenant, pond or device in the payload is never authority. `--file` holds `{"observations": [...]}`, each item a source observation with its `component_id`:

```bash
python scripts/dev/ingest_reading_v2.py --tenant tnt_local_001 --device local-device-001 \
  --file batch.json
```

It uses the DynamoDB-backed M1 repositories and the configured InfluxDB, and prints one JSON object of counts (no secrets). Exit codes: `0` nothing quarantined, `2` anything quarantined, `1` any error (nothing reported as written; ingest again).

## V4 P3 Telemetry Ingest Worker

Devices send telemetry only through AWS IoT Core ([ADR-022](docs/adr/ADR-022-iot-core-is-the-only-device-ingress.md)). The IoT telemetry Rule puts each publish on the telemetry Kinesis stream as `provider-ingress@1`, keyed by the device integration id. Firehose archives the stream to S3, and the `telemetry-stream` job, a self-hosted PyFlink job, drains it into `observation_numeric` ([ADR-023](docs/adr/ADR-023-telemetry-streams-through-kinesis-and-flink.md)). The HTTPS ingress of the original P3 rollout is removed. The stream also carries `telemetry-ingress@1` envelopes, but only from the operator quarantine replay; the job rejects any other one.

| Setting | Default | Effect |
|---|---|---|
| `telemetry_ingress` | `false` | OpenTofu variable that creates the stream, the Firehose archive and its bucket, the job's IAM user and alarms, and every AWS IoT resource. |
| `TELEMETRY_STREAM_ARN` | empty | The telemetry stream the job reads. `KINESIS_ENDPOINT_URL` selects kinesis-mock locally. |
| `TELEMETRY_ARCHIVE_BUCKET` | empty | The archive bucket. The job writes dead letters under `deadletter/`; the replay CLI reads `raw/`. `S3_ENDPOINT_URL` selects the S3 emulator locally. |

The API mounts the two integration-lifecycle status routes (owner/admin) and never an `/ingest` route. With the five P5 device credential routes, it mounts 60 tenant routes in all (24 `/v1`, 36 `/v2`).

**Job.** The `telemetry-stream` compose service (profile `ingestion`) runs its own image, `Dockerfile.telemetry-stream`, built from `packages/stream` (`limnopulse_stream`, with its own lock) with a Java 21 runtime and the checksummed Kinesis connector jar. Its entrypoint is `python -m limnopulse_stream`. The job runs in a local Flink mini-cluster with parallelism 1. It keys records by device integration, retries a failing device in order with backoff, and dead-letters a record once the retry budget is spent. It checkpoints every 60 s and only after the effects are durable, and resumes from its newest retained checkpoint on restart. It exits 78 (a configuration error) unless `TELEMETRY_STREAM_ARN` is set. It exits 0 after a stop signal and 1 when the Flink job fails or stops on its own (ADR-020 exit codes). In production it runs as the dedicated `telemetry_stream` IAM user with its own InfluxDB write token, never the API keys.

Local rehearsal (the runners `scripts/dev/run_local_kinesis.sh`, `run_local_s3.sh`, `run_local_dynamodb.sh` and `run_local_influxd.sh` work too):

```bash
docker compose --profile ingestion up -d kinesis-mock s3-emulator s3-emulator-bucket dynamodb-local influxdb
python scripts/dev/init_dynamodb.py && python scripts/dev/seed_local.py
python -m scripts.migrations.m1_backfill_default_site_assets --tenant tnt_local_001 --apply
python scripts/dev/seed_ingest_local.py   # prints the device_integration_id
docker compose --profile ingestion up telemetry-stream
KINESIS_ENDPOINT_URL=http://localhost:4568 python scripts/dev/sensor_sim.py \
  --device-integration-id <device_integration_id> --start now --stream-name lp-local-telemetry
```

`scripts/dev/seed_ingest_local.py` creates an active `mqtt_direct` IntegrationAccount, an active DeviceIntegration for `local-device-001` and an enabled certificate binding whose fingerprint is the one the sensor simulator signs with. The simulator puts what the IoT telemetry Rule would put, so the local path skips only AWS IoT Core itself.

In production the job is the `telemetry-stream` Deployment (`Recreate`, one replica, its checkpoints on a persistent volume): a crash or an exit 78 restarts the pod, and its exec probe runs `python -m limnopulse_stream healthcheck` against the liveness stamp. The supervisor marks the stamp while the Flink job is running, and the probe fails after 180 s without a mark at the defaults. The iterator-age alarm still covers a job that is not consuming.

**Rollback:** set the `telemetry-stream` replicas to 0 in `limnopulse-gitops`. Records stay in the stream for 24 h and in the S3 archive for 365 days, and the job resumes from its checkpoint when it runs again. Alarms, the dead-letter, replay and quarantine drills, checkpoint restore, decommissioning and rollback are in the [telemetry ingest runbook](docs/runbooks/telemetry-ingest.md).

## V4 P5 AWS IoT Direct Adapter

P5 adds AWS IoT as an integration adapter (ADR-001): its thing, certificate and policy names stay in integration records, never on a Device. Devices enroll with a CSR, so LimnoPulse never sees a private key. It is the only device ingress (ADR-022): OpenTofu creates the IoT rules, the device policy, the provisioning queues and the `aws_iot_provisioning` IAM user while `telemetry_ingress` is true, and production runs the worker while its replica count in `limnopulse-gitops` is above zero.

Owners and admins enroll and rotate credentials. Every tenant role reads credentials and commands; only owners and admins read the audit events:

```text
POST /v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials
GET  /v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials
POST /v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/credentials/{credential_id}/rotations
GET  /v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/provisioning-commands/{command_id}
GET  /v2/tenants/{tenant_id}/device-integrations/{device_integration_id}/audit-events
```

The API never calls AWS IoT: it records each enrollment, rotation or decommission and sends it as `provisioning-command@1` to the provisioning-commands queue. The `aws-iot-provisioning` Deployment (compose service `aws-iot-provisioning-worker`, profile `aws-iot`, locally) runs the `python-workers` image with the entrypoint `python -m limnopulse_workers.aws_iot_provisioning`, as the `aws_iot_provisioning` IAM user, and performs the AWS IoT calls. One IoT Rule puts what a device publishes on `lp/v2/<device_integration_id>/telemetry` and `/health` on the telemetry stream as `provider-ingress@1`, which the `telemetry-stream` job admits through the trusted mapping. A second Rule sends presence events to the device-connection-events queue, and the provisioning worker enables an issued credential once its device connects with that certificate.

| Setting | Default | Effect |
|---|---|---|
| `telemetry_ingress` | `false` | OpenTofu variable that creates every AWS IoT resource with the telemetry stream. |
| `aws-iot-provisioning` replicas | `1` in production | Production switch in `limnopulse-gitops`: the Deployment runs only while above zero. |
| `ENVIRONMENT_NAME` | `local` | Must equal the OpenTofu `environment` for the API and every worker, because thing names are `lp-<environment>-<device_integration_id>`. the API and workers refuse `local` under `APP_ENV=prod`. |
| `PROVISIONING_COMMANDS_QUEUE_URL` | empty | Read by the API and the worker. Required under `APP_ENV=prod`; locally, an empty value makes the API answer `503` to credential requests before writing anything. Set it to the `provisioning_commands_queue_url` output. |
| `DEVICE_CONNECTION_EVENTS_QUEUE_URL`, `AWS_IOT_DEVICE_POLICY_NAME`, `AWS_ACCOUNT_ID` | empty | The worker's presence queue, the device policy name and the account id, from the OpenTofu outputs. |
| `AWS_IOT_PROVISIONING_AWS_ACCESS_KEY_ID`, `AWS_IOT_PROVISIONING_AWS_SECRET_ACCESS_KEY` | empty | The worker's own access key, interpolated into its environment only, never the API keys. |

## Cloud Infrastructure

The OpenTofu module lives in `limnopulse-infra/opentofu`. It reads nothing from
this repository at plan time. Its CI checks the grants, queues, SES routing, IoT
rules and device policy against the vectors in `testdata/infra/`, which
`uv run python -m scripts.dev.export_infra_contract` regenerates and
`--check` verifies. A change that adds a DynamoDB write, a queue setting or a
provisioning call regenerates the vectors here; the matching grant lands in
`limnopulse-infra`.

## Tests

```bash
make verify
```

`make verify` runs the Python and Go suites (`python -m pytest -q`, `go test -race ./...`),
the OpenTofu and Compose checks, lint and the formal checks. The other blocking gates
(`make typecheck`, `make go-lint`, `make deadcode`, `make deps`, the integration gates and
the frontend checks) are listed in [docs/verification.md](docs/verification.md).
[AGENTS.md](AGENTS.md) lists the engineering practices every change follows.

The multiprocess notification suite is opt-in because it requires healthy local
DynamoDB, ElasticMQ, Redis and WireMock services:

```bash
RUN_NOTIFICATION_INTEGRATION=1 \
  python -m pytest -q tests/integration/test_notifications_local.py
```

## Frontend React

As sete telas do LimnoPulse ficam em [`frontend/`](frontend/README.md), com Vite na porta 3000 e proxy `/v1` e `/v2` para a API. Consulte o README do frontend para Cognito, modo local, onboarding, leads/CSV, métricas agregadas, testes e publicação na mesma origem. Relatório visual em [`artifacts/visual/index.html`](artifacts/visual/index.html). Nenhum deploy ou cobrança faz parte desta entrega.
