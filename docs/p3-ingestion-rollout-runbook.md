# P3 Ingestion Rollout Runbook

This runbook turns on the V4 P3 generic HTTPS ingress, `POST /ingest/v2/observations` → SQS →
telemetry ingest worker → `observation_numeric`, in a shared environment. It also covers the
operator drills, credential and decommissioning procedures, rollback, and the actions that only
the repository owner may take. P3 ships dark: every step below is an explicit, reversible change
made by a person, and nothing here runs on its own. The P3 plan is
`docs/superpowers/plans/2026-10-30-limnopulse-v4-p3-ingress-integration.md` (Epic #15).

## Preconditions

- **Release gate.** G1–G14 are green on `main` (see [Acceptance matrix](#acceptance-matrix)):
  `make verify-python`, `make verify-go`, `make verify-influx` and `make verify-ingestion` against
  ElasticMQ, DynamoDB Local and InfluxDB 2.7.11. The G7 DLQ drill and the G8 quarantine drill were rehearsed locally on
  real services and are recorded on #103.
- **Production runs the P3 release.** The VPS has no clone of this repository
  ([VPS bootstrap runbook](../ops/vps/README.md)), so merging changes nothing there. Before step 1:
  back up `/opt/limnopulse/compose.production.yaml` and copy the current one over; reinstall
  `ops/vps/limnopulse-deploy.sh` as `/usr/local/bin/limnopulse-deploy` (its recovery fixes apply only
  once installed); then promote a `main-<sha>` tag at or after P3-10 through `deploy.yml` with every
  switch off, and confirm the `/v1` OpenAPI is unchanged. A failed promotion restores the previous
  image tag but not the compose file, so restore the compose backup by hand.
- **Dark by default.** P3 ships dark: with every switch off, the API behaves exactly as before P3, and nothing
  produces canonical telemetry in production (D16). The `/v1` OpenAPI is identical in every switch
  combination (G13).
- **Queue properties (§21.2), provisioned by OpenTofu `ingestion_queues.tf`** behind the
  `telemetry_ingress` variable:
  - `limnopulse-telemetry-ingress` (standard queue): SSE (SQS-managed), 4 days retention, 60 s
    visibility, 20 s long poll, redrive to the DLQ after `maxReceiveCount` 8 receives;
  - `limnopulse-telemetry-ingress-dlq`: SSE, 14 days retention, so the DLQ outlives the source queue
    (DLQ expiry counts from the original enqueue);
  - both queues deny non-TLS access (`aws:SecureTransport`);
  - message bodies are the versioned `telemetry-ingress@1` envelope (schema attribute `schema`), made
    of opaque ids only: never a token, an `Idempotency-Key`, an `Authorization` header or a raw
    `external_device_id`;
  - least privilege: the `ingress` IAM user may only send to the source queue, and the API holds
    no grant on it (while `aws_iot` is on, the AWS IoT telemetry Rule's role sends to it too); the
    worker runs as its own `telemetry_ingest` IAM user (receive, delete, change visibility and read
    the attributes of the source queue; `ConditionCheckItem`, `GetItem`, `PutItem`, `Query` and
    `UpdateItem` on the domain table, without a leading-key condition); the operator policy (`<project>-<env>-telemetry-ingress-operator`,
    attached to no principal by default) covers DLQ redrive and quarantine reconciliation.
- **Alarms** exist and route to an on-call target: they publish to the module's KMS-encrypted SNS
  topic (output `telemetry_ingress_alarm_topic_arn`), `telemetry_ingress_alarm_email` subscribes the
  on-call mailbox, and `telemetry_ingress_alarm_actions` adds extra ARNs. The subscription stays
  `PendingConfirmation` until the recipient confirms the email AWS sends; confirm it before step 2.
  See [Alarms and deadlines](#alarms-and-deadlines).

## Enablement order

Each step is a separate change. Verify each one before moving to the next.

1. **Infrastructure flag.** Set the OpenTofu variable `telemetry_ingress` to `true` and apply
   (`tofu plan` / `tofu apply`). This creates the two queues, the alarms, the operator policy and the
   dedicated worker and ingress IAM users. Record the outputs `telemetry_ingress_queue_url`,
   `telemetry_ingress_dlq_url`, `telemetry_ingest_iam_user_name` and `ingress_iam_user_name`.
2. **Worker.** Create the worker's credentials (see [Production environment](#production-environment)),
   set `TELEMETRY_INGEST_WORKER_ENABLED` to `true` and `SQS_TELEMETRY_INGRESS_QUEUE_URL`, and start the
   `telemetry-ingest-worker` service with the `ingestion` profile. It runs as its own principal, the
   `telemetry_ingest` IAM user, never the API or the shared `workers` user. It refuses to start
   (exit 78, a configuration error: the container parks) without a queue. Confirm it logs `telemetry ingest worker started`,
   `docker compose ps` shows it `healthy`, and the queue-age alarm stays green.
3. **Endpoint.** Reinstall the deploy script from `ops/vps/limnopulse-deploy.sh` as in
   `ops/vps/README.md` (step 7.2): the installed one predates the ingress and never starts it.
   Flip the switch only after a deploy of a release that publishes the ingress image has
   succeeded, so a rollback never returns to a tag without one. Replace the `api.limnopulse.com`
   block of the host Caddyfile with the one in `ops/vps/Caddyfile.limnopulse` (back up, validate
   and reload as in `ops/vps/README.md`, step 5), so `/ingest/*` goes to the ingress. Create the
   ingress credentials (see
   [Production environment](#production-environment)), set `INGRESS_ENABLED` to `true` and run the
   deploy, which then starts the `ingress` service with `--profile ingress` and waits for its health.
   It runs as its own principal, the `ingress` IAM user, never the API's, and it refuses to start
   without `SQS_TELEMETRY_INGRESS_QUEUE_URL`. Exactly `POST /ingest/v2/observations` and
   `GET /health` are served there; the five owner/admin tenant routes are always on the API.
4. **Pilot onboarding,** one pilot at a time: create the `https_direct` integration account, issue an
   ingest credential for it (the token is shown once), create the DeviceIntegration for the pilot
   device under that account, then move the account and the DeviceIntegration to `active` through the
   lifecycle routes. Hand the token to the pilot over a secure channel and watch the first
   `202` and the worker's `ingress_messages_total{outcome="processed"}`. Also watch
   `ingress_observations_total{result="accepted"}`: `processed` is logged for quarantined
   observations too. The production metrics are JSON log lines (`docker compose ... logs`), not a
   scrape endpoint.
   - **The pilot device needs a v2 Device with a Deployment.** A Device created through `/v1` gets
     one from the Pond/Device projection. A legacy `/v1` Device row without one gets it only when
     the M1 backfill runs for its tenant (dry run, `--apply`, idempotency rerun). The `scripts/`
     directory is not in the API image, so in production run `DefaultSiteAssetMigrator` from
     `limnopulse_api.migrations.default_site_asset` inside the `api` container. A projected or
     backfilled device keeps its legacy default Component, so the connector may omit
     `component_id`; a backfilled one is deployed from its `created_at`.
   - **A connector on the production host itself** (the simulated pilot in
     [`ops/vps/pilot-sim/`](../ops/vps/pilot-sim/README.md)) needs no hand-over: issue the credential
     with `IngestCredentialService.issue` inside the `api` container and redirect its stdout straight
     into a root-owned 0600 file (`umask 077`, `set -o noclobber`), so the token is never printed.
     Record the audit actor you used (for example `operator:pilot-onboarding`), because this path
     bypasses the route's membership check.
## Production environment

The production worker and the ingress get **no** `env_file`: compose interpolates every variable
from the shared `--env-file` sources (`docker compose --env-file .env --env-file .env.image -f
compose.production.yaml --profile ingestion up -d telemetry-ingest-worker`), so neither receives
the API-only secrets.

- **Worker principal.** Create an access key for the IAM user named by the OpenTofu output
  `telemetry_ingest_iam_user_name` and store it as `TELEMETRY_INGEST_AWS_ACCESS_KEY_ID` /
  `TELEMETRY_INGEST_AWS_SECRET_ACCESS_KEY` in `.env`. Never reuse the API keys. Pipe
  `aws iam create-access-key --user-name <user> --query 'AccessKey.[AccessKeyId,SecretAccessKey]' --output text`
  straight into the `.env` update on the host, so the secret never reaches a terminal or a log. Rotate
  the access key like any IAM key: create the second key, recreate the worker, then delete the old key.
- **Worker InfluxDB token.** Create a dedicated write token scoped to the raw bucket only
  (`influx auth create --org <org> --write-bucket <bucket_id> --description telemetry-ingest`) and
  store it as `TELEMETRY_INGEST_INFLUXDB_TOKEN`. Never use the bootstrap admin token or the API's
  token for the worker. In production the `influx` CLI runs inside the `influxdb` container
  (`docker compose ... exec -T influxdb`). Give the bootstrap admin token
  (`INFLUX_TOKEN=$DOCKER_INFLUXDB_INIT_ADMIN_TOKEN`) to those two commands only. Find the bucket id with
  `influx bucket list --org <org> --name <bucket> --hide-headers`. Create the token with `--json`, and
  write its `token` field straight into `.env` without printing it.
- **Ingress principal.** Create an access key for the IAM user named by the OpenTofu output
  `ingress_iam_user_name` and store it as `INGRESS_AWS_ACCESS_KEY_ID` /
  `INGRESS_AWS_SECRET_ACCESS_KEY` in `.env`, the same way as the worker's. Never reuse the API or
  worker keys.
- **Every interpolated name must be defined.** An empty interpolation is passed to the container as
  an empty string and overrides the Settings default. Outside `local`/`test` the worker refuses to
  start with exit 78 when its AWS keys or InfluxDB token are empty, so a missing variable fails fast
  (the container parks; see **Park on 78**) instead of polling forever. Define each of these in the production `.env`, never in `.env.image`:
  every promotion through the deploy script rewrites `.env.image` with `IMAGE_TAG` alone, so anything
  else there is gone after the next deploy:

  | Variable | Value |
  |---|---|
  | `IMAGE_TAG` | the deployed image, the same as the API (written to `.env.image` by the deploy script) |
  | `APP_ENV`, `AUTH_MODE` | as for the API |
  | `ENVIRONMENT_NAME` | the OpenTofu `environment` (default `cloud`); required, and the worker exits 78 under `APP_ENV=prod` while it is `local` |
  | `AWS_REGION` | the queues' region |
  | `TELEMETRY_INGEST_AWS_ACCESS_KEY_ID`, `TELEMETRY_INGEST_AWS_SECRET_ACCESS_KEY` | the `telemetry_ingest` user's access key |
  | `DYNAMODB_DOMAIN_TABLE`, `DYNAMODB_AUDIT_TABLE` | as for the API |
  | `SQS_TELEMETRY_INGRESS_QUEUE_URL` | output `telemetry_ingress_queue_url` |
  | `TELEMETRY_INGEST_INFLUXDB_TOKEN` | the worker write token |
  | `INFLUXDB_ORG`, `INFLUXDB_BUCKET_RAW` | as for the API |
  | `TELEMETRY_INGEST_WORKER_ENABLED` | `true` (step 2) |
  | `TELEMETRY_INGEST_WORKER_CONCURRENCY`, `TELEMETRY_INGEST_WORKER_MAX_MESSAGES`, `TELEMETRY_INGEST_WORKER_VISIBILITY_SECONDS`, `TELEMETRY_INGEST_PROCESSING_DEADLINE_SECONDS`, `TELEMETRY_INGEST_RETRY_BASE_SECONDS`, `TELEMETRY_INGEST_RETRY_CAP_SECONDS` | optional tuning; compose supplies the defaults (4, 10, 60, 45, 30, 900) when unset |

  The `ingress` service (profile `ingress`, edge alias `limnopulse-ingress`) interpolates:

  | Variable | Value |
  |---|---|
  | `APP_ENV`, `AWS_REGION`, `DYNAMODB_DOMAIN_TABLE`, `DYNAMODB_AUDIT_TABLE` | as for the API |
  | `INGRESS_AWS_ACCESS_KEY_ID`, `INGRESS_AWS_SECRET_ACCESS_KEY` | the `ingress` user's access key |
  | `SQS_TELEMETRY_INGRESS_QUEUE_URL` | output `telemetry_ingress_queue_url` |
  | `INGRESS_ENABLED` | `true` (step 3) |
  | `INGEST_RATE_LIMIT_PER_MINUTE`, `INGEST_RATE_LIMIT_BURST`, `INGEST_RATE_LIMITER_MAX_KEYS`, `INGEST_PREAUTH_RATE_LIMIT_PER_MINUTE`, `INGEST_PREAUTH_GLOBAL_PER_MINUTE` | optional tuning; compose supplies the defaults (120, 20, 10000, 60, 600) when unset |

- **One shared `.env`.** The API loads the same `.env` through its `env_file`, so every switch set
  there reaches the API the next time its container is recreated as well. The ingest route needs
  `INGRESS_ENABLED=true` and `SQS_TELEMETRY_INGRESS_QUEUE_URL`; operators running the CLIs also set
  `SQS_TELEMETRY_INGRESS_DLQ_URL`. The API also reads `ENVIRONMENT_NAME` and
  `PROVISIONING_COMMANDS_QUEUE_URL` from it. Set `ENVIRONMENT_NAME` to the OpenTofu `environment`
  before any deploy: compose refuses to render the `api` service without it, and the API refuses
  `local` under `APP_ENV=prod`. Keep `PROVISIONING_COMMANDS_QUEUE_URL` empty while `aws_iot` is off,
  so device credential requests fail with `503` before anything is written.
- **Applying a change: recreate, never just restart.** Compose sets a container's environment when it
  creates the container; `docker compose restart` keeps the old values. After editing `.env`,
  recreate the affected services with the production env files, for example
  `docker compose --env-file .env --env-file .env.image -f compose.production.yaml up -d api` and
  `docker compose --env-file .env --env-file .env.image -f compose.production.yaml --profile ingestion up -d telemetry-ingest-worker`
  or `docker compose --env-file .env --env-file .env.image -f compose.production.yaml --profile ingress up -d ingress`.
  Confirm the new value took effect (the ingress health, or the worker's start log) before the next step.
- **`stop_grace_period`.** The worker's `stop_grace_period` (90 s in both compose files) must exceed
  drain + wait + 5 s (A47): `TELEMETRY_INGEST_DRAIN_SECONDS` 30 + `TELEMETRY_INGEST_WORKER_WAIT_SECONDS`
  20 + the 5 s poll grace, more than 55 s at the defaults. SIGTERM first finishes the in-flight long
  poll, then drains; a shorter grace lets Docker's SIGKILL cut the drain short. Keep some headroom for
  a boto3 call still in flight (`shutdown_call_budget_seconds(settings)` in
  `limnopulse_workers/telemetry_ingest.py`, 28 s at the defaults).
  `TELEMETRY_INGEST_DRAIN_SECONDS` and `TELEMETRY_INGEST_WORKER_WAIT_SECONDS` are not interpolated
  into the worker's environment in either compose file (it has no `env_file`), so setting them in
  `.env` has no effect: changing either needs a compose change, made together with the grace.
- **Restart policy (ADR-020).** The worker restarts `unless-stopped`, so it comes back after a
  crash, a stall, a Docker daemon restart or a host reboot. Every deploy passes
  `--profile ingestion` and waits for the worker's health while `TELEMETRY_INGEST_WORKER_ENABLED=true`,
  so a promotion or a rollback moves the ingress (producer) and the worker (consumer) to the same
  tag. While the switch is off, the deploy stops and removes the worker instead of starting it or
  waiting for it. The ingress follows the same rule with `--profile ingress` and `INGRESS_ENABLED`;
  while it is off, Caddy answers `502` on `/ingest/*`. This supersedes the P3 plan's bounded `on-failure` restart (D7) and its opt-in
  start (D21).
- **Liveness and healthcheck.** The loop marks a liveness stamp
  (`/tmp/limnopulse-telemetry-ingest.liveness`) at the top of every turn and after every receive,
  and every 5 s while all permits are busy. A watchdog thread exits 1 when no mark comes for the
  stall threshold: the worst legitimate message lifetime, the processing deadline + one 10 s
  InfluxDB write + an awaited heartbeat + the final action (45 + 10 + 28 + 28 = 111 s at the
  defaults, `stall_after_seconds(settings)`). Once the oldest in-flight message has held its
  permit past the threshold while all permits are busy, the busy marks stop too, so a worker whose
  permits stay wedged exits 1 within up to 2 × the threshold (about 222 s at the defaults). The
  compose healthcheck, `python -m limnopulse_workers.telemetry_ingest healthcheck`, exits 1
  once the stamp is older than the threshold. SIGTERM disarms the watchdog, so the A47 drain and
  the 90 s grace above are unchanged.
- **Park on 78.** A configuration error exits 78: an empty queue URL, empty own credentials or an
  invalid setting. Docker cannot skip a restart for one exit code, so the
  entrypoint's shell guard keeps the container up but idle (`sleep infinity`) instead: Docker never
  restarts it on 78, it parks again after a reboot, and with no stamp its healthcheck reports it
  `unhealthy`, which fails the deploy health gate. Read the refusal in its log
  (`refused to start: ...`), fix `.env`, and recreate it with the profile.

## Alarms and deadlines

| Alarm | Fires when | First response |
|---|---|---|
| `<project>-<env>-telemetry-ingress-age` (queue age) | the oldest message is older than `telemetry_ingress_age_alarm_threshold_seconds` (default 300 s) | is the worker running and `healthy`? A stopped or parked (exit 78) worker is the usual cause: read its log, fix the cause and bring it back with `up -d` and the profile |
| `<project>-<env>-telemetry-ingress-depth` | more than `telemetry_ingress_depth_alarm_threshold` (default 1000) visible messages for 5 minutes | worker throughput or an outage; check `ingress_messages_total{outcome="retry"}` by category |
| `<project>-<env>-telemetry-ingress-dlq` | the DLQ is not empty | run the [DLQ drill](#dlq-drill) |

- **Outage-to-DLQ timing.** A retryable failure (an InfluxDB or DynamoDB outage) backs off with full
  jitter: `backoff(n) = ceil(random() * min(cap, base * 2^(n-1)))` with base 30 s and cap 900 s.
  After `maxReceiveCount` is 8 receives SQS moves the message to the DLQ, so an outage longer than
  roughly 20–45 minutes moves the backlog to the DLQ. That is expected and loses nothing: recovery
  is the DLQ redrive drill, alerted by the DLQ alarm. A permanent failure (an invalid envelope, a
  forged envelope) is retried every 60 s until it reaches the DLQ.
- **Reconciliation deadline: 14 days.** Data that already got a `202` and then failed ends up in
  one of two places, each kept for 14 days: a message that kept failing (an outage, an invalid or
  forged body) in the DLQ (14 days minus the time spent in the source queue), and a quarantined or
  fenced observation in the quarantine rows (TTL 14 days). A message waiting for a stopped worker
  stays only 4 days in the source queue. Reconcile (redrive, replay or dismiss) within 14 days of the original
  request; after that the data is gone for good.

## DLQ drill

Rehearsed end to end on real services by G7,
`tests/ingestion/test_p3_acceptance_ingestion.py::test_gate7_influx_outage_reaches_the_dlq_and_redrive_reproduces_the_baseline`:
an InfluxDB outage after acceptance moves the messages to the DLQ without deleting them, and after
the redrive the worker reproduces the exact point set of the no-fault baseline. The
drill ran locally against ElasticMQ, DynamoDB Local and InfluxDB 2.7.11 (recorded on #103).

**Rehearsing it in an environment** needs messages in the DLQ. An empty
DLQ proves nothing. To fail only the worker, recreate it with an invalid InfluxDB token, which
leaves InfluxDB and the API untouched. The shell value wins over `--env-file` in compose
interpolation:
`TELEMETRY_INGEST_INFLUXDB_TOKEN=drill-invalid docker compose --env-file .env --env-file .env.image -f compose.production.yaml --profile ingestion up -d telemetry-ingest-worker`.

- **Why it reaches the DLQ.** InfluxDB answers `401`, which is classified `write_permanent`. A
  permanent failure keeps the message and only hides it for 60 s. After `maxReceiveCount` (8)
  receives, about 8 minutes, SQS moves it to the DLQ, and the DLQ alarm fires.
- **What to send.** Send a few batches while the worker is failing, and note their `ingress_id`s
  and `observed_at`s.
- **Restore before redriving.** Recreate the worker without the override, then run the steps below.

Run from an operator checkout with the operator policy's credentials, `SQS_TELEMETRY_INGRESS_QUEUE_URL`
and `SQS_TELEMETRY_INGRESS_DLQ_URL` set. `sample` only reads and releases; `redrive` is a dry run
unless `--apply` is given, and nothing touches the DLQ unless an operator runs a subcommand (there is no automatic DLQ consumer).

1. **Sample.** Print metadata (message id, receive count, `sent_at`, a diagnosis of the body as a
   `telemetry-ingress@1` envelope) for up to 10 messages; it never prints a body and releases every
   message it saw:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_dlq sample --limit 10
```

2. **Diagnose.** Fix the cause before redriving: an InfluxDB or DynamoDB outage is over, a worker
   bug is fixed and deployed, or a deferred DeviceIntegration, account or Device is active again. Bodies that fail to parse (`envelope_invalid`) or are forged will fail again.
   `redrive` has no filter: it moves every message it receives, up to `--max`. A redriven bad body
   cycles back to the DLQ after about 8 × 60 s as a new message, so its 14-day expiry restarts. When
   such bodies are present, redrive deliberately with a small `--max`, and expect them back.
3. **Dry run.** Count what a redrive would move:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_dlq redrive --max 100
```

4. **Redrive.** Send each raw body back to the source queue byte for byte, then delete it from the
   DLQ (a duplicate is safe: points are idempotent by `event_id` and state marks are monotone):

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_dlq redrive --max 100 --apply
```

5. **Verify.** The DLQ alarm clears, `ingress_dlq_redriven_total{result="redriven"}` matches the
   summary, and the worker reports `ingress_messages_total{outcome="processed"}`. Exit code 3 means a
   partial redrive: rerun after checking the failures. A dry run also exits 3 when it stops midway
   after it has seen messages. The summary then carries an `error` category (`queue_unavailable` or
   `unexpected`) next to the counts so far. A Ctrl-C after it has seen messages prints that summary
   with the `error` category `interrupted` and still exits by the interrupt.

## Quarantine reconciliation drill

Rehearsed end to end on real services by G8,
`tests/ingestion/test_p3_acceptance_ingestion.py::test_gate8_unresolved_deployment_is_quarantined_then_replayed_into_event_time`:
a `deployment_unresolved` observation is persisted before its message is deleted, connector health is
marked, the operator adds the covering Deployment and replays, and the point lands in the event-time
Deployment with the `replay` flag, the first `received_at`, the original versions and the same
`event_id`. The drill ran locally against real services (recorded on #103).

Quarantine rows live 14 days. `replay` and `dismiss` are a dry run unless `--apply` is given.

1. **List** the open rows of a tenant (add `--reason deployment_unresolved` to filter, `--after` to
   page, `--show-excerpt` only when the observation itself is needed):

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_quarantine list --tenant <tenant_id>
uv run --locked python -m limnopulse_workers.admin.telemetry_quarantine health --tenant <tenant_id> --account <integration_account_id>
```

2. **Fix the cause.** For `deployment_unresolved`, create the Deployment that covered the event time
   (through `/v2`). Fenced rows (`fenced_<reason>`) are not replayable in practice: a decommissioned
   DeviceIntegration, a revoked account and a decommissioned Device are terminal states with no
   lifecycle transition back, and a replay keeps the original account and DeviceIntegration ids, so
   it would be fenced again (a replacement DeviceIntegration does not help). Dismiss fenced rows, or
   recover them only through a separately approved procedure; mismatch and unresolved-identity rows
   come from forged or corrupted envelopes and are dismissed after investigation.
3. **Replay** (dry run, then apply). One new `telemetry-ingress@1` envelope is sent per
   `(ingress_id, device_integration_id)` group, with `replay=true`, `replay_of` the original
   ingress id, the first `received_at`, the stored mapping versions and the stored observations;
   rows become `replayed` only after the send succeeded. A replay never moves ingest state:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_quarantine replay --tenant <tenant_id> --entry <entry_key>
uv run --locked python -m limnopulse_workers.admin.telemetry_quarantine replay --tenant <tenant_id> --entry <entry_key> --apply
```

4. **Dismiss** rows that must not be replayed (they become `dismissed`; both states are terminal):

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_quarantine dismiss --tenant <tenant_id> --entry <entry_key> --apply
```

- **Reruns.** The replay id is derived from the group's entry keys, so a rerun after a crash before
  any row was marked reuses the same replay id. After a partial mark (exit code 3: each row is
  marked on its own, and some rows of the group failed with a conflict or a store error), a rerun
  skips the rows already `replayed` and its group has different entry keys, so it gets a new replay
  id (P3-09, see #116). A rerun with the same `--entry` list reports the skipped rows as `not_open`
  and therefore exits 3 even when everything it attempted succeeded; check the per-entry lines. The observations
  that were already sent may be written twice; that is safe because points are idempotent by
  `event_id`.

## Credentials

- **Issue.** Owners and admins issue a credential through
  `POST /v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/ingest-credentials`, for
  an `https_direct` account that is `pending` or `active`. The token is returned exactly once, with
  `Cache-Control: no-store` and `Pragma: no-cache`; only its digest and an 8-character fingerprint are
  stored. Each issue and revoke writes one audit item.
- **Two slots.** An account holds at most two active credentials (two slots).
- **Rotation.** Issue the second credential, deploy it to the connector, confirm traffic on the new
  fingerprint, then revoke the old credential. Never revoke the only active credential of a live
  connector.
- **Revocation** is immediate and terminal: the next request with that token gets `401`, and the slot
  is freed. Revoking a credential does not fence data already queued; to fence queued data, revoke the
  IntegrationAccount or decommission the DeviceIntegration.
- **Lost issuance.** Issuance takes no `Idempotency-Key` and the token is never stored, so a lost
  issuance response still uses up a slot. List the account's credentials, find the one nobody
  received (by creation time and fingerprint), and revoke it.

## Decommissioning

- **DeviceIntegration.** Decommissioning a DeviceIntegration stops new admissions (`403`) and fences
  queued messages: they are persisted as `fenced_integration_decommissioned` rows (replayable in
  form, D9, but a replay is fenced again, so they are dismissed) plus a
  summary row, then deleted. The external identity stays claimed (D22): the `EXTERNAL_ID` row keeps
  `status=decommissioned`, so the same external device id cannot be re-claimed in P3.
- **IntegrationAccount.** Revoking the account fences its queued messages
  (`fenced_account_revoked`) and new requests get `401`.
- **Suspended Device.** A Device that is `suspended` or `provisioning` (or a DeviceIntegration or
  account in `error` or `pending`) is a temporary fence: its messages are retried with backoff and
  processed once it is active again, or reach the DLQ after `maxReceiveCount`.
- **DeviceIntegrations created before P3-04 (D22).** Under an `https_direct` account they carry the
  M1 global identity hash, never resolve, and admission fails closed with `403`. Re-create them: create
  a new DeviceIntegration for the device under the account (it gets the account-scoped hash) and
  decommission the old one.

## Rollback

Rollback follows §24: stop the pilots, disable the endpoint, retain the queued messages.

1. **Stop the pilots,** so they stop calling the HTTPS endpoint.
2. **Disable the endpoint:** set `INGRESS_ENABLED=false` and remove the ingress
   (`--profile ingress rm --stop --force ingress`); later deploys keep it removed. New requests get
   `502` from Caddy; everything already accepted stays queued.
3. **Let the worker drain** the source queue (queue depth and age back to zero), unless the worker
   itself is the reason for the rollback.
4. **Stop the worker:** stop the `ingestion` profile and set `TELEMETRY_INGEST_WORKER_ENABLED=false`.
   Unprocessed messages simply stay on the queue or the DLQ. Since ADR-020 a deploy removes the
   worker while `TELEMETRY_INGEST_WORKER_ENABLED` is off, so later deploys neither start nor wait for
   it. Turn the switch back on only once the worker can run: an enabled worker that refuses its
   configuration (exit 78) parks and stays `unhealthy`, so a deploy fails its health gate.
5. **Retain the queues.** Never purge the source queue or the DLQ, and keep `telemetry_ingress = true`:
   accepted data stays recoverable for 4 days in the source queue and 14 days in the DLQ, and
   quarantine rows for 14 days. Turning the worker back on resumes processing.

No data deletion is needed: `observation_numeric` points are idempotent if the same messages are
processed later.

## Owner actions

Agents do not change production. These are owner actions, recorded on #15:

- **Production switch flips.** `telemetry_ingress` in OpenTofu, `TELEMETRY_INGEST_WORKER_ENABLED`
  and `INGRESS_ENABLED` in production, the Caddy route for `/ingest/*`, reinstalling the deploy
  script, and pilot onboarding. P3 exits with enablement permitted
  (G1–G14 green, drills executed); the flips themselves are the owner's.
- **Required status checks.** Add the CI checks to the default-branch ruleset, with strict
  up-to-date branches and required thread resolution: `python`, `go`, `opentofu`, `compose`,
  `frontend`, `influx`, `ingestion`, `notifications`, `lint`, `typecheck`, `go-lint`, `formal`, `deadcode`, `deps` (from `verify.yml`) and `sonar`, plus the Trivy
  and build workflow jobs if wanted.

## ADR gate map

| ADR gate | Proof |
|---|---|
| ADR-001: queued ingest is fenced after decommission or revocation | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate9_terminal_fences_persist_rows_and_temporary_fences_retry` |
| ADR-006: quarantine persistence and connector-health marking; operator reconciliation | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate8_unresolved_deployment_is_quarantined_then_replayed_into_event_time` |
| ADR-006: device and component last-seen, duplicate and sequence gap/regression state | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate10_truth_table_vectors_hold_end_to_end`, `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate10_sequence_truth_table_end_to_end_and_marks_never_pass_the_first_receipt`; point-level flags **DEFERRED → #17** (D12) |
| ADR-006: current-health views from receive or ingest time | **DEFERRED → #17** (P6), from the P3 `INGEST_STATE` rows |
| ADR-007: durable SQS redrive after an InfluxDB outage, recovery without loss | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate7_influx_outage_reaches_the_dlq_and_redrive_reproduces_the_baseline` |
| ADR-016: accepted only after the durable SQS write | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate1_accepted_only_after_the_queue_write` |
| ADR-016: at-least-once replay is safe; `Idempotency-Key` retry creates no second observation | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate5_idempotent_retries_keep_the_first_received_at`, `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate6_redelivery_and_shuffling_converge_on_points_and_state` |
| ADR-016: authenticate before resolving; reject missing, invalid or mismatched credentials | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate2_every_bad_credential_or_account_is_401_and_revocation_is_immediate` |
| ADR-016: an IntegrationAccount cannot claim another tenant | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate3_no_cross_tenant_claim_and_forged_envelopes_are_fenced` |
| ADR-016: ownership only from the mapping | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate4_ownership_comes_only_from_the_mapping` |
| ADR-016: bounded payload and per-account rate limit before enqueue | `tests/contracts/test_p3_acceptance_gate.py::test_gate11_limits_reject_before_any_queue_admission`; entitlement enforcement **DEFERRED → #20** (P4; P3 ships the pre-enqueue hook) |
| ADR-016: DLQ redrive is tested | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate7_influx_outage_reaches_the_dlq_and_redrive_reproduces_the_baseline` |
| ADR-019: no correctness dependency on the optional cache | `tests/contracts/test_p3_acceptance_gate.py::test_gate14_no_scan_no_new_index_no_new_table_and_no_cache_dependency` |

## Acceptance matrix

| Gate | Requirement | Proof |
|---|---|---|
| G1 | accepted only after the queue write | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate1_accepted_only_after_the_queue_write` |
| G2 | authentication, immediate revocation | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate2_every_bad_credential_or_account_is_401_and_revocation_is_immediate` |
| G3 | no cross-tenant claim, forged envelopes fenced | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate3_no_cross_tenant_claim_and_forged_envelopes_are_fenced` |
| G4 | ownership only from the mapping | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate4_ownership_comes_only_from_the_mapping` |
| G5 | idempotency and the first-receipt `received_at` | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate5_idempotent_retries_keep_the_first_received_at` |
| G6 | redelivery and shuffling converge | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate6_redelivery_and_shuffling_converge_on_points_and_state` |
| G7 | durable DLQ redrive | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate7_influx_outage_reaches_the_dlq_and_redrive_reproduces_the_baseline` |
| G8 | quarantine and reconciliation | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate8_unresolved_deployment_is_quarantined_then_replayed_into_event_time`; current-health views DEFERRED → #17 |
| G9 | terminal and temporary fences | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate9_terminal_fences_persist_rows_and_temporary_fences_retry` |
| G10 | sequence truth table, marks never pass the first receipt | `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate10_truth_table_vectors_hold_end_to_end`, `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate10_sequence_truth_table_end_to_end_and_marks_never_pass_the_first_receipt`; point-level flags DEFERRED → #17 |
| G11 | limits | `tests/contracts/test_p3_acceptance_gate.py::test_gate11_limits_reject_before_any_queue_admission`, `tests/contracts/test_p3_acceptance_gate.py::test_gate11_envelope_size_guard_never_sends_an_oversized_message`; entitlement enforcement DEFERRED → #20 |
| G12 | closed metrics, no secret anywhere | `tests/contracts/test_p3_acceptance_gate.py::test_gate12_metrics_use_the_closed_name_and_label_sets`, `tests/ingestion/test_p3_acceptance_ingestion.py::test_gate12_no_secret_or_raw_identifier_in_logs_bodies_receipts_or_rows` |
| G13 | route split, worker start guard | `tests/contracts/test_p3_acceptance_gate.py::test_gate13_the_api_keeps_v1_and_the_control_plane_and_never_mounts_the_ingest_route`, `tests/contracts/test_p3_acceptance_gate.py::test_gate13_the_ingress_mounts_only_the_ingest_route_and_health`, `tests/contracts/test_p3_acceptance_gate.py::test_gate13_worker_exits_78_unless_it_can_write` |
| G14 | storage rules, optional cache | `tests/contracts/test_p3_acceptance_gate.py::test_gate14_no_scan_no_new_index_no_new_table_and_no_cache_dependency`, `tests/contracts/test_p3_acceptance_gate.py::test_gate14_the_composed_ingest_route_has_no_cache_dependency` |
