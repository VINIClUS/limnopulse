# Telemetry Ingest Runbook

Device telemetry enters only through AWS IoT Core
([ADR-022](../adr/ADR-022-iot-core-is-the-only-device-ingress.md)): the IoT telemetry Rule sends
each publish on `lp/v2/<device_integration_id>/telemetry` or `/health` to the telemetry ingress
queue as `provider-ingress@1`, and the telemetry ingest worker writes `observation_numeric`. This
runbook covers the queues, alarms, operator drills, decommissioning and rollback. Device enrollment
is in the README's AWS IoT section and, for the simulated pilot, in the `pilot_sim` Ansible
role of `limnopulse-infra`.

## Queues and grants

The `limnopulse-infra` OpenTofu files `ingestion_queues.tf` and `iot.tf` provision everything below behind the
`telemetry_ingress` variable:

- `limnopulse-telemetry-ingress` (standard queue): SSE (SQS-managed), 4 days retention, 60 s
  visibility, 20 s long poll, redrive to the DLQ after `maxReceiveCount` 8 receives;
- `limnopulse-telemetry-ingress-dlq`: SSE, 14 days retention, so the DLQ outlives the source queue
  (DLQ expiry counts from the original enqueue);
- both queues deny non-TLS access (`aws:SecureTransport`);
- message bodies are `provider-ingress@1` from the IoT Rule, or a `telemetry-ingress@1` envelope with
  `replay` set from the operator quarantine replay; the worker rejects any other
  `telemetry-ingress@1` message as an invalid envelope;
- least privilege: the IoT Rule's role and the operator policy may send to the source queue, and the
  API holds no grant on it; the worker runs as its own `telemetry_ingest` IAM user (receive, delete,
  change visibility and read the attributes of the source queue; `ConditionCheckItem`, `GetItem`,
  `PutItem`, `Query` and `UpdateItem` on the domain table, without a leading-key condition); the
  operator policy (`<project>-<env>-telemetry-ingress-operator`, attached to no principal by default)
  covers DLQ redrive and quarantine reconciliation.

Alarms publish to the module's KMS-encrypted SNS topic (output `telemetry_ingress_alarm_topic_arn`);
`telemetry_ingress_alarm_email` subscribes the on-call mailbox, which must confirm the email AWS
sends, and `telemetry_ingress_alarm_actions` adds extra ARNs. The production metrics are JSON log
lines (`kubectl logs`), not a scrape endpoint.

## Alarms and deadlines

| Alarm | Fires when | First response |
|---|---|---|
| `<project>-<env>-telemetry-ingress-age` (queue age) | the oldest message is older than `telemetry_ingress_age_alarm_threshold_seconds` (default 300 s) | is the `telemetry-ingest` pod Ready? A stopped or crash-looping (exit 78) worker is the usual cause: read its log, fix the cause and let the Deployment restart it |
| `<project>-<env>-telemetry-ingress-depth` | more than `telemetry_ingress_depth_alarm_threshold` (default 1000) visible messages for 5 minutes | worker throughput or an outage; check `ingress_messages_total{outcome="retry"}` by category |
| `<project>-<env>-telemetry-ingress-dlq` | the DLQ is not empty | run the [DLQ drill](#dlq-drill) |

- **Outage-to-DLQ timing.** A retryable failure (an InfluxDB or DynamoDB outage) backs off with full
  jitter: `backoff(n) = ceil(random() * min(cap, base * 2^(n-1)))` with base 30 s and cap 900 s.
  After `maxReceiveCount` is 8 receives SQS moves the message to the DLQ, so an outage longer than
  roughly 20–45 minutes moves the backlog to the DLQ. That is expected and loses nothing: recovery
  is the DLQ redrive drill, alerted by the DLQ alarm. A permanent failure (an invalid envelope, a
  forged envelope) is retried every 60 s until it reaches the DLQ.
- **Reconciliation deadline: 14 days.** Data that already reached the queue and then failed ends up in
  one of two places, each kept for 14 days: a message that kept failing (an outage, an invalid or
  forged body) in the DLQ (14 days minus the time spent in the source queue), and a quarantined or
  fenced observation in the quarantine rows (TTL 14 days). A device publish rejected at admission
  (see Decommissioning) is deleted and kept nowhere. A message waiting for a stopped worker
  stays only 4 days in the source queue. Reconcile (redrive, replay or dismiss) within 14 days of the original
  publish; after that the data is gone for good.

## DLQ drill

Rehearsed end to end on real services by G7,
`tests/ingestion/test_p3_acceptance_ingestion.py::test_gate7_influx_outage_reaches_the_dlq_and_redrive_reproduces_the_baseline`:
an InfluxDB outage after the queue write moves the messages to the DLQ without deleting them, and after
the redrive the worker reproduces the exact point set of the no-fault baseline. The
drill ran locally against ElasticMQ, DynamoDB Local and InfluxDB 2.7.11 (recorded on #103).

**Rehearsing it in an environment** needs messages in the DLQ. An empty
DLQ proves nothing. To fail only the worker, give it an invalid InfluxDB token through `limnopulse-gitops`, which
leaves InfluxDB and the API untouched.

- **Why it reaches the DLQ.** InfluxDB answers `401`, which is classified `write_permanent`. A
  permanent failure keeps the message and only hides it for 60 s. After `maxReceiveCount` (8)
  receives, about 8 minutes, SQS moves it to the DLQ, and the DLQ alarm fires.
- **What to send.** Let a device publish a few batches while the worker is failing, and note their
  `observed_at`s.
- **Restore before redriving.** Roll the worker back to its real token, then run the steps below.

Run from an operator checkout with the operator policy's credentials, `SQS_TELEMETRY_INGRESS_QUEUE_URL`
and `SQS_TELEMETRY_INGRESS_DLQ_URL` set. `sample` only reads and releases; `redrive` is a dry run
unless `--apply` is given, and nothing touches the DLQ unless an operator runs a subcommand (there is no automatic DLQ consumer).

1. **Sample.** Print metadata (message id, receive count, `sent_at`, a diagnosis of the body as a
   `provider-ingress@1` message or a `telemetry-ingress@1` envelope) for up to 10 messages; it never prints a body and releases every
   message it saw:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_dlq sample --limit 10
```

2. **Diagnose.** Fix the cause before redriving: an InfluxDB or DynamoDB outage is over, a worker
   bug is fixed and deployed, or a deferred DeviceIntegration, account or Device is active again. Bodies that fail to parse (`envelope_invalid`), non-replay envelopes and forged messages will fail again.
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

## Decommissioning

Device publishes (`provider-ingress@1`) and operator replays (`telemetry-ingress@1` with
`replay=true`) take different paths when a lifecycle state changes.

- **Device publishes.** Admission checks the DeviceIntegration, its account, the Device and the
  bound certificate before anything is written. A publish whose DeviceIntegration is decommissioned
  or whose account, Device or certificate is not active is rejected and deleted: no quarantine row,
  no DLQ copy, only `ingest_admission_denied_total` with the reason (`integration_inactive`,
  `account_inactive`, `device_inactive`, `credential_inactive`). The exception is activation: while
  a newly enrolled certificate is still `issued`, the publish is retried at least 60 s apart for up
  to 15 minutes or 7 receives, then rejected as `credential_inactive`. A publish admitted just before
  its DeviceIntegration stops being active is caught by the acceptance write and fenced like a
  replay.
- **DeviceIntegration.** Decommissioning a DeviceIntegration drops the device's queued and later
  publishes, and the provisioning worker retires its AWS IoT certificate, so the device can no
  longer connect. A replay envelope for it is fenced: it is persisted as
  `fenced_integration_decommissioned` rows (replayable in form, D9, but a replay is fenced again,
  so they are dismissed) plus a summary row, then deleted.
- **IntegrationAccount.** Revoking the account drops its devices' publishes; a replay envelope is
  fenced (`fenced_account_revoked`).
- **Suspended Device.** Suspension does not keep a backlog: publishes queued or sent while the
  Device is `suspended` or `provisioning` are dropped as `device_inactive` and are not processed
  after reactivation. Stop the device publishing, or accept the gap, before suspending it. Only a
  replay envelope treats a `suspended` or `provisioning` Device (or a DeviceIntegration or account
  in `error` or `pending`) as a temporary fence: it is retried with backoff and processed once the
  state is active again, or reaches the DLQ after `maxReceiveCount`.

## Rollback

Rollback follows §24: stop the worker and retain the queued messages.

1. **Stop the worker:** set the `telemetry-ingest` replicas to 0 through `limnopulse-gitops`.
   Devices keep publishing; the IoT Rule keeps queueing, and unprocessed messages stay on the queue
   or the DLQ.
2. **Retain the queues.** Never purge the source queue or the DLQ, and keep `telemetry_ingress = true`:
   queued data stays recoverable for 4 days in the source queue and 14 days in the DLQ, and
   quarantine rows for 14 days. Turning the worker back on resumes processing.

No data deletion is needed: `observation_numeric` points are idempotent if the same messages are
processed later.
