# Telemetry Ingest Runbook

Device telemetry enters only through AWS IoT Core
([ADR-022](../adr/ADR-022-iot-core-is-the-only-device-ingress.md)) and streams through Kinesis to
a self-hosted Flink job ([ADR-023](../adr/ADR-023-telemetry-streams-through-kinesis-and-flink.md)).
The IoT telemetry rule puts each publish on `lp/v2/<device_integration_id>/telemetry` or `/health`
on the telemetry stream as `provider-ingress@1`, partitioned by `device_integration_id`; the
`telemetry-stream` workload writes `observation_numeric`. This runbook covers the stream, the archive,
dead letters, replay, checkpoints, decommissioning and rollback. Device enrollment is in the README's
AWS IoT section and, for the simulated pilot, in the `pilot_sim` Ansible role of `limnopulse-infra`.

## Stream, archive and grants

The `limnopulse-infra` OpenTofu files provision everything below behind the `telemetry_ingress`
variable, from the contract in `testdata/infra/streams.json`:

- the telemetry stream: provisioned, one shard, 24 h retention, server-side encryption;
- a Firehose delivery stream that reads the stream and writes every record to the archive bucket
  under `raw/<yyyy>/<MM>/<dd>/<HH>/` (UTC arrival hour of the object's oldest record), GZIP,
  one record per line; the bucket blocks public access and expires objects after 365 days;
- dead letters in the same bucket under `deadletter/<sha256 of the body>.json`, each with its
  failure category, attempt and time; an S3 event notification on that prefix publishes to the
  telemetry ingress alarm topic;
- least privilege: the IoT rule's role may put records on the stream and the API holds no grant on it;
  the `telemetry_stream` IAM user reads the stream (`ListShards`, `GetShardIterator`, `GetRecords`,
  `DescribeStreamSummary`), writes dead letters, and keeps the DynamoDB grants of the old worker; the
  operator policy covers archive reads, dead-letter deletes and `kinesis:PutRecord` for replay.

The `telemetry-stream` Deployment runs one pod: a PyFlink job in a local Flink mini-cluster with
parallelism 1 (`python -m limnopulse_stream`). Records are keyed by DeviceIntegration; each key keeps
its pending records in order in Flink state. Checkpoints go every 60 s to the pod's volume
(`TELEMETRY_STREAM_CHECKPOINT_DIR`) and are retained on cancellation; a start restores the newest
completed checkpoint, and a first start reads the stream from `TRIM_HORIZON`. The production metrics
are JSON log lines (`kubectl logs`), not a scrape endpoint.

## Alarms and deadlines

| Alarm | Fires when | First response |
|---|---|---|
| stream iterator age | the oldest unread record is older than 5 minutes | is the `telemetry-stream` pod Ready? A crash loop (exit 78 is a configuration error) or an eviction under memory pressure is the usual cause: read its log, fix the cause and let the Deployment restart it |
| stream write throttling | the IoT rule's puts exceed the shard | the rule's error action keeps the publish in the `iot-rule-errors` queue; check the publish rate |
| archive freshness | Firehose has not delivered for longer than its buffer | check the Firehose delivery errors; the stream keeps records for 24 h |
| dead letter | an object lands under `deadletter/` | run the [dead-letter drill](#dead-letter-drill) |

- **Retries.** A transient failure (an InfluxDB or DynamoDB outage, an unexpected error, a deferred
  admission) keeps the record at the head of its device's queue and retries it with full jitter:
  `backoff(n) = ceil(random() * min(cap, base * 2^(n-1)))`, base 30 s and cap 900 s. Later records of
  the same device wait behind it; other devices are not delayed. After
  `TELEMETRY_INGEST_RETRY_ATTEMPTS` (default 8) attempts, roughly 20–45 minutes, the record is
  dead-lettered and the device's queue moves on. A
  rate-limited record waits without using an attempt. A permanent failure (an invalid or forged body,
  a contract violation, `write_permanent`) is dead-lettered at once.
- **Dead letters that cannot be written.** When the job cannot write a dead letter to S3, it keeps the
  record at the head of its device's queue, counts `ingress_dead_letter_write_failures_total` and
  tries again with backoff. After `TELEMETRY_INGEST_RETRY_ATTEMPTS` failed writes for one record the
  Flink job fails and restarts from its last checkpoint, so the pod stops reporting healthy and the
  iterator-age alarm follows. Check the bucket and the `telemetry_stream` grants.
- **Reconciliation deadlines.** The stream keeps records for 24 h; a job stopped for longer resumes
  at the oldest record still in the stream, and the gap comes back from the archive with
  `telemetry_replay archive`. The archive keeps records for 365 days, dead letters stay until they
  are replayed or deleted, and quarantine rows live 14 days. Within 30 days the completion ledger
  makes any replay idempotent.

### A Device or Component is not healthy

`GET /v2/tenants/<tenant_id>/devices/<device_id>/health` gives the state, the reasons with their evidence, and one summary per Component ([ADR-026](../adr/ADR-026-health-is-derived-from-received-evidence.md)). Health opens no alarm and changes nothing: it only reads.

| Reason | Meaning | First response |
|---|---|---|
| `device_offline` | nothing from the Device was accepted and stored for more than 20 minutes | if every Device is offline, check the stream iterator age, the dead letters, and InfluxDB and its write token. If only one is, check `ingest_admission_denied_total` for an inactive certificate, DeviceIntegration or account, then power and network at the site |
| `telemetry_stale`, `telemetry_lost` | no accepted reading for more than 15 minutes, or for 2 hours. `telemetry_stale` also stays after a gap until two readings arrive in time | with a `metric_key`, only that metric stopped or has gaps; without one, it is the whole Component. If the Device is online, list its quarantine rows before you go to the probe |
| `evidence_unavailable` | InfluxDB did not answer | check InfluxDB; the state comes from the ingest marks until it returns |
| `evidence_truncated` | the ingest mark is newer than every reading found, or the query hit its row limit | check the clock of the Device: readings dated more than 7 days back are not found, and readings dated more than 2 days ahead are not trusted. If the clock is right, check how often the Device publishes |
| `values_out_of_range` | the last run of readings is outside the plausible range | inspect the probe; the points are stored as `out_of_range` and rules do not use them |
| `calibration_overdue` | the recorded calibration has lapsed | calibrate, then record it with `POST .../calibrations`; correct a wrong record by adding another with the same `performed_at` |
| `nothing_accepted`, `readings_refused` | from `GET /v2/tenants/<tenant_id>/integration-accounts/<integration_account_id>/health`: all, or some, of the recent traffic was refused | read `source_reason`, then follow the quarantine drill below |

On the Device route, the cause inside a Component is in `components[].reasons`. A replay from quarantine never makes a Device look alive, because it keeps the first `received_at`.

## Dead-letter drill

A dead letter needs a fixed cause before its replay. To rehearse it in an environment, give the job
an invalid InfluxDB token through `limnopulse-gitops`: InfluxDB answers `401`, classified
`write_permanent`, so each record is dead-lettered at once and the alarm fires. Roll the token back
before replaying.

Run from an operator checkout with the operator policy's credentials, `TELEMETRY_ARCHIVE_BUCKET` and
`TELEMETRY_STREAM_NAME` set. Every command is a dry run unless `--apply` is given; output lines carry
the record's hash and category, never its body.

1. **List** what would be replayed, optionally for one category:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_replay dead-letters
uv run --locked python -m limnopulse_workers.admin.telemetry_replay dead-letters --category write_permanent
```

2. **Diagnose.** Fix the cause first: an outage is over, a bug fix is deployed, or a deferred
   DeviceIntegration, account or Device is active again. Invalid or forged bodies
   (`envelope_invalid`, `fenced_unverified`) will fail again; replay them only after investigation.
3. **Replay.** Under `BILLING_ENFORCEMENT=enforce`, a replayed reading that was received after the stop
   of a tenant that is still stopped is dropped, and its letter is already deleted: read
   [After a stop](billing.md#after-a-stop) first. Each dead letter is put back on the stream with its
   original partition key and deleted only after the put succeeded:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_replay dead-letters --apply
```

4. **Verify.** `ingress_replayed_total{result="replayed"}` matches the summary and the job reports
   `ingress_messages_total{outcome="processed"}`. Exit code 3 means some puts failed: rerun.

## Archive replay

Use it when the job was stopped for longer than the stream's 24 h, or to reprocess a window after a
fix. Both bounds must carry a time zone. The tool reads whole UTC hours of the archive, from the hour
that holds `--from` up to the hour that holds `--to`, excluding `--to` itself when it falls on an
hour boundary. Firehose files records by delivery hour, so a range can bring back records just
outside it:

```bash
uv run --locked python -m limnopulse_workers.admin.telemetry_replay archive --from 2026-12-20T00:00:00+00:00 --to 2026-12-20T06:00:00+00:00
uv run --locked python -m limnopulse_workers.admin.telemetry_replay archive --from 2026-12-20T00:00:00+00:00 --to 2026-12-20T06:00:00+00:00 --apply
```

Records already processed in the last 30 days come back as `duplicate` and change nothing. A range
older than the ledger needs `--beyond-ledger`: those records are processed again, their points
overwrite the same InfluxDB series, admission runs against today's lifecycle state (a decommissioned
DeviceIntegration or a revoked certificate rejects them), and sequence events are not reclassified.

## Checkpoint restore

A pod restart restores the newest completed checkpoint in its volume, so the records processed since
that checkpoint (at most about a minute) are processed again; the ledger keeps that idempotent. After
the new job completes a checkpoint, the job removes the directories of older jobs. If the volume is
lost, the job starts from `TRIM_HORIZON` and reprocesses the last 24 h, again idempotently.

## Quarantine reconciliation drill

Rehearsed end to end on real services by G8,
`tests/ingestion/test_p3_acceptance_ingestion.py::test_gate8_unresolved_deployment_is_quarantined_then_replayed_into_event_time`:
a `deployment_unresolved` observation is persisted before its record is done, connector health is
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
   it is put on the telemetry stream (`TELEMETRY_STREAM_NAME` set, `kinesis:PutRecord`), and rows
   become `replayed` only after the put succeeded. A replay never moves ingest state:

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
  or whose account, Device or certificate is not active is rejected and done: no quarantine row,
  no dead letter, only `ingest_admission_denied_total` with the reason (`integration_inactive`,
  `account_inactive`, `device_inactive`, `credential_inactive`). The exception is activation: while
  a newly enrolled certificate is still `issued`, the publish is retried at least 60 s apart for up
  to 15 minutes or 7 attempts, then rejected as `credential_inactive`. A publish admitted just before
  its DeviceIntegration stops being active is caught by the acceptance write and fenced like a
  replay.
- **DeviceIntegration.** Decommissioning a DeviceIntegration drops the device's queued and later
  publishes, and the provisioning worker retires its AWS IoT certificate, so the device can no
  longer connect. A replay envelope for it is fenced: it is persisted as
  `fenced_integration_decommissioned` rows (replayable in form, D9, but a replay is fenced again,
  so they are dismissed) plus a summary row, then done.
- **IntegrationAccount.** Revoking the account drops its devices' publishes; a replay envelope is
  fenced (`fenced_account_revoked`).
- **Suspended Device.** Suspension does not keep a backlog: publishes waiting or sent while the
  Device is `suspended` or `provisioning` are dropped as `device_inactive` and are not processed
  after reactivation. Stop the device publishing, or accept the gap, before suspending it. Only a
  replay envelope treats a `suspended` or `provisioning` Device (or a DeviceIntegration or account
  in `error` or `pending`) as a temporary fence: it is retried with backoff and processed once the
  state is active again, or is dead-lettered after `TELEMETRY_INGEST_RETRY_ATTEMPTS` attempts.

## Rollback

Rollback follows §24: stop the job and retain the data.

1. **Stop the job:** set the `telemetry-stream` replicas to 0 through `limnopulse-gitops`. Devices
   keep publishing, the IoT rule keeps writing to the stream, and Firehose keeps archiving.
2. **Retain the data.** Keep `telemetry_ingress = true` and the checkpoint volume. Records stay in
   the stream for 24 h and in the archive for 365 days. Turning the job back on resumes from its
   checkpoint, and an `archive` replay covers anything older than the stream's retention.

No data deletion is needed: `observation_numeric` points are idempotent if the same records are
processed later.
