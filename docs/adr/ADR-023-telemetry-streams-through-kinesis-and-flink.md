# ADR-023 — Telemetry streams through Kinesis to a self-hosted Flink job.

**Status:** Accepted. [ADR-024](ADR-024-novu-cloud-delivers-notifications.md) later removed the SQS notification lanes, so SQS now serves only provisioning.

## Context

[ADR-022](ADR-022-iot-core-is-the-only-device-ingress.md) left one device ingress: the AWS IoT telemetry rule sends each publish on `lp/v2/<device_integration_id>/telemetry` or `/health` as `provider-ingress@1`. Until now the rule wrote to an SQS queue with a DLQ, and a Python worker in k3s consumed it. A queue offers per-message retry and a dead-letter queue, but it cannot replay: a message is gone once deleted, and a message that waits on a stopped worker for more than four days expires. The owner wants a replayable telemetry log, processed by a stream engine running on the existing VPS, without upgrading the VPS.

Cost and capacity bound the choice. In us-east-2, a provisioned Kinesis Data Stream with one shard and 24 h retention costs about $10.80/month, against about $28.80 for on-demand. Extended retention costs $14.40/month more per shard, and On-demand Advantage has a minimum of about $3,000/month. A Firehose reading the stream into S3 costs cents at the current volume. A self-hosted Kafka was rejected:
- The AWS IoT Kafka rule action requires a VPC destination, a NAT gateway and an Elastic IP.
- That destination is disabled after seven days without traffic.
- A single combined broker keeps the data on one disk.
- It would need a public TLS listener and memory the VPS does not have.

## Decision

The IoT telemetry rule writes to a provisioned Kinesis Data Stream with one shard, 24 h retention and partition key `device_integration_id`. A Firehose delivery stream reads the stream and keeps a GZIP, newline-delimited archive of every record in S3 under `raw/<yyyy>/<MM>/<dd>/<HH>/`.

The `telemetry-stream` workload is one pod in k3s: a PyFlink job on Flink 2.2 in a local mini-cluster, with parallelism 1. It reads the stream through the AWS connector's `KinesisStreamsSource`, keys records by device integration, and runs the existing admission, normalization, ledger and InfluxDB write logic in a keyed process function. That function delegates to `KeyedRetryQueue`, which keeps each device's pending records in ordered keyed state:
- A transient failure keeps the record at the head of its key's queue and retries it on a processing-time timer, with the same full-jitter backoff as before, for at most `TELEMETRY_INGEST_RETRY_ATTEMPTS` attempts (8 by default).
- A rate-limited record waits without consuming an attempt.
- A permanent failure, or an exhausted budget, writes the record to S3 under `deadletter/` and moves on.

Checkpoints go to a local volume every 60 s and are retained on cancellation. A restart restores the newest completed checkpoint. A first start reads from `TRIM_HORIZON`.

The operator tool `telemetry_replay` re-puts archived records for a time range, or dead letters, into the stream. The quarantine replay also puts its `telemetry-ingress@1` envelopes on the stream. The SQS primitives stay only for the AWS IoT provisioning commands and connection events, and for the notification lanes.

## Consequences

- **Delivery and duplicates.** Delivery stays at least once. A checkpoint covers a record only after its effects are durable, or after the record is held in the checkpointed retry queue. A crash redoes the work done since the last checkpoint, and the deterministic `provider_ingress_id` and the completion ledger keep that idempotent.
- **Replay.** Replay is native for 24 h, and the S3 archive covers longer periods. A replay older than the 30-day ledger reprocesses records instead of skipping them, so the tool requires `--beyond-ledger`.
- **Ordering.** Records of one device are first attempted in arrival order. A transient failure delays only that device.
- **Cost.** The stream costs about $11/month more than the free-tier SQS queue it replaces.
- **Memory.** The JVM mini-cluster uses about 0.9–1.2 GiB against the old worker's 280 MiB. It runs above its 640 Mi memory request, so under node memory pressure it is the first pod evicted. It resumes from the checkpoint, and Kinesis and the archive hold the data meanwhile.
- **Capacity.** With this workload the node has about 80m CPU and 260 Mi of request headroom left, so the Go worker roles cannot be enabled without freeing capacity first.
- **Connector risk.** PyFlink has no wrapper for the new Kinesis source, so the job builds the Java source through the PyFlink gateway. A connector or Flink upgrade must keep the source and operator uids, or the job restarts without state.
- **Roles and images.** The `telemetry-ingest` worker role of [ADR-020](ADR-020-each-worker-role-is-a-supervised-process.md) becomes `telemetry-stream`, a continuous Deployment with its own image. Delivery ([ADR-021](ADR-021-delivery-is-gitops-on-k3s.md)) builds and promotes five images: `api`, `frontend`, `python-workers`, `go-workers` and `telemetry-stream`.
- **No DLQ alarm.** A dead letter raises an S3 event notification to the telemetry ingress alarm topic. Lag raises the stream's iterator-age alarm.

## V4 traceability

V4 §§10 and 24 keep the canonical telemetry contract, quarantine, the deterministic ingress identity and dead-letter semantics; this record replaces the Phase 3 queue and worker transport with a stream and a stream job. [ADR-016](ADR-016-eventbridge-is-selective-sqs-is-durable.md) still governs SQS for provisioning and notifications; for telemetry the durable boundary is now the stream plus its archive.

## Implementation gate

- The IoT telemetry rule must write only to the telemetry stream, and only the `telemetry-stream` job and the archive Firehose may read it.
- No telemetry module may name SQS.
- `pyflink` may be imported only by `limnopulse_stream`.
- Kinesis and Firehose names stay out of the domain and API v2 (ADR-001).
- `tests/unit/test_adr023_stream_ingest.py` must fail on each of those violations.
- `formal/tla/IngestIdempotency.tla` models the stream, the checkpoint, the per-key retry queue and the archive. Its expect-fail mutants must fail:
  - a checkpoint before durable effects;
  - a trim without the archive;
  - no dead-letter budget;
  - out-of-order retries.
- The ingestion and stream suites must run against kinesis-mock, an S3 emulator, DynamoDB Local and InfluxDB, including a restore from a checkpoint after a kill.

## Non-goals

This record does not move provisioning or notifications off SQS, run a Flink cluster with high availability, scale the job beyond one shard, or change the canonical telemetry model or the device topics.
