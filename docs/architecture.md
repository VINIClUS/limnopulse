# Limnopulse Architecture

**Version:** 1.4
**Updated:** 2026-08-25

Limnopulse is the successor to the AquaFarm prototype. AquaFarm names in historical material describe the predecessor only; all active resources, topics, buckets, code, and new documentation use the Limnopulse name.

## V4 architecture baseline

- [Current-state inventory](current-state.md)
- [Platform redesign technical specification V4](superpowers/specs/2026-08-16-limnopulse-platform-redesign-tech-spec-v4.md)
- [V4 parallel execution design](superpowers/specs/2026-08-25-limnopulse-v4-parallel-execution-design.md)

## Delivery status

| Slice | Status | Delivered boundary |
|---|---|---|
| Phase 1 | Current | FastAPI, Cognito/dev authentication, tenant membership authorization, tenants, ponds, devices, DynamoDB, Redis cache-aside |
| Phase 2D | Current scaffold | OpenTofu for DynamoDB, Cognito and base cloud resources |
| Phase 3A | Current | Alert Rule configuration, optimistic updates, replacement idempotency, transactional audit, TTL |
| Phase 3B | Current | one-shot Go evaluator, 64-bucket due index, InfluxDB windows, durable Alert Events and notification outboxes |
| Phase 3C-A | Current | one-shot outbox relay, SQS email jobs, continuous email and SES-feedback workers, durable deliveries and attempts |
| Phase 3C-B | Current | FastAPI Telegram binding/webhook, isolated queue/worker, durable snapshots/attempts, Redis rate limit |

“Current” means implemented in this repository. “Target” is architectural direction and must not be interpreted as a deployed capability.

## System view

```mermaid
flowchart LR
    Connector[Connector] -->|HTTPS ingest credential| HttpsIngress[HTTPS Ingress]
    HttpsIngress --> Ingress[SQS Telemetry Ingress]
    HttpsIngress --> Dynamo
    IotDevice[AWS IoT device] -->|X.509 certificate| IotCore[AWS IoT Core]
    IotCore -->|telemetry Rule| Ingress
    IotCore -->|presence Rule| ConnectionEvents[SQS Device Connection Events]
    Ingress --> IngestWorker[Telemetry Ingest Worker]
    IngestWorker --> Influx[(InfluxDB)]
    IngestWorker --> Dynamo

    User[Web / Mobile User] -->|Cognito access token| API
    API --> Dynamo[(LimnopulseDomain)]
    API --> Audit[(LimnopulseAudit)]
    API --> Redis[(Redis cache)]
    API --> Influx

    Influx --> Evaluator[One-shot Alert Evaluator]
    Dynamo --> Evaluator
    Redis --> Evaluator
    Evaluator -->|AlertEvent + Outbox transaction| Dynamo
    Dynamo --> Relay[One-shot Notification Relay]
    Relay --> EmailJobs[SQS Email Jobs]
    Relay --> TelegramJobs[SQS Telegram Jobs]
    EmailJobs --> EmailWorker[Continuous Email Worker]
    TelegramJobs --> TelegramWorker[Continuous Telegram Worker]
    EmailWorker --> Dynamo
    TelegramWorker --> Dynamo
    EmailWorker --> SES
    TelegramWorker --> Telegram[Telegram Bot API]
    SES --> EventBridge
    EventBridge --> Feedback[SQS SES Events]
    Feedback --> FeedbackWorker[Continuous SES Feedback Worker]
    FeedbackWorker --> Dynamo
    TelegramWebhook[Telegram Webhook] -->|secret header| API
    API --> ProvisioningCommands[SQS Provisioning Commands]
    ProvisioningCommands --> ProvisioningWorker[AWS IoT Provisioning Worker]
    ConnectionEvents --> ProvisioningWorker
    ProvisioningWorker --> IotCore
    ProvisioningWorker --> Dynamo
    ProvisioningWorker --> Audit
```

All shown edges are present repository responsibilities or local/cloud
scaffolds. Webhook registration remains environment-specific deployment work.
The AWS IoT edges exist only while the OpenTofu variable `aws_iot` is on.

## Worker runtime

Each worker role is its own supervised process, with its own failure boundary,
configuration, IAM principal and alarms
([ADR-020](adr/ADR-020-each-worker-role-is-a-supervised-process.md)).
[`ops/workers/roles.yaml`](../ops/workers/roles.yaml) is the role table.

- **Go roles** are static executables in one workers bundle per release. On the
  VPS they run as systemd units: the evaluator, the relay and worker-monitor are
  one-shot services started every 60 seconds by their timers, and the email,
  SES-feedback and Telegram workers are continuous notify/watchdog services.
  `limnopulse-admin` is an operator CLI with no unit.
- **The telemetry ingest worker** stays a Compose service in profile
  `ingestion`, restarted `unless-stopped` and observed through its healthcheck.
- **The AWS IoT provisioning worker** is a Compose service in profile `aws-iot`,
  from the same `python-workers` image and with the same restart and healthcheck rules.
- **One release tag** moves the API image, the profiled Compose workers and the
  bundle together.
- **worker-monitor** publishes `Limnopulse/Workers` `UnitHealthy` for each
  enabled unit role.

The [worker runtime runbook](worker-runtime-runbook.md) covers operating them.

## Canonical names

### InfluxDB

| Bucket | Purpose | Status |
|---|---|---|
| `limnopulse_raw` | authorized raw `observation_numeric` points | current |
| `limnopulse_1h` | long-retention hourly aggregates | target |
| `limnopulse_events` | lightweight operational time-series events | target |

The `observation_numeric` measurement uses the `tenant_id`, `site_id`, `asset_id`, `deployment_id`, `device_id`, `component_id`, `metric_key` and `schema_version` tags, plus an optional `probe_id`. Values and quality remain fields.

### DynamoDB

```text
LimnopulseDomain
LimnopulseAudit
```

Both tables use string `PK` and `SK`, on-demand billing, encryption, point-in-time recovery in cloud infrastructure, and TTL on the numeric `expires_at` attribute. DynamoDB TTL deletion is eventual, so application logic treats expired records as expired before physical deletion.

Core `LimnopulseDomain` keys:

| Entity | PK | SK |
|---|---|---|
| Tenant | `TENANT#<tenant_id>` | `META` |
| Pond | `TENANT#<tenant_id>` | `POND#<pond_id>` |
| Device | `TENANT#<tenant_id>` | `DEVICE#<device_id>` |
| Device lookup | `DEVICE#<device_id>` | `META` |
| Membership | `USER#<cognito_sub>` | `TENANT#<tenant_id>` |
| Tenant member | `TENANT#<tenant_id>` | `MEMBER#<cognito_sub>` |
| Alert Rule | `TENANT#<tenant_id>` | `ALERT_RULE#<rule_id>` |
| Alert Rule replacement replay | `TENANT#<tenant_id>` | `IDEMPOTENCY#ALERT_RULE_REPLACE#<sha256>` |
| Alert Event | `TENANT#<tenant_id>` | `ALERT_EVENT#<event_id>` |
| Notification Outbox | `TENANT#<tenant_id>` | `NOTIFICATION_OUTBOX#<outbox_id>` |
| Notification Delivery | `NOTIFICATION_OUTBOX#<outbox_id>` | `DELIVERY#<delivery_id>` |
| Notification Attempt | `NOTIFICATION_DELIVERY#<delivery_id>` | `ATTEMPT#<attempt_id>` |
| Email suppression | `EMAIL_IDENTITY#<sha256(normalized_email)>` | `DELIVERABILITY` |
| Telegram binding | `TENANT#<tenant_id>` | `TELEGRAM_BINDING#USER#<recipient_id>` |
| Telegram binding request | `TENANT#<tenant_id>` | `TELEGRAM_BINDING_REQUEST#USER#<recipient_id>` |
| Telegram binding token | `TELEGRAM_BINDING_TOKEN#<sha256(token)>` | `META` |
| Telegram destination | `TELEGRAM_DESTINATION#<sha256(chat_id)>` | `META` |
| Telegram update dedupe | `TELEGRAM_UPDATE#<update_id>` | `META` |

Critical list paths use `Query` or known-key reads. Application code does not use DynamoDB `Scan`.

Audit keys:

```text
PK = TENANT#<tenant_id>#MONTH#YYYY-MM
SK = <UTC timestamp>#<audit event id>
```

Audit records retain actor, action, resource, before/after SHA-256 hashes, IP, user agent, creation time, and 90-day expiry. They never store JWTs, credentials, or mutation payloads.

The AWS IoT adapter's provider audit events use `PK = AUDIT#DEVICE_INTEGRATION#<device_integration_id>` and `SK = <UTC timestamp>#<audit event id>`. They are written only with `attribute_not_exists`, carry no expiry, and the audit table has deletion protection plus a resource policy that denies updates and deletes.

## M1 v2 domain foundation

The M1 Site, Asset, Device, Component, Capability, IntegrationAccount, DeviceIntegration and temporal Deployment model has no rollout flag. The M1 `/v2` route groups are always mounted, and `/v1` Pond/Device writes always dual-write to v2 records with lazy provisioning, while `/v1` reads stay on the legacy `POND#`/`DEVICE#` rows; a `/v1` device create or patch without a `pond_id` returns `409`. `/v1` Pond responses carry `asset_id`, and Device responses `default_component_id`.

The API mounts these M1 tenant-scoped groups, each guarded by tenant membership authorization:

```text
/v2/tenants/{tenant_id}/sites[/{site_id}]
/v2/tenants/{tenant_id}/assets[/{asset_id}]
/v2/tenants/{tenant_id}/devices[/{device_id}]
/v2/tenants/{tenant_id}/devices/{device_id}/components
/v2/tenants/{tenant_id}/devices/{device_id}/integrations
/v2/tenants/{tenant_id}/components/{component_id}[/capabilities]
/v2/tenants/{tenant_id}/integration-accounts
/v2/tenants/{tenant_id}/deployments[/{deployment_id}/end]
```

Telemetry/observations, health/calibration, billing, AWS IoT, notification destinations and commands are not part of M1. `/v2` validation errors never fail on non-finite JSON numbers, and integration validation errors never echo rejected input.

The four M1 repositories reuse the API's single DynamoDB client and `LimnopulseDomain`; M1 adds no table, GSI, queue, service or key attribute. M1 `LimnopulseDomain` keys:

| Entity | PK | SK |
|---|---|---|
| Site | `TENANT#<tenant_id>` | `SITE#<site_id>` |
| Asset | `TENANT#<tenant_id>` | `ASSET#<asset_id>` |
| Pond profile | `ASSET#<asset_id>` | `PROFILE#POND` |
| Device v2 | `TENANT#<tenant_id>` | `DEVICE#<device_id>` |
| Device lookup | `DEVICE#<device_id>` | `META` |
| Component mirror | `TENANT#<tenant_id>` | `COMPONENT#<component_id>` |
| Component | `COMPONENT#<component_id>` | `META` |
| Capability | `COMPONENT#<component_id>` | `CAPABILITY#<capability_id>` |
| Integration account | `TENANT#<tenant_id>` | `INTEGRATION_ACCOUNT#<integration_account_id>` |
| Device integration | `TENANT#<tenant_id>` | `DEVICE_INTEGRATION#<device_integration_id>` |
| External-id lookup | `EXTERNAL_ID#<provider_key>#<sha256(provider_key + "\0" + external_identity)>` | `META` |
| Deployment mirror | `TENANT#<tenant_id>` | `DEPLOYMENT#<deployment_id>` |
| Deployment history | `COMPONENT#<component_id>` | `DEPLOYMENT#<started_at>#<deployment_id>` |
| Current deployment | `COMPONENT#<component_id>` | `DEPLOYMENT#CURRENT` |
| Deployment marker | `COMPONENT#<component_id>` | `DEPLOYMENT#MARKER` |
| v2 idempotency receipt | `TENANT#<tenant_id>` | `IDEMPOTENCY#<scope>#<sha256(key)>` |

`<started_at>` in deployment history SKs is the canonical UTC key (`canonical_timestamp_key`, `YYYY-MM-DDTHH:MM:SS.ffffffZ` with fixed six-digit microseconds), so lexicographic order is chronological. Idempotency receipts carry the numeric `expires_at` TTL (24 hours); no other M1 record expires.

## P2 canonical telemetry

P2 introduces transport-independent metric observations, stored as InfluxDB `observation_numeric` points in the existing `INFLUXDB_BUCKET_RAW` bucket (D6). They are the only telemetry model.

Composition (API lifespan): the single `InfluxDBClient` provides the query API of the observation reader (`app.state.observation_reader`) and a synchronous write API for the one `InfluxObservationWriter` (`app.state.observation_writer`). `app.state.observation_write_service` writes through it; any failure raises `TelemetryWriteError` and nothing is reported as written (D9).

`/v2` mounts these four read routes, each requiring tenant membership with a read role:

```text
GET /v2/tenants/{tenant_id}/metric-definitions
GET /v2/tenants/{tenant_id}/observations
GET /v2/tenants/{tenant_id}/observations/latest
GET /v2/tenants/{tenant_id}/observations/summary
```

`/v1` serves no telemetry route. The dev CLI `scripts/dev/ingest_reading_v2.py` writes one batch from `--file` through the pipeline; it builds the trusted source context from its arguments, never from the payload, and uses the DynamoDB-backed M1 repositories and the configured InfluxDB.

## V4 P3 ingestion wiring (behind a disabled rollout switch)

P3 composes the generic HTTPS ingress and the telemetry ingest worker. It ships dark (D16): the ingress service's existence is the switch. The ingress is its own process, `limnopulse_ingress` (`packages/ingress`, image `ghcr.io/viniclus/limnopulse/ingress`), and production runs it only while the host switch `INGRESS_ENABLED` is on: every deploy then passes `--profile ingress` and waits for its `GET /health`, and while it is off the deploy removes it. `IngressSettings` refuses to start without a non-empty `SQS_TELEMETRY_INGRESS_QUEUE_URL`. In production the ingress runs as the dedicated `ingress` IAM user, from `INGRESS_AWS_ACCESS_KEY_ID` / `INGRESS_AWS_SECRET_ACCESS_KEY` and with no `env_file`; it may send to the ingress queue and get, put and update items of the domain table, and the API holds no ingress grant.

Composition (`limnopulse_ingress.main:create_app`, run by `uvicorn --factory`; its lifespan): one boto3 SQS client (`sqs_client_kwargs`, mirroring the DynamoDB kwargs) backs `SqsIngressQueue` as `app.state.ingress_queue_producer`; its own DynamoDB client backs the connector authenticator (over the ingest-credential and integration repositories), the receipts repository and `TrustedMappingService`. The three in-process token buckets (process-global pre-auth keyed `"*"`, per-credential pre-auth, per-account), `AllowDirectIngressEntitlements` and `StructuredLogTelemetryMetrics` complete the frozen `app.state` names of `limnopulse_ingress/api/ingestion_dependencies.py`, which are also part of the lifespan's pre-wired guard. The ingress serves no OpenAPI document. The API lifespan always wires the ingest-credential and integration-lifecycle repositories (both with the audit table for the D23 audit items) and never an SQS client for the telemetry ingress queue; its only SQS client is the P5 provisioning-commands producer.

Routes (D15): the ingress serves exactly `POST /ingest/v2/observations` (not tenant-scoped; the ingest credential is its only authority) and `GET /health`, and Caddy sends `api.limnopulse.com/ingest/*` to it under the edge alias `limnopulse-ingress`. The API never mounts `/ingest` and always mounts the 5 owner/admin tenant routes: issue, list and revoke ingest credentials, and the IntegrationAccount and DeviceIntegration status transitions. With the five P5 device credential routes it has 63 tenant routes (24 `/v1`, 39 `/v2`); `/v1` and its OpenAPI golden are unchanged.

Worker (D7; ADR-020): `python -m limnopulse_workers.telemetry_ingest` runs from its own image, not the API image (`limnopulse_workers` in `packages/workers`, `Dockerfile.python-workers`, `ghcr.io/viniclus/limnopulse/python-workers`), as the `telemetry-ingest-worker` compose service in profile `ingestion` (both compose files; `docker compose --profile ingestion` starts it, and since ADR-020 every production deploy passes the profile while `TELEMETRY_INGEST_WORKER_ENABLED` is on). `build_worker(settings)` composes the DynamoDB and SQS clients (finite botocore timeouts; the SQS read timeout outlasts the long poll), a synchronous InfluxDB write API, the P2 normalizer, pipeline and write service, the P3 repositories, `IngestMessageProcessor` and `IngestWorkerLoop`; it never calls `create_app`, so no optional cache client exists. `main()` exits 78 (a configuration error) unless the queue URL is set, and SIGTERM/SIGINT set the loop's stop for a bounded drain; it exits 0 only after that stop and 1 on a crash or a stall. The loop marks a liveness stamp every turn, a watchdog thread exits 1 when the marks stop for the stall threshold (the worst message lifetime, 111 s at the defaults), and the `healthcheck` subcommand answers from the stamp alone. In production the service restarts `unless-stopped`, its entrypoint guard parks the container on exit 78 instead of letting Docker restart it, and InfluxDB is published on host loopback (`127.0.0.1:8086`) only. In production it runs as the dedicated `telemetry_ingest` IAM user, from `TELEMETRY_INGEST_AWS_ACCESS_KEY_ID` / `TELEMETRY_INGEST_AWS_SECRET_ACCESS_KEY` and its own InfluxDB write token, and never loads the API's env file or keys.

**Rollback:** set `INGRESS_ENABLED=false` and remove the ingress (`docker compose ... --profile ingress rm --stop --force ingress`; later deploys keep it removed), then stop the `ingestion` profile, in the rollback order of `docs/p3-ingestion-rollout-runbook.md` (P3-11). Queued messages are kept in the queue and the DLQ.

## V4 P5 AWS IoT direct adapter (default-off)

AWS IoT is an integration adapter, not the Device domain (ADR-001). AWS names appear only in `limnopulse_core.adapters.aws_iot*`, the `aws-iot-provisioning` worker and OpenTofu; the domain stores them as the opaque, bounded `provider_details` of a DeviceIntegration and its credentials, under the neutral provider key `mqtt_direct`. Every AWS IoT resource in `infra/opentofu/iot.tf` exists only while `aws_iot` is true (default `false`), and the deploy runs the worker only while `AWS_IOT_PROVISIONING_WORKER_ENABLED` is on.

Provisioning (CSR only; LimnoPulse never sees a private key): the API validates the CSR, records the intent as a `COMMAND#` item idempotent by command id, and sends `provisioning-command@1` to the `provisioning_commands` queue. It holds no `iot:*` grant; its only P5 grant is `sqs:SendMessage` on that queue. The worker, as the `aws_iot_provisioning` IAM user, creates the thing `lp-<environment>-<device_integration_id>`, creates the certificate from the CSR, attaches the device policy and the thing principal (`EXCLUSIVE_THING`), and activates the certificate, persisting each provider result before the next step. Before every provider call it rechecks the DeviceIntegration and the command, so a decommission fences queued commands, and a scheduled reconcile retires orphan certificates. A second IoT Rule sends presence events as `connection-event@1` to `device_connection_events`; a matching client id and certificate moves an `issued` credential to `enabled`, and a rotation disables the old credential only after that.

Ingest: the telemetry Rule sends what a device publishes on `lp/v2/<device_integration_id>/telemetry` and `/health` to the telemetry ingress queue as `provider-ingress@1`. The telemetry ingest worker admits it only when the client id is the thing name, the identity resolves through the trusted mapping, the DeviceIntegration, account and Device are active, and `principal()` is the thumbprint of an `enabled` credential of that DeviceIntegration; payload ownership fields are quarantined, never used. Admitted batches take the canonical pipeline with a deterministic ingress id. The device policy (`infra/opentofu/policies/device-policy.json`, proved by z3 in `tests/formal/test_device_policy_smt.py`) allows a device to connect only as its own thing and to publish only on its own three topics; it grants no Subscribe or Receive until Phase 8 (#25).

P5 `LimnopulseDomain` keys (no Scan, no GSI):

| Entity | PK | SK |
|---|---|---|
| Device credential | `DEVICE_INTEGRATION#<device_integration_id>` | `CREDENTIAL#<credential_id>` |
| Provisioning command | `DEVICE_INTEGRATION#<device_integration_id>` | `COMMAND#<command_id>` |
| Provisioning state | `DEVICE_INTEGRATION#<device_integration_id>` | `PROVISIONING#STATE` |
| Certificate binding | `CERT#<provider_key>#<certificate_fingerprint>` | `META` |
| Public key claim | `PUBLIC_KEY#<public_key_sha256>` | `META` |

## Authentication and tenant authorization

The access token authenticates a user; it does not grant tenant access by itself. Every tenant route resolves an active DynamoDB membership and then enforces the required role.

```text
JWT or local dev identity
  -> active tenant membership
  -> role check
  -> tenant-scoped repository access
```

Owner and admin roles may mutate Alert Rules. Member and viewer roles may list them.

## Phase 3A: Alert Rule configuration

Alert Rule identity consists of tenant, asset, optional component, and metric key. These fields cannot be patched. Mutable fields are name, operator, threshold, aggregation, window, duration, severity, channels, cooldown, and enabled state.

Supported metric keys are those of the metric catalog (`domain/metric_catalog.py`); a `device.*` key requires a component:

```text
water.temperature
water.ph
water.dissolved_oxygen
water.turbidity
water.salinity
device.battery_voltage
device.rssi
```

Rules support `<`, `<=`, `>`, and `>=`; `min`, `max`, `mean`, and `last`; warning/critical severity; and email/Telegram channel declarations. Channel declarations are configuration only in Phase 3A.

Windows and durations use compact values from 60 seconds through 24 hours, such as `60s`, `5m`, and `24h`. Cooldown is 60 through 86,400 seconds.

Changing semantic identity uses the replace endpoint. One DynamoDB transaction disables and versions the old rule, links both records, creates the replacement, records audit, and stores a 24-hour replay result. The same `Idempotency-Key` and payload returns that result; a different payload with the same key returns `409`.

The domain table exposes three sparse GSIs: `AlertEvaluationByDue` for 64
versioned evaluation buckets, `AlertEventsByTenantTime` for incident reads, and
`NotificationRelayByAvailableAt` for 64 versioned notification relay buckets.
Both one-shot processes discover work with paginated `Query`; they never Scan.

## Phase 3B: evaluation

The one-shot Go evaluator:

1. read active rules from `LimnopulseDomain`;
2. query bounded InfluxDB windows;
3. apply aggregation/operator thresholds;
4. use Redis only for cooldown and short deduplication;
5. atomically creates Alert Events, transitions and NotificationOutboxes;
6. exits; its systemd timer starts it again every 60 seconds (ADR-020).

One AlertEvent represents one continuous episode. Opening requires `duration`;
recovery occurs on the first complete, sufficiently covered, fresh and valid
clean window. No-data or query failure never resolves an incident. Phase 3B does
not publish SQS and does not change the Phase 3A API identity or replacement
contract.

## Phase 3C-A: email delivery

The one-shot relay expands an email outbox into deterministic immutable
deliveries, publishes compact SQS jobs, and conditionally records publication.
The continuous email worker uses fenced DynamoDB leases and attempt
transactions, rechecks membership/suppression, rate limits SES calls and retries
typed transient failures. A separate continuous SES-feedback worker, with its
own process and principal (ADR-020), reconciles SES feedback routed by
EventBridge. Duplicate jobs are safe; DynamoDB, not SQS or Redis, owns identity
and state.

Opening and recovery are separate deliveries. A recovery delivery depends on a
succeeded opening delivery and is cancelled when the opening was not sent.
Hard bounce and complaint feedback create a hashed suppression record without a
plain address. The normalized address and rendered content remain durable only
on the Delivery snapshot; Attempt rows and telemetry do not duplicate them.

Neither worker consumes any DLQ automatically, and the EventBridge routing DLQ
is not a worker input. Phase 3C-A exposes no public Delivery/Attempt API.

## Phase 3C-B: Telegram binding and delivery

FastAPI exposes a Cognito-exempt `POST /webhooks/telegram` whose Telegram secret
header is checked before the bounded body. A separate one-time token establishes
a durable verified binding; authenticated preference updates retain active
tenant membership and optimistic locking. The webhook never enables delivery.

The relay expands Telegram schema-v2 outboxes into immutable plain-text
Deliveries and sends compact, chat-ID-free jobs to a dedicated queue. The
Telegram worker rechecks membership, preference, binding, destination and Alert
Event state, transactionally fences each Attempt, uses Redis only for atomic
global/destination rate limiting, and calls Bot API `sendMessage` without parse
mode or link preview. Definite destination failures suppress the destination;
unconfirmed sends become terminal `unknown` without automatic resend.

Deferred Telegram outboxes are migrated through explicit-tenant paginated
`Query` with `limnopulse-admin backfill-telegram`; no Scan is used. Email remains
schema v1 and keeps its prior identity, queue, SES and feedback semantics.
WhatsApp, SMS and mobile push remain later commercial/product decisions.

## Security boundaries

- InfluxDB, Redis, and DynamoDB are service-side resources; clients do not connect directly.
- Redis is cache/ephemeral coordination, never source of truth or durable queue.
- Tenant/pond/device target mismatches return `404` to avoid cross-tenant disclosure.
- Conditional writes and expected versions prevent silent lost updates.
- Notification jobs and SES events are at-least-once; deterministic identities,
  leases, fencing and transactions make duplicate processing safe.
- SES feedback associations trust only provider message ID plus exact
  `delivery_id`/`attempt_id` tags; provider destination arrays are discarded.
- Secrets, raw tokens, and idempotency keys are excluded from domain/audit records.
- Telegram webhook secret, binding token and Cognito token have disjoint trust
  boundaries; only the binding-token digest is stored.
- Private Telegram chat IDs and rendered text remain only on durable Delivery
  snapshots and never enter jobs, logs or metrics.
- IAM, network exposure, real remote state, and secret management require environment-specific hardening before production deployment.
