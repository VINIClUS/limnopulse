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
| Phase 3C | Current | one-shot outbox relay with one Novu trigger per active member, run confirmation, notification session for the panel Inbox (ADR-024) |
| Phase 4 | Current, in audit mode | plan catalog, usage counters, billing status, Stripe adapter and webhook, billing worker, notices (ADR-010, ADR-025); no provider is configured |
| Phase 6 | Current | Device, Component and Connector health derived on read, calibration records, Device health in the panel (ADR-026) |

“Current” means implemented in this repository. “Target” is architectural direction and must not be interpreted as a deployed capability.

## System view

```mermaid
flowchart LR
    IotDevice[AWS IoT device] -->|X.509 certificate| IotCore[AWS IoT Core]
    IotCore -->|telemetry Rule| Stream[Kinesis Telemetry Stream]
    IotCore -->|presence Rule| ConnectionEvents[SQS Device Connection Events]
    Stream --> Firehose[Firehose] --> Archive[(S3 Telemetry Archive)]
    Stream --> StreamJob[Telemetry Stream Flink Job]
    StreamJob --> Influx[(InfluxDB)]
    StreamJob --> Dynamo
    StreamJob -->|dead letters| Archive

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
    Relay -->|trigger and run lookup| Novu[Novu Cloud]
    Relay -->|handoff state| Dynamo
    API -->|signed subscriber token| Novu
    Novu --> Inbox[Panel Inbox] --> User
    Novu --> SES[Amazon SES]
    Novu --> Telegram[Telegram Bot API]
    API --> ProvisioningCommands[SQS Provisioning Commands]
    ProvisioningCommands --> ProvisioningWorker[AWS IoT Provisioning Worker]
    ConnectionEvents --> ProvisioningWorker
    ProvisioningWorker --> IotCore
    ProvisioningWorker --> Dynamo
    ProvisioningWorker --> Audit

    Stripe[Stripe] -->|signed events| API
    API -->|checkout, portal and plan changes| Stripe
    API --> BillingEvents[SQS Billing Events]
    BillingEvents --> BillingWorker[Billing Worker]
    BillingWorker -->|current objects| Stripe
    BillingWorker -->|facts, counters, notices| Dynamo
    BillingWorker --> Audit
```

All shown edges are present repository responsibilities or local/cloud
scaffolds. The Novu integrations remain environment-specific configuration, and so
does Stripe: no environment has its keys yet.
AWS IoT Core is the only device ingress
([ADR-022](adr/ADR-022-iot-core-is-the-only-device-ingress.md)); its edges exist
while the OpenTofu variable `telemetry_ingress` is on.

## Worker runtime

Each worker role is its own supervised process, with its own failure boundary,
configuration, IAM principal and alarms
([ADR-020](adr/ADR-020-each-worker-role-is-a-supervised-process.md)).
[`ops/workers/roles.yaml`](../ops/workers/roles.yaml) is the role table.

- **Go roles** are static executables in the `go-workers` image. The evaluator, the relay
  and worker-monitor are Kubernetes CronJobs that run every minute.
  `limnopulse-admin` is an operator CLI with no workload.
- **The telemetry stream job** is a Deployment from the `telemetry-stream` image (a PyFlink job in a
  local Flink mini-cluster, ADR-023) and **the AWS IoT provisioning worker** a Deployment from the
  `python-workers` image, both observed through their `healthcheck` exec probe.
- **The billing worker** is a Deployment from the same `python-workers` image, with one replica and
  the same kind of probe. It runs a pass at start and every 12 hours.
- **One release tag** moves all five images together, promoted by a pull request in
  `limnopulse-gitops` (epic #180).
- **worker-monitor** reads the Kubernetes API and publishes `Limnopulse/Workers`
  `UnitHealthy` for each enabled workload.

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

## V4 P3 telemetry ingest worker

Device telemetry reaches the telemetry stream only through the AWS IoT telemetry Rule (ADR-022; see the P5 section below), and the stream replaced the P3 ingress queue (ADR-023). The stream carries `provider-ingress@1` records from the Rule, partitioned by `device_integration_id`, and, only from the operator quarantine replay, `telemetry-ingress@1` envelopes with `replay` set; the job rejects any other `telemetry-ingress@1` record as an invalid envelope. A Firehose delivery stream archives every record in S3. The API wires the integration-lifecycle repository (with the audit table for the D23 audit items) and never a client for the telemetry stream; its SQS clients are the P5 provisioning-commands producer and, when Stripe is configured, the P4 billing-events producer. It mounts the 2 owner/admin IntegrationAccount and DeviceIntegration status transitions and, with the five P5 device credential routes, had 60 tenant routes (24 `/v1`, 36 `/v2`), with `/v1` and its OpenAPI golden unchanged. ADR-024 later removed the five `/v1` preference and Telegram binding routes and added one `/v2` route, which leaves 56 (19 `/v1`, 37 `/v2`); P6 adds five `/v2` routes, for 61 (19 `/v1`, 42 `/v2`); P4 adds eight `/v1` billing routes, for 69 (27 `/v1`, 42 `/v2`).

Job (ADR-020, ADR-023): `python -m limnopulse_stream` runs from its own image (`limnopulse_stream` in `packages/stream`, with its own lock, `Dockerfile.telemetry-stream`, `ghcr.io/viniclus/limnopulse/telemetry-stream`), as the `telemetry-stream` compose service in profile `ingestion` locally and as the `telemetry-stream` Deployment in production. It starts a PyFlink job in a local Flink mini-cluster with parallelism 1: the connector's `KinesisStreamsSource`, built through the PyFlink gateway, reads the stream; records are keyed by DeviceIntegration; and a keyed process function delegates every record and timer to `KeyedRetryQueue`, which holds each key's pending records in order in Flink state. `build_ingest_queue(settings)` composes the DynamoDB and S3 clients (finite botocore timeouts), a synchronous InfluxDB write API, the P2 normalizer, pipeline and write service, the P3 repositories and `IngestMessageProcessor`; it never calls `create_app`. Checkpoints go to the pod's volume every 60 s, are retained on cancellation, and a start restores the newest one. `main()` exits 78 (a configuration error) unless the stream ARN is set, and a missing archive bucket fails the Flink job when its function opens; SIGTERM cancels the job and exits 0, and a failed job exits 1. The supervisor marks a liveness stamp while the job runs, and the `healthcheck` subcommand answers from the stamp alone. In production it runs as the dedicated `telemetry_stream` IAM user with its own InfluxDB write token, and never loads the API's secrets.

**Rollback:** set the `telemetry-stream` replicas to 0 in `limnopulse-gitops`, as in the [telemetry ingest runbook](runbooks/telemetry-ingest.md#rollback). Records stay in the stream for 24 h and in the archive for 365 days.

## V4 P4 billing

Stripe takes the money; LimnoPulse decides what a tenant may do ([ADR-010](adr/ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md), [ADR-025](adr/ADR-025-billing-status-is-derived-from-dated-facts.md)). No decision calls Stripe.

- **Plans.** The PlanVersion catalog is code, in `limnopulse_core.domain.plans`, with a pinned digest and a vector in `testdata/`. Stripe Price IDs are configuration.
- **Status.** The account and its snapshot hold dated facts. The pure function `effective_status` in `limnopulse_core.domain.billing` gives the status for an instant. Only a recorded stop ends the service.
- **Decisions.** `limnopulse_core.domain.entitlement_decisions` holds the table of actions and statuses. The API uses it for creates and history reads, and the telemetry stream job for each reading. In `audit` the result is not applied: the API logs it, any decision other than `allow` as a warning, and the stream job counts only the readings that it would drop.
- **Counters.** A write that changes a counted resource changes its counter in the same transaction. In `enforce` the transaction also checks the limit and the snapshot version.
- **Events.** `POST /webhooks/stripe` verifies the signature and queues identifiers only. The billing worker reads the current objects from Stripe and writes only if the account did not change.
- **Passes.** Every 12 hours the worker reconciles and recounts every tenant, so a lost event is repaired. It writes notices to the notification outbox only in `enforce`.

```text
GET  /v1/tenants/{tenant_id}/billing/{summary|entitlements|plans|subscription}
POST /v1/tenants/{tenant_id}/billing/{checkout-sessions|portal-sessions|plan-change-preview|plan-changes}
POST /webhooks/stripe
```

Owner and admin act on billing, and each of those decisions is audited. The specs are `BillingConvergence`, `QuotaCounter`, `SmsBudget`, `PlanChange`, `ProviderKeys` and `PassMetrics` in `formal/tla`, and `tests/contracts/test_p4_acceptance_gate.py` maps every clause of the normative sections of the two records to its proof. Procedures are in the [billing runbook](runbooks/billing.md).

P4 `LimnopulseDomain` keys (no Scan, no GSI):

| Entity | PK | SK |
|---|---|---|
| Billing account | `TENANT#<tenant_id>` | `BILLING#ACCOUNT` |
| Entitlement snapshot | `TENANT#<tenant_id>` | `BILLING#ENTITLEMENTS` |
| Usage counter | `TENANT#<tenant_id>` | `USAGE#<dimension>` |
| Open checkout | `TENANT#<tenant_id>` | `BILLING#CHECKOUT` |
| Plan change | `TENANT#<tenant_id>` | `BILLING#PLAN_CHANGE` |
| Plan change answer | `TENANT#<tenant_id>` | `BILLING#PLAN_CHANGE_ANSWER#<request_hash>` |
| Provider key attempt | `TENANT#<tenant_id>` | `BILLING#PROVIDER_KEY#<purpose>` |
| SMS budget | `TENANT#<tenant_id>` | `SMS_BUDGET#<YYYY-MM>` |
| SMS reservation | `TENANT#<tenant_id>` | `SMS_RESERVATION#<YYYY-MM>#<reservation_id>` |
| Billed tenant | `BILLING#TENANTS` | `TENANT#<tenant_id>` |
| Provider customer | `BILLING_CUSTOMER#<provider>#<customer_id>` | `META` |
| Event receipt | `BILLING_EVENT#<provider>#<event_id>` | `META` |
| Enterprise PlanVersion | `PLAN#<plan_key>` | `VERSION#<six digits>` |

Only the event receipt and the plan change answer expire (`expires_at`).

## V4 P5 AWS IoT direct adapter

AWS IoT is an integration adapter, not the Device domain (ADR-001). AWS names appear only in `limnopulse_core.adapters.aws_iot*`, the `aws-iot-provisioning` worker and OpenTofu; the domain stores them as the opaque, bounded `provider_details` of a DeviceIntegration and its credentials, under the neutral provider key `mqtt_direct`. It is the only device ingress (ADR-022). Every AWS IoT resource in `limnopulse-infra`'s `opentofu/iot.tf` exists while `telemetry_ingress` is true, and production runs the worker as the `aws-iot-provisioning` Deployment.

Provisioning (CSR only; LimnoPulse never sees a private key): the API validates the CSR, records the intent as a `COMMAND#` item idempotent by command id, and sends `provisioning-command@1` to the `provisioning_commands` queue. It holds no `iot:*` grant; its only P5 grant is `sqs:SendMessage` on that queue. The worker, as the `aws_iot_provisioning` IAM user, creates the thing `lp-<environment>-<device_integration_id>`, creates the certificate from the CSR, attaches the device policy and the thing principal (`EXCLUSIVE_THING`), and activates the certificate, persisting each provider result before the next step. Before every provider call it rechecks the DeviceIntegration and the command, so a decommission fences queued commands, and a scheduled reconcile retires orphan certificates. A second IoT Rule sends presence events as `connection-event@1` to `device_connection_events`; a matching client id and certificate moves an `issued` credential to `enabled`, and a rotation disables the old credential only after that.

Ingest: the telemetry Rule puts what a device publishes on `lp/v2/<device_integration_id>/telemetry` and `/health` on the telemetry stream as `provider-ingress@1`. The telemetry stream job admits it only when the client id is the thing name, the identity resolves through the trusted mapping, the DeviceIntegration, account and Device are active, and `principal()` is the thumbprint of an `enabled` credential of that DeviceIntegration; payload ownership fields are quarantined, never used. Admitted batches take the canonical pipeline with a deterministic ingress id. The device policy (`testdata/infra/device_policy.json`, proved by z3 in `tests/formal/test_device_policy_smt.py` and deployed byte-equal from `limnopulse-infra`) allows a device to connect only as its own thing and to publish only on its own three topics; it grants no Subscribe or Receive until Phase 8 (#25).

P5 `LimnopulseDomain` keys (no Scan, no GSI):

| Entity | PK | SK |
|---|---|---|
| Device credential | `DEVICE_INTEGRATION#<device_integration_id>` | `CREDENTIAL#<credential_id>` |
| Provisioning command | `DEVICE_INTEGRATION#<device_integration_id>` | `COMMAND#<command_id>` |
| Provisioning state | `DEVICE_INTEGRATION#<device_integration_id>` | `PROVISIONING#STATE` |
| Certificate binding | `CERT#<provider_key>#<certificate_fingerprint>` | `META` |
| Public key claim | `PUBLIC_KEY#<public_key_sha256>` | `META` |

## V4 P6 health and calibration

Health is derived when it is asked ([ADR-026](adr/ADR-026-health-is-derived-from-received-evidence.md)). No workload computes it and no row stores it. The pure rules are in `limnopulse_core.domain.health` under the versioned policy `health-policy@1`, and `formal/tla/HealthTransitions.tla` models their clock and hysteresis. Changing a limit is a new policy version.

```text
GET      /v2/tenants/{tenant_id}/components/{component_id}/health
GET      /v2/tenants/{tenant_id}/devices/{device_id}/health
GET      /v2/tenants/{tenant_id}/integration-accounts/{integration_account_id}/health
GET|POST /v2/tenants/{tenant_id}/components/{component_id}/calibrations
```

Every member role reads; owner and admin record calibrations. For one Component or Device request, the API reads the ingest marks and the current Deployments first, then the calibration records, then makes two observation queries: the readings received in the last 2 hours, and the latest reading of each metric in the last 7 days. The order matters: a mark that is newer than every reading means that evidence is missing. When the observation store fails, the answer comes from the marks alone and the affected dimensions are `inconclusive`, never `ok`.

| State | Meaning |
|---|---|
| `healthy` | freshness, range and change have enough recent evidence and no finding |
| `warning` | repeated jumps, an overdue calibration, a Component of the Device in `warning`, or some refused traffic of an account |
| `unknown` | evidence is missing, truncated, unavailable or inconclusive, the item is not in service, or an active account is silent |
| `degraded` | a metric stopped or has just come back after a gap, or a Component of the Device is degraded or worse |
| `unreliable` | the last run of readings is out of range |
| `failed` | a Component silent for the whole window, Device offline, an account in error, or an account with recent traffic and all of it refused |

Battery, signal, firmware, reboots, command reachability, noise, redundant probes and message sequence gaps are reported as `not_evaluated`. Calibration is reported beside the state as `unknown`, `current` or `overdue`. An unknown calibration does not change the state, and an overdue one is a warning; it is what an operator recorded, not a certificate of accuracy (ADR-008). Health writes no `quality_state`, so the alert evaluator selects the same points as before, and nothing that writes telemetry imports the health rules (`tests/unit/test_health_stays_out_of_ingestion.py`).

P6 `LimnopulseDomain` key (no Scan, no GSI, append-only):

| Entity | PK | SK |
|---|---|---|
| Calibration record | `COMPONENT#<component_id>` | `CALIBRATION#<performed_at>#<recorded_at>#<calibration_id>` |

The record, its idempotency receipt and one `LimnopulseAudit` row commit in one transaction, fenced by the Component version.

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

Alert Rule identity consists of tenant, asset, optional component, and metric key. These fields cannot be patched. Mutable fields are name, operator, threshold, aggregation, window, duration, severity, cooldown, and enabled state.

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

Rules support `<`, `<=`, `>`, and `>=`; `min`, `max`, `mean`, and `last`; and warning/critical severity. A rule does not name channels: severity selects the Novu workflow, and each member chooses channels in the Inbox preferences (ADR-024).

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
clean window. No-data or query failure never resolves an incident. Each
transition creates one outbox intent, without a channel. Phase 3B does not call
a notification provider and does not change the Phase 3A API identity or replacement
contract.

## Phase 3C: notification handoff to Novu

LimnoPulse decides who is notified and when; Novu Cloud owns content, channels,
preferences and delivery
([ADR-024](adr/ADR-024-novu-cloud-delivers-notifications.md)). The one-shot relay
expands each outbox intent into one deterministic Delivery per active member and
calls Novu with the delivery ID as `transactionId`. Before each call it takes a
lease, checks the membership and the alert event again and records the start of
the attempt. After an ambiguous result it looks the run up before it sends again.

A Delivery moves `pending → accepted → confirmed | failed | unknown`, or
`pending → cancelled | failed | unknown`. Novu accepts a trigger even when every
step fails later, so the relay reads the run after acceptance and only
then records `confirmed`. A recovery is sent only when its opening was accepted
or confirmed. `failed` and `unknown` raise a metric and an alarm; there is no
notification queue and no DLQ.

Severity selects the workflow, `alert-warning` or `alert-critical`. Their
definitions are versioned in `ops/novu/workflows/` and applied with
`scripts/dev/novu_workflows.py`. Each workflow has Inbox, email (SES) and
Telegram steps. LimnoPulse keeps no delivery or bounce record per channel.

`POST /v2/tenants/{tenant_id}/me/notification-session` gives an active member a
signed subscriber token for the panel Inbox, valid for 15 minutes. The token
carries the verified Cognito email, which Novu saves when the panel signs in.
Push and SMS are deferred, and SMS stays blocked until
budget and country checks run before the trigger. Procedures are in the
[notifications runbook](runbooks/notifications-novu.md).

## Security boundaries

- InfluxDB, Redis, and DynamoDB are service-side resources; clients do not connect directly.
- Redis is cache/ephemeral coordination, never source of truth or durable queue.
- Tenant/pond/device target mismatches return `404` to avoid cross-tenant disclosure.
- Conditional writes and expected versions prevent silent lost updates.
- The outbox lease and fencing allow at most one Novu call in flight per delivery;
  concurrent calls with one `transactionId` would duplicate the notification.
- The Inbox session needs a signed token of 15 minutes, minted by the API for an
  active member; the subscriber ID is opaque and different in each tenant.
- Secrets, raw tokens, and idempotency keys are excluded from domain/audit records.
- Email addresses, Telegram chats and rendered content are held by Novu and never
  enter delivery rows, logs or metrics. The Novu secret key stays in the relay and
  the API.
- IAM, network exposure, real remote state, and secret management require environment-specific hardening before production deployment.
