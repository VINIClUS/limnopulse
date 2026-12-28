# LimnoPulse Current-State Inventory

**Execution baseline:** `main@141e108a479c983ed3a5efcbe729a30a43ab0ecb`<br>
**Runtime baseline:** `37dd32e68e4bd7d00993eeda38276420a775cc5c`
**Reconciliation:** `141e108` adds the approved V4 planning documents; `f0ce773` is the pre-#47 runtime baseline and includes the alert-evaluator runtime, frontend and lead API, production containers, and deployment configuration; `37dd32e` is the current main baseline and additionally includes feature-gated SES/EventBridge/Telegram delivery and conditional Telegram webhook behavior.

The nine rows below intentionally inventory V4 domain surfaces rather than every runtime feature; current-main additions outside this table include frontend/lead API, production containers/deployment, alert-evaluator changes, and feature-gated email/Telegram delivery and webhook behavior.

| Surface | Status | Evidence | V4 treatment | Owning phase |
|---|---|---|---|---|
| FastAPI control plane | `implemented` | `packages/api/src/limnopulse_api/main.py` | Preserve the existing API and composition boundary. | Phase 0 baseline |
| Tenant membership authorization | `implemented` | `packages/api/src/limnopulse_api/api/dependencies.py` | Preserve as a core invariant; authenticated identity is not tenant authority. | Phase 0 baseline |
| Pond/Device v1 and Influx reads | `implemented` | `tests/api/test_ponds_devices.py`, `tests/api/test_v2_observation_summary.py` | Preserve `/v1` Pond/Device; serve every telemetry read from canonical `/v2` observations. | Phases 1–2 |
| Alert evaluator and durable notifications | `implemented` | `internal/alertevaluator/state_machine.go`, `packages/core/src/limnopulse_core/domain/notification_handoff.py`, `testdata/notification_handoff_vectors.json`, `ops/novu/workflows/*.json` | Preserve the evaluator and the durable outbox; hand content, channels, preferences and delivery to Novu Cloud (ADR-024). | Phases 6–7A |
| OpenTofu cloud foundation | `scaffold` | `scripts/dev/export_infra_contract.py`, `testdata/infra/iam_required.json` | Extend incrementally with phase-owned resources; scaffold is not deployed capability. | Phase 3 onward |
| Site/Asset/Component/Deployment | `planned` | `docs/superpowers/specs/2026-08-16-limnopulse-platform-redesign-tech-spec-v4.md` | Add behind `/v2` with additive storage and `/v1` compatibility projection. | Phase 1 |
| AWS IoT direct adapter | `implemented` | `packages/core/src/limnopulse_core/adapters/aws_iot.py`, `packages/workers/src/limnopulse_workers/aws_iot_provisioning.py`, `testdata/infra/aws_iot.json` | Keep AWS identifiers and credentials in integration records behind the adapter; the only device ingress (ADR-022), streaming through Kinesis to the self-hosted Flink job (ADR-023), on while `telemetry_ingress` is true. | Phase 5 |
| Billing/Push/SMS/commands | `planned` | `docs/superpowers/specs/2026-08-16-limnopulse-platform-redesign-tech-spec-v4.md` | Add through canonical internal contracts and replaceable provider or safety adapters. | Phases 4, 7B, 7C, 8 |
| Device permanently bound to a pond | `obsolete` | `packages/core/src/limnopulse_core/domain/entities.py` | Replace canonical v2 `pond_id` with temporal Deployment while projecting legacy behavior. | Phase 1 |

The execution baseline above is the frozen approved V4 planning point. Issue #28 originally branched from `main@e95d3eee9c813e3946d43f297071a80b62dd123b`; after Issue #27 merged, the branch was updated with the pre-#47 `main@f0ce773a08131c340a54d12824427a5a3fcbb25a`, then reconciled with current `main@37dd32e68e4bd7d00993eeda38276420a775cc5c`. The current-main runtime additions are included in the runtime baseline; documentation and tests after that baseline do not change runtime behavior.

**Worker runtime after the baseline:** [ADR-020](adr/ADR-020-each-worker-role-is-a-supervised-process.md) later gave each worker role its own supervised process, and epic #180 moved them to Kubernetes: the Go roles run from the `go-workers` image as CronJobs and Deployments, the AWS IoT provisioning worker as a Deployment from the `python-workers` image, and, since [ADR-023](adr/ADR-023-telemetry-streams-through-kinesis-and-flink.md), telemetry ingest as the `telemetry-stream` PyFlink Deployment, all delivered through Argo CD from `limnopulse-gitops`. It changes no row above.

**Notifications after the baseline:** [ADR-024](adr/ADR-024-novu-cloud-delivers-notifications.md) replaced the SES, EventBridge and Telegram delivery path that the baseline paragraphs describe. The `notification-relay` calls Novu Cloud directly; the email, SES feedback and Telegram workers, their queues, the Telegram webhook and the preference routes are removed. In the Billing/Push/SMS/commands row, Push and SMS would be Novu integrations, and both stay deferred.

**Health and calibration after the baseline:** [ADR-026](adr/ADR-026-health-is-derived-from-received-evidence.md) derives Device, Component and Connector health on read, from the ingest marks and the stored observations, and adds append-only calibration records. It adds five `/v2` routes, no workload, no table and no new point `quality_state`. The condition keys for alert rules on health are frozen; the rules themselves are in #77.

**Billing after the baseline:** [ADR-025](adr/ADR-025-billing-status-is-derived-from-dated-facts.md) derives the billing status from dated facts, and Stripe stays behind an adapter (ADR-010). It adds eight `/v1` billing routes, the Stripe webhook, usage counters in every write of a counted resource, and the `billing-worker` Deployment.

**Billing in production since:** 2026-12-27 for the API and 2026-12-28 for the worker, release `main-0352a43d18ced5cf74055852e873b13565233106`.

- **On:** the billing worker, with `BILLING_ENFORCEMENT=audit`. It counts usage and reconciles each tenant every 12 hours. Each denial of a create or a history read appears in the API log, and so does a create whose billing record could not be read; for telemetry only a count of the readings that would be dropped is recorded. Nothing is denied to a user. Every tenant has the plan `grandfathered@1`.
- **Not active:** Stripe. No key is configured, so subscription, Checkout, the portal, plan change preview, plan changes and the webhook answer 503. No notice of billing was sent. The adapter is proven only against fakes and stripe-mock, and has never run against Stripe.
- **Not built:** the billing screens and the message for a denied request (#226). Critical SMS (ADR-024), commands (#25) and Push destinations have entitlement rules and no runtime.
- **Changed for every request:** the DynamoDB client of the API waits 1 second to connect and 5 seconds to read, and makes 4 attempts in all.

In the Billing/Push/SMS/commands row, billing is no longer only planned. What is missing before `enforce` is in [#232](https://github.com/VINIClUS/limnopulse/issues/232) and [#226](https://github.com/VINIClUS/limnopulse/issues/226). The procedures are in the [billing runbook](runbooks/billing.md).
