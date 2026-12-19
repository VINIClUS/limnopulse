# ADR-022 — AWS IoT Core is the only device ingress.

**Status:** Accepted. [ADR-023](ADR-023-telemetry-streams-through-kinesis-and-flink.md) later replaced the telemetry ingress queue with a Kinesis stream: the rule now writes to the stream, and the gate below reads "stream" where it says "queue".

## Context

Phase 3 shipped a custom HTTPS ingress: the `ingress` service (`POST /ingest/v2/observations`) with bearer ingest credentials under the provider key `https_direct`, DynamoDB idempotency receipts and in-process rate limits. Phase 5 added the AWS IoT Core adapter: one X.509 certificate per DeviceIntegration, enrolled from a device-generated CSR, and an IoT rule that writes `provider-ingress@1` messages to the same telemetry ingress queue. Two device ingresses meant two authentication models, two idempotency mechanisms, an extra image, IAM user and public route, and every ingest rule had to hold on both paths.

## Decision

AWS IoT Core is the only device ingress. A device publishes with its certificate to `lp/v2/<device_integration_id>/telemetry` or `lp/v2/<device_integration_id>/health`; the IoT telemetry rule sends a `provider-ingress@1` message to the telemetry ingress queue, and the telemetry ingest worker maps it to its DeviceIntegration, tenant, device and components from trusted records alone.

The HTTPS ingress service, its image, route and IAM user, ingest credentials, receipts, the `https_direct` provider key and the `https` source type are removed. `telemetry-ingress@1` remains an internal envelope: the worker accepts it only when `replay` is set, which only the operator quarantine replay does. The OpenTofu `aws_iot` switch is folded into `telemetry_ingress`, so device ingest is one switch.

## Consequences

There is one device authentication model and one producer of ingest messages. The IoT rule delivers at least once, and the deterministic `provider_ingress_id` keeps redelivery idempotent. ADR-001 still holds: the domain stays provider-neutral under the key `mqtt_direct`, so another transport, such as a vendor-cloud webhook, returns as a new adapter under its own record. Devices must speak MQTT over TLS with a client certificate. Delivery builds and promotes four images instead of the five ADR-021 listed. The pilot's InfluxDB points written through HTTPS were deleted at the cutover, because the reader rejects the removed source type.

## V4 traceability

V4 §§8 and 15 list direct HTTPS among the ingestion paths. This record narrows the implemented device path to the §14 AWS IoT adapter and keeps the §13 provider-neutral integration contracts, so §15 connectors can return as adapters. The §10 canonical telemetry contract and the §24 Phase 3 queue, worker, quarantine and DLQ semantics are unchanged.

## Implementation gate

Device telemetry and health must reach the telemetry ingress queue only through the AWS IoT telemetry rule; no service may accept device telemetry over HTTPS.

The telemetry ingest worker must reject a `telemetry-ingress@1` message that is not an operator replay.

`tests/unit/test_adr022_iot_only_ingress.py` must fail on a reintroduced ingress package or `Dockerfile.ingress`, an API route under `/ingest`, an `https_direct` or `lpi_` literal in the packages, or a non-replay envelope the worker accepts.

## Non-goals

This record does not remove the provider-neutral IntegrationAccount and DeviceIntegration contracts, run a LimnoPulse-operated MQTT broker, change the canonical telemetry model, or decide how vendor-cloud connectors authenticate.
