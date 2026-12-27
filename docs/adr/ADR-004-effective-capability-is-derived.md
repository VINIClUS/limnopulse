# ADR-004 — Effective capability is provider/model/instance/runtime-derived.

**Status:** Accepted. [ADR-026](ADR-026-health-is-derived-from-received-evidence.md) exempts Device offline from the hysteresis of the implementation gate, because one durable timestamp decides it; the Device still cannot return to `healthy` on one receipt.

## Context

Provider implementation, model profiles, discovered evidence, per-instance overrides, and current health can disagree. A single mutable boolean would overstate what a device can currently do.

## Decision

Effective capability is derived from connector/provider implementation, model profile, discovered evidence, instance override, and current runtime health rather than stored as one authoritative flag.

## Consequences

APIs can explain support versus availability and avoid stale promises. Consumers retain provenance; entitlement, authorization, risk, operational preconditions, and physical verification remain independent execution gates.

## V4 traceability

V4 §§9, 11, 24 Phases 1, 5, and 6, plus §27 preserve this layered capability rule.

## Implementation gate

Phase 1 freezes declarations and provenance. Provider and health phases must prove derivation; Phase 8 treats effective capability as one input while enforcing entitlement, authorization, risk, preconditions, and physical verification separately. Phase 6 must prove identical, reordered, and replayed health evidence produces deterministic Device and Component health transitions, keeping health-derived effective-capability inputs stable.

Phase 6 health transitions must apply evidence-based hysteresis around thresholds; threshold-flapping measurements must not repeatedly toggle Device or Component health or effective capability.

## Non-goals

This record does not infer physical safety from billing tier, firmware strings, provider acceptance, or a device's self-assertion alone.
