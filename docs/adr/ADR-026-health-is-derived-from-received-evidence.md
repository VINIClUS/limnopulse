# ADR-026 — Health is derived on read from received evidence.

**Status:** Accepted

## Context

Phase 6 needs Device, Component and Connector health, calibration provenance, and stale and offline semantics. Three facts limit how to build them:
- The alert evaluator and the observation summary count only points whose `quality_state` is `valid`. No existing probe has a calibration record. Writing `calibration_unknown` on points would stop every current alert rule, and writing `impossible_jump` could hide a real oxygen crash.
- [ADR-006](ADR-006-telemetry-has-three-timestamps.md) already keeps monotone last-received marks per Component and Device, and a health row per connector. A replay never advances them.
- The production node has almost no spare CPU request, so a new worker that keeps health snapshots would need capacity freed first.

## Decision

The API derives health when it is asked, with a pure function in `limnopulse_core.domain.health` under a versioned policy, `health-policy@1`. The evidence is the ingest marks, the connector row, the calibration records, a two-hour window of observations, and the latest observation of each metric in the last seven days. Nothing stores a health snapshot.

- **Clock.** Only `received_at` decides freshness and connectivity. `ingested_at` is never used, and a point flagged `replay` is not evidence. Readings are also judged in the order they were received, because a device clock can be wrong or be corrected. When a device sends new readings first and older stored ones later, the older ones are judged last. A clock step inside a run of jumps breaks that run, so that warning can disappear until enough new readings arrive.
- **Limits.** Sensors report every 5 minutes. A Component is stale when its last reading is more than 15 minutes old. A Device is offline when nothing was received for more than 20 minutes.
- **Hysteresis.** A finding about values enters after three consecutive bad readings and leaves after three consecutive good ones. Freshness is lost after one gap above the limit and returns after two receipts within it. A finding also leaves when its readings are older than the two-hour window.
- **Metrics that stop.** A metric seen in the last seven days that has no reading in the window is stale, so it does not disappear. A metric that the probe declares is never forgotten.
- **Single marks.** Device offline and the Connector state come from one durable timestamp, so they have no run rule. This narrows ADR-004 for that finding only: a Device cannot return to `healthy` on one receipt, because its Components need more. A rule on `health.device_offline` needs its own enter and exit conditions (#77).
- **Point quality.** `quality-policy@1` does not change, and no new `quality_state` is written. Range, jump, freshness and calibration findings are health evidence only. Gaps in the message sequence are reported as not evaluated.
- **Calibration.** Records are append-only, per Component and metric, with a source set by the server. A correction is a new record, and for the same calibration time the one recorded last counts. The status is `unknown`, `current` or `overdue`. An unknown calibration does not change the state, and an overdue one is a warning. A record without a declared validity lapses after 90 days, and the response says which rule applied.
- **Presence.** MQTT disconnection events stay uncollected, because a device may connect, publish and disconnect on each reading.
- **Condition keys.** `health.telemetry_stale`, `health.device_offline`, `health.component_degraded`, `health.calibration_overdue` and `integration.sync_failed` are frozen for the generalized alert rules (#77).

## Consequences

- Health cannot drift from its evidence, and the same evidence always gives the same answer, in any order.
- Existing alert rules behave as before. A rule cannot react to health until #77.
- Each Component or Device health request costs two observation queries. A list of many Devices needs a different read path before it can show health for all of them.
- There is no health history. A past state can be recomputed only while its observations and marks are available.
- A reading that a Device sends again in a new message replaces the stored point and counts as received again. Good readings sent again after bad ones can therefore end a finding early.
- A Device with many Components costs more to read, and one late reading makes the query cover the whole time since that reading for all of them. A query that passes its time limit counts as a failed observation store, so the answer is never `healthy`.
- A reading dated more than seven days before it was received is missed once a newer reading arrives, because the queries do not read the whole history.
- When the observation store fails, the API still answers from the durable rows, and the affected dimensions are `inconclusive`.
- Changing a limit is a new policy version, not an edit of `health-policy@1`.

## V4 traceability

V4 §§10.3, 10.5, 11, 16.2 and 24 Phase 6 define the health dimensions, the calibration boundary and the condition keys. This record closes the Phase 6 gates of [ADR-004](ADR-004-effective-capability-is-derived.md), [ADR-006](ADR-006-telemetry-has-three-timestamps.md) and [ADR-008](ADR-008-hardware-accuracy-remains-customer-vendor-owned.md). V4 §20.3 lists `HEALTH#CURRENT` rows; this record replaces them with derivation on read. ADR-006 left the point-level sequence flags to Phase 6: they stay unwritten, because the counter counts messages and nothing says that each Component reports in each message.

## Implementation gate

- Reordered, duplicated or replayed evidence must give the same health result.
- Missing, truncated, unavailable or inconclusive evidence must never read as `healthy`.
- Alternating good and bad readings must not toggle the state or the effective capability availability.
- Unknown calibration must stay distinct from overdue calibration, and no response may claim certified accuracy.
- The alert evaluator must select the same points as before this record.
- `formal/tla/HealthTransitions.tla` models the evidence, the clock and the hysteresis, and its expect-fail mutants must fail.

## Non-goals

This record does not add alert rules on health conditions, evaluate battery, signal, noise or redundant probes, certify a sensor, or store health history.
