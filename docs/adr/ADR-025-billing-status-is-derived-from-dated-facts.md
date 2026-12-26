# ADR-025 — Billing status is derived from dated facts; enforcement starts in audit mode.

**Status:** Accepted

## Context

[ADR-010](ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md) makes Stripe an adapter and keeps PlanVersion and EntitlementSnapshot canonical. It leaves open the values and the mechanism: how long each degradation step lasts, what counts against a quota, who moves a tenant from one status to the next, and how billing starts on a system that already has tenants.

These facts constrain the answer:

- A status that a worker must write is wrong while that worker is down. The billing worker is a single replica on a node with little spare CPU.
- Stripe delivers events more than once and in any order, and says not to order them by `created`.
- A Pix Automático charge can take up to seven days to settle, retries included.
- Every promotion ships all of `main`, so billing code reaches production before Stripe is configured.
- A fish pond can lose its stock in one night. Stopping its monitoring is the most harmful action this subsystem can take.

## Decision

**Status is computed when it is read.** BillingAccount and EntitlementSnapshot store dated facts: trial end, first unpaid date, period end, cancellation date. One pure function returns the effective status for a given instant. No worker has to run for a status to change, and the worker only records the transition in the audit and sends the notice.

| Effective status | Starts | Ends |
|---|---|---|
| `trial` | tenant creation | 14 days later |
| `active` | a paid subscription, or an internal plan without a provider | first unpaid date, or the end of the period if canceled |
| `grace` | first unpaid date | 7 days later |
| `restricted` | end of `grace`, or end of `trial` without a subscription | 14 days later |
| `suspended` | end of `restricted` | payment |
| `canceled` | end of the paid period, after a cancellation the customer asked for | a new subscription |

The first unpaid date is the earliest date among the unpaid invoices, so a later failure never extends the grace.

| Action | `trial` | `active` | `grace` | `restricted` | `suspended`, `canceled` |
|---|---|---|---|---|---|
| Ingest telemetry | yes | yes | yes | yes, existing devices | no |
| Critical notifications | yes | yes | yes | yes | nothing new to report |
| Create a resource within the quota | yes | yes | no | no | no |
| Read history within the plan horizon | yes | yes | yes | yes | for 30 days, then no |
| Critical SMS within the budget | no | per plan | per plan | per plan | no |
| Manual or assisted command | no | per plan | manual only, per plan | no | no |
| Automatic policy | no | per plan | no | no | no |

History that is no longer readable is not deleted. Archiving, decommissioning and any other release of a resource are always allowed.

**The PlanVersion catalog is code.** The launch catalog is a frozen constant with a pinned digest and a vector in `testdata/`. A changed value fails the build; a new value needs a new version. An Enterprise PlanVersion is a contract record written once by an operator, with every field explicit. The snapshot stores the PlanVersion ID and never the limits. Stripe Price IDs are configuration of each environment.

**Counters always run; the flag only decides whether a create is denied.** Each create or release changes its UsageCounter in the same transaction as the resource. When enforcement is on, that transaction also checks the snapshot version and the limit, so a downgrade or a suspension that lands in between makes it fail. A release is conditioned on the previous status of the resource, not only on its version. Recompute reads the counter version, counts by consistent Query, and writes only if that version did not change.

| Dimension | Counts |
|---|---|
| Sites | not archived, the default site included |
| Devices | not decommissioned |
| Components | not replaced or decommissioned, default components included |
| Connector accounts | IntegrationAccounts that are not revoked and whose provider is not a direct device path |
| Active alert rules | enabled and not replaced |

The system creates the default site and the default component of a device as a consequence of an allowed request. They are counted and never denied. Push destinations are limited per user; the limit is in the PlanVersion, and enforcement starts when that resource exists.

**Audit mode comes first, and trials start with enforcement.** `BILLING_ENFORCEMENT` is `audit` by default. In audit mode every decision is computed and logged, and nothing is denied. A tenant created in audit mode gets the grandfathered PlanVersion, like every tenant that existed before billing. A trial that started in audit mode would already be over on the day enforcement starts, and every tenant would be suspended at once. Enforcement may be turned on only after a preflight proves that every tenant has a snapshot and initialized counters.

**Webhooks carry identifiers.** The webhook verifies the signature, checks the mode and the event type, and queues the event ID, the type, the object IDs, the mode and the timestamps. The worker reads the account version, retrieves the current objects from Stripe, and writes only if that version did not change. A periodic reconciliation takes the same path, so a lost event is repaired without a special case.

**An unavailable store has two answers.** SMS and commands are denied. Telemetry waits and is retried: it is refused only after a successful read says `suspended` or `canceled`. A tenant without a snapshot keeps its ingestion and is reported by the preflight.

**Launch values.** Decided on 2026-12-26 under the owner's delegation for this phase:

| Decision | Value |
|---|---|
| Market and currency | Brazil in BRL. United States in USD is supported by the catalog, and stays off until its Price IDs are configured. |
| Enterprise SMS budget currency | USD. Another currency needs a new versioned design. |
| Trial, grace, restricted | 14, 7 and 14 days |
| History after the service stops | readable for 30 days; nothing is deleted |

## Consequences

- **A stopped worker does not suspend or restore anyone by itself.** It does delay the effect of a payment. The seven days of grace, the queue-age alarm and the reconciliation bound that delay.
- **Contention.** Creates of the same kind in one tenant conflict on the counter, and are retried with a bounded, jittered backoff.
- **The unpaid period is 21 days**, longer than the V5 screens propose. Those screens also promise new records during the grace, which ADR-010 limits. The screens must follow this record.
- **A second tenant of the same user gets its own trial.** No limit per user exists yet.
- **The evaluator does not read the billing status.** Without telemetry it keeps the last state and neither opens nor resolves an incident. The billing summary states that monitoring stopped, and when.
- **New code reaches production inactive.** Without Stripe configuration, Checkout and Portal answer 503 and the rest of the API is unaffected.

## V4 traceability

V4 §18.10 suggests the statuses and their behavior and leaves the durations to a published policy; this record publishes them. V4 §§18.11, 18.12 and 24 Phase 4 define the counters, the audit-only rollback and the grandfathered PlanVersion. The V4 paths under `src/` and `infra/` predate the workspace packages and `limnopulse-infra`.

## Implementation gate

- The status function must be total and deterministic, and must never move from a later step to an earlier one without a payment, a new subscription or a new plan. Property tests prove it.
- `formal/tla/QuotaCounter.tla` must show that no interleaving of create, release, recompute and suspension exceeds a limit or loses a count. `formal/tla/BillingConvergence.tla` must show that duplicated, reordered and lost events converge to the provider state.
- A z3 proof must show that the decision table never allows SMS or a command in `suspended` or `canceled`, and never denies a release.
- Tests must prove that audit mode denies nothing and counts everything, and that returning from enforcement to audit deletes no record.
- Tests must prove that a failed store read never drops telemetry.
- The name of the billing provider must stay out of the domain and of API v2.

## Non-goals

This record does not set subscription prices, enable the United States, enable SMS, build the billing screens, or delete data after a cancellation.
