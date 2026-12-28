# ADR-025 — Billing status is derived from dated facts; enforcement starts in audit mode.

**Status:** Accepted

## Context

[ADR-010](ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md) makes Stripe an adapter and keeps PlanVersion and EntitlementSnapshot canonical. It leaves open the values and the mechanism: how long each degradation step lasts, what counts against a quota, who moves a tenant from one status to the next, and how billing starts on a system that already has tenants.

These facts constrain the answer:

- The billing worker is a single replica on a node with little spare CPU, so it will be down at times.
- Stripe delivers events more than once and in any order, and says not to order them by `created`.
- A Pix Automático charge stays in processing for three days, and can take up to seven to settle, retries included.
- Every promotion ships all of `main`, so billing code reaches production before Stripe is configured.
- A fish pond can lose its stock in one night. Stopping its monitoring is the most harmful action this subsystem can take.

## Decision

**Every step is computed when it is read, except the stop, which is recorded.** BillingAccount and EntitlementSnapshot store dated facts, and one pure function returns the effective status for a given instant. The worker keeps the facts current, records each transition in the audit and issues the notices.

| Effective status | Starts | Next step |
|---|---|---|
| `trial` | tenant creation | `restricted` after 14 days |
| `active` | a subscription whose first invoice is paid, or an internal plan without a provider | `grace` when something is unpaid; the stop, after a cancellation the customer asked for; `restricted`, after any other end of the subscription |
| `grace` | the unpaid date | `restricted` after 7 days |
| `restricted` | end of `grace`; end of `trial`; end of the last paid period, when the subscription ended for any other reason | the stop is due after 14 days |
| `suspended` | the recorded stop | a confirmed payment, or a void on a live subscription, that leaves nothing unpaid on the current subscription, a new subscription whose first invoice is paid, or an operator assignment |
| `canceled` | the recorded stop, when it comes straight from a cancellation the customer asked for, with no debt | a payment that leaves nothing unpaid on the current subscription and would not be followed at once by the same cancellation, a new subscription whose first invoice is paid, or an operator assignment |

**No passage of time stops a pond.** The service stops only when the worker records the stop instant, once, in a write that meets all of these conditions:

1. The stop is due: 14 days of `restricted` have passed, or the paid period ended after a cancellation the customer asked for.
2. For a tenant with a provider customer, the same pass retrieved the current objects from the provider, after the stop was due, and they still show that nothing was paid. A payment that the provider reports as in process postpones the stop, by at most seven days after it became due. An unpaid voucher, or a payment that waits for the customer, postpones nothing.
3. The notice of the stop was issued at least three days earlier. This does not apply to a cancellation the customer asked for.

A stopped worker can delay a stop. It never causes a stop for debt of a tenant that owes nothing at the retrieval, and the notice of three days still applies when the worker comes back. The stop and its notice are cleared when a payment is confirmed and nothing on the current subscription is unpaid, when a new subscription has its first invoice paid, or when an operator assigns a plan. They are also cleared when the debt is voided on a subscription that is still live. A void alone, after the subscription ended, does not clear them. A confirmed payment that the worker first sees after it recorded the stop clears them once nothing is unpaid, whether the rest was paid or voided, in any order. A payment that would be followed at once by the same cancellation keeps the recorded stop and its instant. The provider and the table share no transaction: a payment confirmed between the retrieval and the write is repaired by the next pass. The worker writes nothing from objects that it retrieved more than five minutes before the write. It retrieves them again.

**Rules for subscriptions and debt.**

- The current subscription is the oldest live one whose first invoice is paid and that has nothing unpaid. If each of them has something unpaid, it is the oldest one. When none is live, the recorded subscription stays current while it owes something, unless a newer first payment replaced it. Otherwise a subscription that owes something and had ended before a newer first payment does not count, because that payment replaced its debt. Among the rest, one that owes nothing and whose paid period is still running comes first, then one that owes something, then the others. Within each group, the one whose paid period ends last decides. A live or recorded subscription that owes something decides even while another ended subscription still has a paid period, and its stop needs a notice. Until its first invoice is paid, a subscription changes no fact: a declined or pending first payment neither restores a suspended tenant nor shortens a trial.
- When a new subscription has its first invoice paid, it replaces every dated fact of the earlier ones: unpaid date, cancellation, notice and stop.
- The unpaid date is set at the first failed attempt to charge a finalized invoice of the current subscription, or when its due date passes, even if the provider will retry. An invoice that is still settling, with no failed attempt, is not unpaid, even after its due date. Once the unpaid date is set, a payment in process alone does not clear it. The date is cleared when no invoice of the current subscription is unpaid at the retrieval. An overdue invoice whose payment is in process, with no failed attempt, still counts as unpaid here unless an invoice of that subscription was paid after the date. The instant of each payment comes from the provider, so the clearing by a payment does not depend on which pass sees that payment. If a charge fails after a pass cleared the debt, a new whole grace starts. A new failure that no pass separated from the older debt continues that debt, and its grace does not start again. An invoice marked uncollectible is unpaid: only a payment or a void settles a debt.
- The value of the unpaid date is the instant of the retrieval in which the worker first saw the debt, not the instant of the write. After an outage of the worker, the customer still gets the grace period, less at most the five minutes between the retrieval and the write. A later failure does not move the date.
- While something is unpaid, the unpaid date alone decides the steps. A cancellation request or a plan change does not advance, rewind or reset them, and neither does the end of the subscription, whoever ended it. A stop that follows `grace` or `restricted` is always `suspended`, even when another ended subscription becomes the current one. The one exception is a debt settled no later than the end of the last subscription: that tenant was `active` again, and the stop follows the end of the subscription.
- If that debt is paid or voided while the subscription is live, the tenant is `active` again. If it is paid or voided after the subscription ended, the tenant keeps the service until the end of the last paid period and then becomes `restricted`, starting no earlier than the instant at which the worker recorded it. An invoice counts as such a debt only if an attempt to charge it failed or it was settled after its due date. Settling any other invoice after the end starts no restriction. With several subscriptions, the end is the end of the last one.
- Debt that first appears after an ended subscription is already `restricted` sets no unpaid date. Voiding it does not start the restriction again.
- A plan assigned by an operator holds against every subscription, live or ended, until one has its first invoice paid after the assignment. The account stores the instant of the assignment.

| Action | `trial` | `active` | `grace` | `restricted` | `suspended`, `canceled` |
|---|---|---|---|---|---|
| Ingest telemetry | yes | yes | yes | yes, existing devices | no |
| Critical notifications | yes | yes | yes | yes | nothing new to report |
| Increase a counted resource within the quota | yes | yes | no | no | no |
| Read history within the plan horizon | yes | yes | yes | yes | for 30 days after the recorded stop, then no |
| Critical SMS within the budget | no | per plan | per plan | per plan | no |
| Manual command | no | per plan | per plan | no | no |
| Assisted command or automatic policy | no | per plan | no | no | no |

The history horizon is measured from now and, once a stop is recorded, from the stop instant. History that is no longer readable is not deleted. A change that does not increase a counted resource is never denied, whatever the status.

**The PlanVersion catalog is code.** The launch catalog is a frozen constant with a pinned digest and a vector in `testdata/`. A changed value fails the build; a new value needs a new version. It holds only entitlements that something enforces or that a later phase must check. The snapshot stores the PlanVersion ID and never the limits. Stripe Price IDs are configuration of each environment. An Enterprise PlanVersion is a contract record written once by an operator, with every field explicit.

| Entitlement | Trial | Starter | Farm | Pro | Business | Grandfathered |
|---|---:|---:|---:|---:|---:|---:|
| Sites | 1 | 1 | 3 | 10 | 50 | 50 |
| Devices | 2 | 5 | 25 | 100 | 500 | 500 |
| Components | 4 | 15 | 75 | 300 | 1500 | 1500 |
| Connector accounts | 0 | 0 | 1 | 5 | 20 | 20 |
| Active alert rules | 3 | 20 | 100 | 500 | 2000 | 2000 |
| History horizon in days | 7 | 30 | 90 | 365 | 730 | 730 |
| Push destinations per user | 1 | 2 | 3 | 5 | 10 | 10 |
| Critical SMS | per ADR-010 | per ADR-010 | per ADR-010 | per ADR-010 | per ADR-010 | none, all limits zero |
| Manual commands | no | no | yes | yes | yes | no |
| Assisted commands | no | no | no | yes | yes | no |
| Automatic policies | no | no | no | no | no | no |

**Counters always run.** A counted resource is one that satisfies the predicate below. Any write that changes which resources satisfy it updates the UsageCounter in the same transaction, in one action per dimension: it adds the net difference, which can be zero, and always advances the counter version. Enabling a disabled alert rule is an increase; replacing an enabled rule with another has a net difference of zero. Under enforcement, a transaction with a net increase also checks the snapshot version and the limit, so a downgrade or a suspension that lands in between makes it fail. Every write of an SMS budget period, the alignment on a denial included, is conditional on the version of the period that it read, and advances it.

| Dimension | Counts |
|---|---|
| Sites | not archived, the default site included |
| Devices | not decommissioned |
| Components | not replaced or decommissioned, default components included |
| Connector accounts | IntegrationAccounts that are not revoked and whose provider is not a direct device path |
| Active alert rules | enabled and not replaced |

- The previous value of the predicate is fenced by the write itself: by the previous status, or by a consistent read whose version the write then requires.
- A request that creates a default site or a default component is checked for that resource too, and is denied as a whole before anything is written.
- Recompute reads the counter version, counts by consistent Query, and writes only if that version did not change. Because every change of the set advances the version, a count taken over several pages is exact when the write succeeds.
- Tenant creation writes every counter as zero and initialized, because a new tenant has no resources. For an older tenant, only recompute marks a counter as initialized. Until then the counter may hold any value, even a negative one, no write fails because of it, and no decision trusts it.
- Push destinations are limited per user. Enforcement starts when that resource exists.

**Audit mode denies nothing.** `BILLING_ENFORCEMENT` is `audit` by default. In audit mode, every decision that comes from the billing status or a quota is computed and never applied: creates, telemetry and history are all admitted. A denied create or history read leaves a warning in the log; a reading that would be dropped is only counted. SMS, commands and automatic policies are the exception: every denial of them is applied in both modes, by status, by plan, by budget or by an unavailable store, as ADR-010 requires.

**Trials start with enforcement.** A tenant created in audit mode gets the grandfathered PlanVersion, like every tenant that existed before billing. A trial that started in audit mode would already be over on the day enforcement starts. The assignment is temporary: an operator decides, tenant by tenant, when to replace it. Before `enforce`, a preflight compares the billed tenants with an inventory taken outside the application, recounts every counter, and lists each grandfathered tenant and each tenant that would lose service. The operator must acknowledge that list.

**One customer and one subscription.** A tenant has one provider customer, recorded by a conditional write and created with an idempotency key derived from the tenant. Checkout is refused while a paid subscription has not ended. It reuses the open session of the same plan, interval and currency, and expires any other open session before it creates one. Reconciliation reports a second live subscription and cancels nothing by itself.

**Webhooks carry identifiers.** The webhook verifies the signature, checks the mode and the event type, and queues the event ID, the type, the object IDs, the mode and the timestamps. The worker reads the account version, retrieves the current objects from Stripe, and writes only if that version did not change. A periodic reconciliation takes the same path, so a lost event is repaired without a special case. Production accepts live keys only; sandbox runs use another environment and another table.

**An unavailable store denies only what costs money or moves equipment.** SMS and commands are denied. Under enforcement, telemetry and a net increase wait and are retried; telemetry is refused only after a successful read shows a recorded stop. History is admitted and logged. In audit mode, a create, a history read and a telemetry reading wait at most two seconds for a billing read and are then admitted; only SMS and commands are denied while billing cannot be read. A tenant without a snapshot keeps its ingestion and its history, gets no net increase under enforcement, no SMS and no command, and is reported by the preflight. Critical notifications are never denied for a billing reason.

**Launch values.** Decided on 2026-12-26 under the owner's delegation for this phase:

| Decision | Value |
|---|---|
| Market and currency | Brazil in BRL. United States in USD is supported by the catalog, and stays off until its Price IDs are configured. |
| Enterprise SMS budget currency | USD. Another currency needs a new versioned design. |
| Trial, grace, restricted | 14, 7 and 14 days |
| Notice before the service stops | 3 days at least |
| History after the service stops | readable for 30 days; nothing is deleted |

## Consequences

- **An outage of the worker costs money, not fish.** Unpaid tenants keep the service until it returns.
- **The worker runs in production before Stripe is configured.** It recomputes counters and records transitions; only its Stripe paths stay off.
- **Contention.** Writes of the same kind in one tenant conflict on the counter, releases included. Every transaction that carries a counter action retries a pure transaction conflict with a bounded, jittered backoff, in audit mode too.
- **The unpaid period is 21 days**, longer than the V5 screens propose. Those screens also promise new records during the grace, which ADR-010 limits. The screens must follow this record.
- **A second tenant of the same user gets its own trial**, or its own grandfathered plan in audit mode. No limit per user exists yet; the preflight makes these tenants visible.
- **The evaluator does not read the billing status.** Without telemetry it keeps the last state and neither opens nor resolves an incident. The billing summary states that monitoring stopped, and when; every monitoring view must show it before enforcement starts.
- **New code reaches production inactive.** Without Stripe configuration, Checkout and Portal answer 503 and the rest of the API is unaffected.

## V4 traceability

V4 §18.10 suggests the statuses and their behavior and leaves the durations to a published policy; this record publishes them. V4 §§18.3, 18.11, 18.12 and 24 Phase 4 define the limits, the counters, the audit-only rollback and the grandfathered PlanVersion. The V4 paths under `src/` and `infra/` predate the workspace packages and `limnopulse-infra`.

## Implementation gate

- The status function must be total and deterministic. For fixed facts it must never move to an earlier step as time passes, must never reach `suspended` or `canceled` without a recorded stop, and only a confirmed payment, a settled debt or a plan assigned by an operator may move a tenant to an earlier step. Property tests prove it.
- Tests must cover a payment made while the worker is down, before and after a late notice; a renewal still settling; a declined and a pending first payment from `trial` and from `suspended`; a subscription ended for non-payment, by the customer and by the provider for another reason, each with its debt paid, voided and left open; and a new subscription paid while an old invoice is still open.
- `formal/tla/QuotaCounter.tla` must show that no interleaving of increase, release, recompute and suspension exceeds a limit or loses a count. `formal/tla/BillingConvergence.tla` must show that duplicated, reordered and lost events converge to the provider state, and that no stop is recorded for a tenant whose payment the provider had already confirmed when that pass retrieved its objects.
- A z3 proof must show that the decision table never allows SMS or a command in `suspended` or `canceled`, and never denies a change without a net increase.
- Tests must prove that audit mode admits the telemetry, the history reads and the creates of a suspended tenant, and that returning from enforcement to audit deletes no record.
- Tests must prove that a failed store read never drops telemetry, that a new trial tenant is held to its limits with no worker running, and that concurrent releases all succeed.
- A difference between the pinned Stripe API version and the version of the SDK must fail the readiness of the API and of the worker, without a call to Stripe.
- The adapter must refuse a Portal session when the Portal configuration allows plan changes or an immediate cancellation.
- The name of the billing provider must stay out of the domain and of API v2.
- Three clauses of ADR-010 have no runtime path yet. The SMS check before a trigger belongs to the work that enables SMS (ADR-024), the command check to Phase 8 (#25), and the Push destination counter to the work that adds that resource. Phase 4 must prove their rules on the budget store and on the decision function.

## Non-goals

This record does not set subscription prices, enable the United States, enable SMS, build the billing screens, or delete data after a cancellation.
