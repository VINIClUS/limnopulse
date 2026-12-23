# ADR-024 — Novu Cloud delivers notifications; LimnoPulse decides who is notified and when.

**Status:** Accepted

## Context

[ADR-011](ADR-011-limnopulse-owns-notification-semantics.md) made LimnoPulse own the whole notification service: templates, preferences, destinations, per-channel queues, provider calls, attempts and feedback. The result was about 27,800 lines of Go, tests included: a DynamoDB outbox, a relay, three SQS queues, an email worker, a Telegram worker and an SES feedback worker, plus the preference and Telegram binding routes of the API. None of it ever delivered a notification in production. The evaluator and the relay were suspended, the workers had zero replicas, and SES was in its sandbox without a verified identity. A member without a preference row received nothing, and the frontend had no screen to create one.

There is no notification traffic and no delivery data to preserve, so the change can be a direct cut that removes the old code, without a period of double operation.

These facts were measured against the Novu Development environment on 2026-12-23. The protocol below depends on them.

| Observation | Consequence |
|---|---|
| `POST /v1/events/trigger` answers 201 with `data.status="processed"` even when every step fails afterwards ("Bridge execution failed"). | The trigger response proves acceptance only. The result of the run is what confirms it. |
| Repeating a trigger with the same `transactionId`, one call after the other and 0 to 30 s apart, produced a single run, although Novu answered `processed` again. Longer gaps were not measured. | A retry after a definite answer is safe within that interval. After an ambiguous one, the relay looks the run up first. The protocol assumes that a call that timed out has created its run, or never will, by the time of that lookup, at least 60 s after the start of the attempt. A run created later could produce a duplicate. |
| Eight concurrent triggers with the same `transactionId` produced seven runs. | Two calls for the same delivery must never be in flight together. |
| `Idempotency-Key` is not enabled for this organization. | The protocol does not use it. |
| `GET /v1/notifications?transactionId=` finds the run in about 0.3 s and returns `data=[]` when there is none. Each item lists `jobs[].type` and `jobs[].status`. A run ends in about 3 s. | The relay can look a delivery up by its own ID, without a webhook. |
| A payload outside the schema returns 400, an unknown workflow 422 `workflow_not_found`, an invalid key 401. | These are definite rejections: no run was created. |
| A trigger for a subscriber that does not exist is accepted and can create that subscriber again. | Membership must be checked immediately before the trigger. |
| The Production environment requires signed subscriber tokens and answers 403 even to a correct HMAC hash. | The Inbox session uses a signed token. HMAC is not part of the design. |
| Minting a token does not create or update the subscriber. Novu applies the profile inside the token when the browser opens the Inbox session. `/v1/inbox/session` answers 201 to a valid token and 401 to a tampered one. | The email address reaches Novu when the panel opens the Inbox, not when the API route answers. |
| For a subscriber without an email address or a Telegram chat, that step ends `canceled` and the Inbox step continues. | A missing destination is not a failure. |

## Decision

LimnoPulse decides who is notified and when. Novu Cloud owns content, channels and delivery.

| Concern | Owner |
|---|---|
| Alert rule, incident, opening before recovery | LimnoPulse |
| Active membership, checked immediately before each trigger | LimnoPulse |
| Durable outbox, lease and the record of the handoff | LimnoPulse |
| Definitions of the workflows, versioned in `ops/novu/workflows/` | LimnoPulse |
| Rendering, channel routing, preferences per workflow and channel | Novu |
| Email address and Telegram chat used as destinations | Novu |
| Inbox, provider calls, provider retries and delivery history | Novu |

**Granularity.** One alert transition creates one outbox intent, and the relay makes one trigger per recipient, without a channel. Alert rules lose the `channels` field: a delivery per channel would repeat the same alert in the Inbox. Severity selects the workflow, `alert-warning` or `alert-critical`, and a member mutes by workflow and channel in the Inbox preferences. Every active member is notified by default.

**Handoff protocol.** The `notification-relay` calls Novu directly; no queue sits between them. The leased DynamoDB outbox stays the durable boundary.

1. The relay takes the lease, reads the membership and the alert event again, and records the start of the attempt before the call. Before the first trigger of an opening, it cancels the delivery with the reason `incident_resolved` when the incident is already resolved and the outbox intent is more than one hour old. An incident that is still open or acknowledged is always notified, however old the intent is, and a short incident within that hour is notified as usual.
2. It calls `POST /v1/events/trigger` with the delivery ID as `transactionId`.
3. Only a 2xx answer with the status `processed` counts as accepted. An inactive workflow, or one without steps, is a failure.
4. After a timeout or a crash, it looks the run up by `transactionId` before it sends again.
5. At most eight attempts are made, with exponential backoff of up to one hour, within a horizon of six hours from the first attempt. A 429 respects `Retry-After`. A 401, 402 or 403 is retried as well, because an operator can fix the key or the plan. Any other definite 4xx ends the delivery as `failed`.
6. From one minute after acceptance, the relay reads the run and records its outcome. It stops after six hours without a final one.
7. A recovery is sent only when its opening is `accepted` or `confirmed`.

| State | Meaning |
|---|---|
| `pending` | Not accepted yet; the relay still has work to do. |
| `accepted` | Novu accepted the trigger; the run was not evaluated yet. |
| `confirmed` | The run ended and at least one step completed, or the member had muted the workflow. |
| `failed` | Novu rejected the trigger, the attempts ran out, or the run ended without reaching the member. |
| `cancelled` | The notification must not be sent, because the member is no longer active, for example, or because a late opening is about an incident that is already resolved (`incident_resolved`). |
| `unknown` | The relay could not establish whether Novu accepted the trigger, or the accepted run had no final outcome within six hours. |

The transitions are `pending → accepted → confirmed | failed | unknown` and `pending → cancelled | failed | unknown`. `testdata/notification_handoff_vectors.json` fixes the identities, the trigger body and the mapping from job statuses to an outcome. A run with one failed channel and one completed step is `confirmed`, with the failed steps counted. A job status that the relay does not recognize keeps the run in processing; it is never read as success.

**Identity and session.** A Novu subscriber is one member in one tenant. Its ID is `sub_` plus a SHA-256 digest of the tenant and user IDs, so the Inbox and the preferences of one tenant are never visible in another. `POST /v2/tenants/{tenant_id}/me/notification-session` requires an active membership, reads the verified email address from Cognito, and mints a signed token with `POST /v2/subscribers/{subscriberId}/tokens` and `expiresIn` of 900 seconds. It returns the application identifier, the token and its expiry. The [signed token](https://docs.novu.co/platform/sdks/authenticate-subscribers) carries the email address, and Novu creates or updates the subscriber when the browser opens the Inbox session with it, so no separate update call is needed. A call to the route alone registers nothing. Production always requires a token, and this cannot be turned off. Development accepts sessions without one unless the requirement is enabled there.

**Providers.** Email goes through Amazon SES in `us-east-2`, configured as an integration inside Novu with an IAM user that can only send. The SES account suppression list handles bounces and complaints. Telegram is a chat integration, and a member connects a chat from the panel. Push and SMS become Novu integrations too, and both stay deferred.

**SMS stays blocked.** No SMS step or integration may be enabled until LimnoPulse checks the tenant budget and the destination country before the trigger. The PlanVersion limits of [ADR-010](ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md) remain canonical, and Novu does not enforce them.

**Workflow definitions.** `scripts/dev/novu_workflows.py` applies the definitions through the Novu API, checks them for drift and publishes them to another environment. The `novu` CLI (2.21.3) was evaluated and is not used: its `sync` command needs a bridge application hosted by LimnoPulse, which would add a public service only to hold templates.

**Plan.** The Free plan is enough. It has no outbound webhooks, which is why the relay reads the run instead of receiving an event. The Team plan (US$ 250/month) becomes necessary only for outbound webhooks, translations, role-based access or a history longer than seven days.

## Consequences

- **No delivery record per channel.** LimnoPulse no longer records delivery, bounce or complaint per channel. It knows whether Novu accepted the handoff and whether the run reached the member through at least one step. The detail per channel exists only in Novu, for as long as the plan keeps it.
- **`confirmed` is not receipt.** It does not prove that an email reached a mailbox, that a person read the alert, or that every channel worked. It never acknowledges an incident.
- **Inbox first.** The email address reaches Novu when the panel of a member opens the Inbox session. A member who never opened the panel has only the Inbox, and sees the alert at the first visit.
- **Data leaves for a processor in the United States.** Novu Cloud receives the opaque subscriber ID, the email address, the Telegram chat, and a payload with the severity, rule name, asset and component IDs, metric, value, limit, window and a link. The link contains the tenant and event IDs in clear, and the rule name is free text written by the tenant. Location and phone numbers are not sent. Retention and offboarding stay open in [the PII backlog](../backlog/notification-pii-retention.md).
- **New dependency.** When Novu is unavailable, notifications wait in the outbox. A delivery that was already tried ends as `failed` or `unknown` when its attempts or its horizon run out, which can take about two hours, and the metric and alarm report it. A delivery that was never tried has no age limit while its incident is open or acknowledged; an opening more than one hour old is cancelled if its incident is already resolved. The alert event itself is never lost.
- **Offboarding has an order.** The membership must be deactivated before the subscriber is deleted, because a trigger, or a sign-in with a token that is still valid, can create the subscriber again.
- **Inbox access ends with the token.** The session route checks the active membership before it mints each token, so a removed member loses the Inbox within 15 minutes. An HMAC hash never expired.
- **One secret, one use per service.** The API uses the Novu secret key to mint tokens, and the relay uses it to trigger and to read runs. Rotating the key does not invalidate tokens already issued; those of the session route expire within 15 minutes.
- **Alarms replace the DLQs.** There is no notification queue to redrive. `failed` and `unknown` raise a metric and an alarm.
- **Less to operate.** The email, Telegram and SES feedback workers, their queues, the Go templates, the Telegram webhook and the preference routes are removed. Redis is no longer part of notification delivery.
- **Rollback.** Suspend the relay and the evaluator in `limnopulse-gitops`. The outbox keeps the pending work, and when the relay resumes it still notifies every incident that is open or acknowledged, however old. It cancels the openings, more than one hour old and never tried, of incidents that were resolved meanwhile, and their recoveries are not sent either. To stop one channel, disable its integration in Novu. The old workers are not a rollback target: they never ran in production and their code is removed.

## V4 traceability

V4 §§17, 24 Phases 7A–7C, 27 and 31 place policy, destinations, templates and the Delivery/Attempt ledger inside LimnoPulse, and name AWS End User Messaging for Push and SMS. This record supersedes that split: it keeps tenant authorization, deterministic identity, ordering and the durable handoff, and moves the rest to Novu. It supersedes ADR-011, [ADR-017](ADR-017-sns-is-provider-feedback-not-notification-service.md) and [ADR-018](ADR-018-eum-push-and-sms-are-provider-adapters.md). [ADR-016](ADR-016-eventbridge-is-selective-sqs-is-durable.md) still governs provisioning work, and V4 §21 no longer needs EventBridge for SES feedback.

## Implementation gate

- At most one trigger call per delivery may be in flight. The lease must outlast the timeout of the call.
- The start of an attempt must be durable before the call, and an ambiguous result must be looked up by `transactionId` before any new call.
- The relay must check the active membership immediately before each trigger. An inactive member must cause no call.
- Before the first trigger of an opening, the relay must read the event again and record `cancelled` with the reason `incident_resolved` only when the incident is resolved and the intent is more than one hour old. Age alone must never cancel the opening of an open or acknowledged incident.
- A trigger response must never be recorded as `confirmed`.
- A recovery must not be sent unless its opening is `accepted` or `confirmed`.
- Attempts must be bounded. Every `failed` or `unknown` delivery must be counted in a metric with an alarm before its final state is recorded, so a crash can count one twice but never lose it.
- A malformed row must not stop the notifications of other members or tenants, and it must be counted.
- `formal/tla/NotificationHandoff.tla` must model the protocol, including a crash between the acceptance by Novu and its record. Its expect-fail mutants must fail, and a conformance test must tie it to the relay.
- Go and Python must assert `testdata/notification_handoff_vectors.json`, and `tests/unit/test_notification_handoff_contract.py` must keep every trigger inside the payload schema of its workflow.
- Email addresses, Telegram chats, the Novu key and subscriber tokens must stay out of delivery rows, logs and metrics.
- The session route must check the active membership before it mints each token, and a token must not live longer than 900 seconds.
- The Inbox must reject a session without a valid signed token.
- Novu names must stay out of the alert domain (ADR-001).
- SMS must stay disabled until the budget and country checks run before the trigger.

## Non-goals

This record does not make Novu the source of incidents, memberships or alert rules, treat a confirmed run as acknowledgement, enable Push or SMS, define data retention, send marketing messages, or self-host Novu.
