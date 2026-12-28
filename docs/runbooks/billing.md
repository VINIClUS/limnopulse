# Billing Runbook

LimnoPulse decides what a tenant may do from its own records; Stripe only takes the money
([ADR-010](../adr/ADR-010-stripe-is-an-adapter-internal-entitlements-are-canonical.md),
[ADR-025](../adr/ADR-025-billing-status-is-derived-from-dated-facts.md)). The API serves the billing
routes and queues the Stripe events. The billing worker reconciles each tenant, recounts its usage and
records the stops. This runbook describes the procedures. For what is on in production, read
[the current state](../current-state.md).

The operator commands and the worker were run against DynamoDB Local. In the cluster, against the
production table, only the worker without Stripe and the backfill were run. Nothing here was run against
Stripe: the adapter is proven only against fakes and stripe-mock. The steps in the Stripe Dashboard follow
the Stripe documentation.

## Audit mode

`BILLING_ENFORCEMENT` is `audit` or `enforce`. Empty or absent means `audit`.

| In `audit` | In `enforce` |
|---|---|
| Creates, history reads and telemetry are admitted. A denial is only logged or counted. | The denial is applied: 402 for a create or a history read, a drop for telemetry. |
| A new tenant gets the plan `grandfathered@1`. | A new tenant gets a trial of 14 days. |
| A notice is logged and never sent. | The notification relay sends each notice through Novu. |
| A cancellation that the customer asked for stops a tenant. Any other stop needs a notice, which only `enforce` sends. | Every due stop is recorded, at least three days after its notice. |

In both modes the counters run, the worker makes its passes, and SMS and commands stay denied where the
plan or the status denies them. A create, a history read and each telemetry reading wait up to two
seconds for the billing record. In `audit` they are then admitted.

The setting is in the shared ConfigMap in `limnopulse-gitops`, so every process reads one value. Never
create it as an SSM parameter: that value would override the ConfigMap for one workload. An unknown
value stops the API, the telemetry stream job, the provisioning worker, the billing worker and the
operator tools. Each one names the setting and not the value.

## Reading the audit decisions

The API writes one line for each create and each history read that it decides. A decision other than
`allow` is a warning: a denial, or `retry` for a create when the record could not be read. An `allow` is
an information line, also for a history read when the record is missing or unreadable. With the log
settings of the API image, only the warnings appear:

```text
entitlement decision tenant=<tenant-id> mode=audit action=increase_resource verdict=deny applied=False reason=quota_exceeded status=active dimension=devices
```

When the read of the record fails or takes more than two seconds, the API also logs the warning
`entitlements unreadable`, with the tenant and the type of the error, for a create and for a history read.

`applied=False` means that the request went through. These reasons matter before `enforce`:

| `reason` | Meaning |
|---|---|
| `quota_exceeded` | The tenant is at the limit of its plan. |
| `billing_status_denies` | The status does not allow the action. |
| `history_beyond_horizon`, `history_window_closed` | The history read is older than the plan or the stop allows. |
| `entitlement_snapshot_missing` | The tenant is not billed yet. Run the backfill. |
| `entitlement_store_unavailable` | The record could not be read. In `enforce` a create answers 503. |

For telemetry, read the counters of the stream job: `ingress_suspension_would_drop_total` in `audit`,
`ingress_suspension_dropped_total` in `enforce`. A record that could not be checked in `audit` is not
counted. In `enforce` its reading is retried, and then goes to the dead letters.

## Settings

| Setting | API | Worker | Value |
|---|---|---|---|
| `BILLING_ENFORCEMENT` | yes | yes | `audit` or `enforce`, only in the shared ConfigMap |
| `STRIPE_MODE` | yes | yes | `live` in production, `test` everywhere else |
| `STRIPE_SECRET_KEY` | yes | yes | A key of that mode. The two may hold different keys. |
| `BILLING_PRICE_CATALOG` | yes | yes | JSON, the same value in both |
| `BILLING_EVENTS_QUEUE_URL` | yes | yes | The billing-events queue |
| `STRIPE_WEBHOOK_SECRETS` | yes | no | One or two signing secrets, separated by a comma |
| `STRIPE_PORTAL_CONFIGURATION_ID` | yes | no | The portal configuration, `bpc_…` |
| `BILLING_WEB_BASE_URL` | yes | no | The `https` origin of the panel, without a path; an IPv6 host, a trailing dot or an underscore is refused |
| `BILLING_PASS_INTERVAL_SECONDS` | no | yes | 43200 by default: one pass every 12 hours |
| `BILLING_METRICS_NAMESPACE` | no | yes | `Limnopulse/Workers`, set in the Deployment in `limnopulse-gitops`; without it no metric is published |

The seven Stripe settings of the API go together. With none of them, billing is off and Checkout and
Portal answer 503, as do the subscription, plan change preview, plan change and webhook routes. With
some of them, or with an invalid one, billing is off too, and the log has one error that starts with
`billing provider is off`. The line about a missing or invalid setting names it, and never its value.
The worker acts the same way with its mode, key and catalog, and without them it still recounts.

A price catalog entry:

```json
[{"price_id": "price_1", "plan_version_id": "farm@1", "interval": "month", "currency": "BRL"}]
```

**A price that was ever sold stays in the catalog.** To retire it, add `"offered": false`. Without the
entry, the worker can no longer read any customer who has that price.

## Operator commands

`limnopulse_workers.admin.billing` runs with the settings of the billing worker. The commands in the
subsections are for a checkout. The image of the worker has no `uv`: in the cluster, run them in the pod
of the worker as in this backfill, without `uv run --locked` and with the inventory redirected to
`--inventory /dev/stdin`. `preflight` and `assign` were not run in that form.

```bash
kubectl -n limnopulse exec -i deploy/billing-worker -- python -m limnopulse_workers.admin.billing backfill --inventory /dev/stdin --operator <operator-id> < tenants.txt
```

The tool prints one JSON object per line. Exit codes: 0 success, 1 the command could not run, 3
something was refused, failed or is not acknowledged. `backfill` and `assign` change nothing without
`--apply`. `preflight` never writes. The operator ID goes to the audit: use an opaque ID and no personal
data.

The inventory is a file with one tenant ID per line. Take it outside the application, so that it also
holds the tenants that billing does not know. This read-only scan is for an operator; the application
never scans:

```bash
aws dynamodb scan --table-name <DYNAMODB_DOMAIN_TABLE> --projection-expression PK \
  --filter-expression 'SK = :meta AND begins_with(PK, :tenant)' \
  --expression-attribute-values '{":meta":{"S":"META"},":tenant":{"S":"TENANT#"}}' \
  --query 'Items[].PK.S' --output text | tr '\t' '\n' | sed 's/^TENANT#//' > tenants.txt
```

### Backfill

Opens the missing accounts as `grandfathered@1` and counts the usage of every tenant in the inventory.

```bash
uv run --locked python -m limnopulse_workers.admin.billing backfill --inventory tenants.txt --operator <operator-id>
uv run --locked python -m limnopulse_workers.admin.billing backfill --inventory tenants.txt --operator <operator-id> --apply
```

It is safe to run again. A tenant that already has an account keeps it and is only recounted.
`unknown_tenant` means that the ID has no tenant record. Before the first backfill, look for old
connector accounts of the removed HTTPS ingress: they count as connector accounts.

### Counters

Never change a counter by hand. Each pass of the worker recounts every tenant, and so does
`backfill --apply`. A counter is trusted only after one of them initialized it. A tenant with more than
999,999 resources of one kind cannot be recounted.

### Plan assignment

```bash
uv run --locked python -m limnopulse_workers.admin.billing assign --tenant <tenant-id> --plan farm@1 --operator <operator-id>
uv run --locked python -m limnopulse_workers.admin.billing assign --tenant <tenant-id> --plan farm@1 --operator <operator-id> --apply
```

- The assignment clears a stop, a debt and a cancellation. It holds against every subscription until one
  has its first invoice paid after it.
- It does not touch Stripe. `"replaces_subscription": true` means that a subscription exists there:
  cancel it in Stripe, or the customer keeps paying.
- An open notice is withdrawn at the next pass.
- `refused` comes with `unknown_tenant`, `unknown_plan_version` or `conflict`. After a conflict, run the
  command again.
- When it clears a stop, the audit record does not name the plan. The account does.

## Before `enforce`

What is still missing is in [#232](https://github.com/VINIClUS/limnopulse/issues/232), and the work in the
web client is in [#226](https://github.com/VINIClUS/limnopulse/issues/226). Do not set `enforce` while a
point of the first list of #232, or of #226, is open. Check these too, because they depend on the release
that runs:

- The workflow `billing-notice` is published in Novu Production and the relay of this release runs. See the
  [notifications runbook](notifications-novu.md#workflows).
- No process is on a release from before the usage counters. After a rollback past that release, recount
  every tenant: see [Rollback](#rollback).

### Preflight

```bash
uv run --locked python -m limnopulse_workers.admin.billing preflight --inventory tenants.txt
uv run --locked python -m limnopulse_workers.admin.billing preflight --inventory tenants.txt --acknowledge <digest>
```

Take a new inventory for it. The first run prints one line per tenant and a digest of the list. Read the
list, decide what to do with each tenant, and run it again with the digest. It passes only when
no tenant has a failure and the list did not change in between.

| `failures` | Action |
|---|---|
| `missing_registration`, `missing_account`, `missing_snapshot` | Run the backfill. If it says `already_billed` and the failure stays, the record is damaged: escalate. |
| `<dimension>_uncounted`, `<dimension>_miscounted` | Run the backfill with `--apply`, or wait for the next pass. |
| `<dimension>_unstable` | The tenant was writing. Run the preflight again. |
| `snapshot_differs`, `unknown_plan_version`, `unreadable_record` | Do not enforce. The record or the release is wrong: escalate. |

`would_lose_service` lists what starts to be denied: a status that is not `trial` or `active`, and
`<dimension>_over_limit`. A tenant over a limit keeps what it has and cannot add more. `grandfathered`
marks the tenants that wait for a decision about their plan. A tenant with `"in_inventory": false` is
billed and missing from the inventory: find out why.

### Turn it on

1. Run the preflight with the digest. Keep the output with the change.
2. Set `BILLING_ENFORCEMENT` to `enforce` in the shared ConfigMap through `limnopulse-gitops`. The
   workloads restart.
3. Watch the denials in the API log, `ingress_suspension_dropped_total` and
   `billing_stops_recorded_total` through the next two passes.

A stop that is already recorded applies at once. In `audit` the worker records the stop of a
cancellation, and also the stop of a debt or a trial whose notice was accepted under an earlier
`enforce`: a return to `audit` does not clear that notice. Any other due stop needs its notice first, so
it comes three days later at the earliest.

### Return to `audit`

1. Set `BILLING_ENFORCEMENT` to `audit` in the same place.
2. Confirm that a stopped tenant sends telemetry again.
3. Recover the telemetry that was dropped: see [After a stop](#after-a-stop).

No record is deleted. The stops stay recorded and apply again with the next `enforce`. Open notices are
withdrawn at the next pass.

## Activate Stripe

Do it first with test keys in a separate environment with its own table. Production accepts only live
keys, and every other environment only test keys.

1. **Products and prices.** Create one recurring price for each plan, interval and currency that is
   sold. Write their IDs in `BILLING_PRICE_CATALOG`.
2. **Portal configuration.** Enable the invoice history, the payment method update and the cancellation
   at the end of the period. Disable subscription updates, pauses and customer updates. The API refuses
   to open the portal when the configuration is inactive, allows subscription updates, pauses or customer
   updates, or does not cancel at the end of the period. It does not check the invoice history or the
   payment method update: confirm both by hand.
3. **Payment methods.** Keep Pix off everywhere in the Dashboard. Checkout excludes it, but the portal and
   the hosted invoices follow the Dashboard. Keep Boleto off until the check below is done.
4. **Keys.** Create one restricted key for the API and one for the worker. The worker only reads, so
   give its key read permission only. The API needs to write customers, Checkout and portal sessions,
   subscriptions and schedules. The exact permissions are unproven: confirm them in the sandbox, where
   a missing one appears as `credentials_refused`.
5. **Webhook endpoint.** Point it at `https://<api-host>/webhooks/stripe` with the API version
   `2026-12-16.endive` and these events:

   ```text
   checkout.session.async_payment_failed
   checkout.session.async_payment_succeeded
   checkout.session.completed
   customer.subscription.created
   customer.subscription.deleted
   customer.subscription.paused
   customer.subscription.resumed
   customer.subscription.updated
   invoice.marked_uncollectible
   invoice.overdue
   invoice.paid
   invoice.payment_action_required
   invoice.payment_failed
   invoice.voided
   ```

6. **Settings.** Write the settings of the API to `/limnopulse/cloud/api/env/` in SSM, and those of the
   worker to `/limnopulse/cloud/billing-worker/env/`. No secret goes into a `.tf` file, a command argument
   or a log.
7. **Start the worker, then the API.** The worker logs `provider=on events=on`. The API logs no
   `billing provider is off`.
8. **Verify.** Send a test event from Stripe: the answer is 200, and `billing_events_total` moves. Then
   do one real purchase and follow it to `active`.

A `/readyz` that answers 503 with `billing_api_version_mismatch` means that the SDK speaks another API
version than the pinned one. Do not promote that release.

**The Boleto check.** A voucher is valid for days, but a subscription without its first payment expires
after 23 hours. In a sandbox, pay a first Boleto more than 23 hours after Checkout. Note the
status of the subscription and of the invoice at each step. Until this is proven, Boleto stays off. A Boleto
payment cannot be refunded through Stripe.

## Rules in the Stripe Dashboard

- **Never delete a customer.** Checkout and the portal then answer 409 `billing_customer_missing`, and
  no command repairs the link. To end a contract, cancel the subscription.
- **Never create or edit a subscription of a tenant by hand.** A second item, even on a cancelled
  subscription, stops the reading of that customer, and a cancelled one cannot be edited.
- **A cancellation in the Dashboard counts as one that the customer asked for:** the service stops at
  the end of the paid period, without a notice.

Stripe cannot forbid only the deletion of customers. In a
[restricted key](https://docs.stripe.com/keys/restricted-api-keys) a delete needs the same write
permission as a create, so only a read-only key is safe. Most
[roles](https://docs.stripe.com/get-started/account/teams/roles) that edit customers also delete them.
Give people a role that only views customers, such as View Only, and keep the others to a
minimum.

## Reconciliation and alarms

A pass visits every billed tenant, reads its objects from Stripe, updates the facts, records a due stop
and recounts five counters. It runs at start and then every 12 hours. A webhook event reconciles one
tenant at once, without the recount, so a lost event costs at most one interval.

The alarms are described in the [README of `limnopulse-infra`][infra]. Each `billing-worker-*` alarm
fires on the values of a pass, so it can stay on for a day after the cause is gone. The alarms notify
only after `billing_worker_enabled` is `true` in `limnopulse-infra`.

| Alarm | What it means | Action |
|---|---|---|
| `billing-worker-provider-errors` | Stripe refused a request for good. | Find `billing tenant needs an operator` in the log. Use the table of codes below. |
| `billing-worker-failed-passes` | The list of tenants could not be read. | Check DynamoDB and the grants of the worker. The next pass starts again. |
| `billing-worker-unread-accounts` | A billing account could not be read. | Find `billing account not read` in the log. Run the preflight: it names an unreadable record. |
| `billing-worker-undelivered-notices` | No member received a notice of a stop. | Nothing stops meanwhile. Follow the [notifications runbook](notifications-novu.md#states-failed-and-unknown). |
| `billing-worker-oldest-reconciliation` | A customer was not reconciled for 30 hours. | Find the tenant in `billing tenant not reconciled`. |
| `billing-worker-silent` | CloudWatch got no values of a finished pass in 24 hours. | Check the pod. Exit 78 is a wrong setting; the log names it. If the log has `billing metrics not published`, the pass ended and CloudWatch did not get its values. |
| `billing-events-*` | Events wait or went to the dead-letter queue. | See [Stuck or poisoned event](#stuck-or-poisoned-event). |

A stop that needs a notice is recorded 12 to 24 hours after its date, two passes later. A cancellation
that the customer asked for is recorded at the first pass or event after its date. A payment that is
still settling can delay either one. A worker that is down stops no pond. It delays the stops and the
counts.

| Code | Action |
|---|---|
| `credentials_refused` | The key is wrong, expired or lacks a permission. |
| `unknown_price` | Add the price to the catalog, with `"offered": false` if it is not sold. |
| `price_catalog_mismatch`, `currency_mismatch` | The catalog and the price in Stripe differ. Correct the catalog. |
| `unexpected_subscription_items` | Someone edited a subscription by hand. Remove the extra item. If the subscription is cancelled, assign a plan and escalate. |
| `customer_deleted`, `object_missing` | The customer is gone from Stripe. The tenant keeps its last facts. Assign a plan and escalate: the link needs a repair by hand. |
| `payment_on_expired_subscription` | See below. |
| `mode_mismatch` | A test object in live mode, or the reverse. Check the key. |
| Any other | Stripe answered something that the code does not know. Escalate with the code. |

`billing_duplicate_subscriptions_total` means that a tenant has two live paid subscriptions. Nothing is
cancelled by itself: ask the customer which one to keep, cancel the other in Stripe and refund it.

### A payment on an expired subscription

The customer paid, and the subscription had already expired. The reading of that customer stops until an
operator settles it:

1. Settle it with the customer, for example with a refund. A refund alone does not clear the error.
2. In the Stripe Dashboard, add the metadata key `billing_settled` to every PaymentIntent that was taken on
   that subscription. Use the charge when there is no PaymentIntent, and the invoice when it was marked
   as paid by hand. The value is a short note, such as a date. Write no personal data.
3. Wait for the next pass, or resend from Stripe an event that the worker logged as
   `billing event not applied` with `payment_on_expired_subscription`. An event that was already
   processed does nothing.

If you remove the key, the error comes back. That the Dashboard offers this edit in this state is
unproven: try it together with the Boleto check.

## Stuck or poisoned event

The worker never takes a fact from an event. It only learns which tenant to read, so no event has to be
rescued: the next pass repairs the state.

| Log or category | What happened |
|---|---|
| `processed`, `already_processed` | Normal. |
| `unmapped` | The customer belongs to no tenant. The receipt is `failed` and the message is deleted. |
| `provider_refused`, `inconsistent` | The receipt is `failed` with a code, and the message is deleted. Use the table of codes above. |
| `provider_unavailable`, `store_unavailable`, `conflict`, `unexpected` | The message is retried, eight times at most. |
| `invalid`, `wrong_mode`, `invalid_write` | The message is parked and goes to the dead-letter queue. |

For a message in the dead-letter queue:

1. Read its body in the queue. It holds only identifiers. `wrong_mode` means that the API that queued
   the event and the worker have different `STRIPE_MODE` values.
2. Fix the cause.
3. Wait for the next pass, or restart the worker to start one. Then delete the message.

A redrive is denied on purpose. The [README of `limnopulse-infra`][infra] says how to allow one.

If Stripe shows failed deliveries, read the answer of the webhook:

| Answer | Cause |
|---|---|
| 400 | Wrong signing secret, wrong API version of the endpoint, or a body that is not an event |
| 408, 413 | The body was too slow or above 256 KiB |
| 503 | Billing is off, or the queue did not accept the event. Stripe sends it again. |

An event of the other mode, live or test, that is signed with a configured secret is answered 200 and
dropped. Stripe shows it as delivered, and the API counts it with the result `mode_mismatch`.

## Rotate the API key

The old and the new key both work for up to
[seven days](https://docs.stripe.com/keys#rolling-keys). Rotate the key of the API and of the worker one
at a time.

1. In the Stripe Dashboard, rotate the key and choose an expiration that leaves time to roll back.
2. Write the new key to the SSM parameter of the workload and wait for External Secrets to update the
   cluster.
3. Restart the workload: the key is read only at start.
4. Verify. For the worker, the pass at the start ends without `credentials_refused`. For the API, open
   the portal of a test customer.
5. When the request log of the old key is quiet, expire it.

To roll back before step 5, write the old key again and restart. The webhook secrets are not involved.
After a leak, choose to expire the old key now. Billing calls then fail until step 3, and no tenant loses
service.

## Rotate the webhook secret

The API accepts two secrets at once. After the roll, Stripe signs with
[both secrets for up to seven days](https://docs.stripe.com/webhooks#roll-endpoint-secrets).

1. In the Stripe Dashboard, roll the secret of the endpoint and delay the expiration of the old one.
2. Write both to `STRIPE_WEBHOOK_SECRETS`, as `<new>,<old>`, and restart the API.
3. Verify that new deliveries get a 200.
4. After the old secret expired in Stripe, write only the new one and restart the API.

To roll back before it expires, write the old secret again and restart. The API key is not involved.
After a leak, expire the old secret at once and write only the new one. Events between the roll and the
restart get a 400. Stripe sends them again, and the next pass covers what is lost.

## After a stop

A stopped tenant sends no telemetry into the platform. Its raw records stay in the archive for 365 days.
When the tenant is back:

1. Wait 15 minutes, because Firehose buffers the newest records for that long.
2. Replay the archive over the whole stop, as in the
   [telemetry ingest runbook](telemetry-ingest.md#archive-replay). Readings that were already accepted
   change nothing.
3. If the range starts more than 30 days back, add `--beyond-ledger`. Older accepted readings are then
   processed again.
4. Only now replay dead letters and quarantine rows. A dead-letter replay deletes the letter, and the
   reading is dropped if the tenant is still stopped. If a quarantine replay was dropped, replay the
   archive over the hours when it was sent.

A decommissioned device, or one whose certificate was replaced, has its old readings rejected. How long
the InfluxDB bucket in production accepts old points is a point of
[#232](https://github.com/VINIClUS/limnopulse/issues/232).

## Rollback

- **Stop only the worker:** set its `count` to 0 in `limnopulse-gitops`. Facts and counters stay.
- **Turn Stripe off:** remove all the Stripe settings of the API and of the worker, and restart both. A
  customer with a subscription is then neither noticed nor stopped, and keeps paying in Stripe. Payments
  are no longer read: a recorded debt still moves to `restricted` on its date, even after the customer
  paid, and in `enforce` creates are then denied until you return to `audit`. When a tenant has a Stripe
  customer, the `billing-worker-oldest-reconciliation` alarm then fires and no log line names a tenant.
- **Roll back the release:** an image without `limnopulse_workers.billing` needs the `count` of the worker
  at 0, or its manifest removed, in the same pull request. No check stops such a promotion.
- **Roll back the infrastructure:** follow the order in
  [limnopulse-infra#12](https://github.com/VINIClUS/limnopulse-infra/pull/12). The queue and the user of the
  worker go last.
- **Relay:** once `enforce` has written notices, read the
  [rollback of the notifications](notifications-novu.md#rollback) first.

Two limits on how far a release can go back:

- **New fact keys.** A release that writes a new key in the billing facts needs that key in every reader
  first. Never roll back past the release that introduced the key.
- **Counters.** A release from before the usage counters does not move them. After such a rollback,
  recount every tenant before `enforce`, the new ones too, because their counters look initialized.

## Known limits

[#232](https://github.com/VINIClUS/limnopulse/issues/232) holds the limits that still need work. These stay:

- **Upgrades that need the bank.** When the bank asks for an authentication, the upgrade is refused. The
  billing screens must handle it.
- **Pix** is not sold. It needs mandate options for each price.
- **Repeated notices.** While Novu reports `unknown`, a member can receive the same step at each pass, and the
  service does not stop.
- **Parallel creates.** About 48 creates of one kind at the same time in one tenant can answer 503, in
  `audit` too. Nothing is written, and a retry works.
- **Schedules in Stripe.** One that was edited by hand can read as nothing scheduled.
- **A void after the end.** When the subscription has already ended, voiding its unpaid invoice does not
  clear the stop. Assign a plan instead.
- **The name of a stop.** When invoices of several subscriptions are settled late, a stop can be recorded as
  `canceled` where `suspended` was expected, or the reverse.
- **A plan change around a renewal.** Between the end of a period and its renewal in Stripe, every new
  plan change answers 409 `plan_change_outdated`. Nothing is sent. In the first second after the renewal,
  an upgrade is refused with `billing_provider_refused`. Nothing is charged, and a new request works a
  second later.
- **A Checkout that Stripe does not find.** When a session was created and Stripe does not find it on the
  read-back, the answer is 503 `billing_provider_unavailable`. A repeated request finds the same session
  and opens no second one.
- **A step twice.** A member can also receive a step twice when a round passed its date with an attempt still
  unanswered.
- **A member who was not reached.** When Novu accepted the notice for one member, no new round opens for that
  step. A member whose own delivery failed does not get it.
- **Second tenant.** Each tenant of one user gets its own trial. The preflight shows them.

[infra]: https://github.com/VINIClUS/limnopulse-infra/blob/main/opentofu/README.md#billing-worker
