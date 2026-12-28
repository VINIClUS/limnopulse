# Notifications Runbook (Novu Cloud)

LimnoPulse decides who is notified and when; Novu Cloud renders and delivers
([ADR-024](../adr/ADR-024-novu-cloud-delivers-notifications.md)). The `alert-evaluator` writes one
outbox intent per alert transition, and the `notification-relay` makes one Novu trigger per active
member. This runbook describes the procedures. It does not state what is enabled in an environment:
read `limnopulse-gitops` for the workloads and the Novu dashboard for the integrations.

## Secrets and access

The Novu secret key belongs to one Novu environment. Two services hold it, each for one use:
the API mints the signed tokens of the Inbox, and the relay triggers notifications and reads their runs.
It lives in AWS SSM
Parameter Store under `/limnopulse/cloud/` and reaches the workloads through External Secrets.

Never put the key in a command argument, a ticket, a chat or a log. For a manual procedure, read it
into the shell without echo, and unset it at the end:

```bash
read -rs NOVU_SECRET_KEY && export NOVU_SECRET_KEY
```

The `curl` examples below pass the header through a file descriptor, so the key does not appear in
the process list. They need bash or zsh.

## Workflows

The definitions are `ops/novu/workflows/alert-warning.json`, `alert-critical.json` and
`billing-notice.json`. Change them in the repository, never in the dashboard.
`scripts/dev/novu_workflows.py` acts on the environment that owns the key.

1. With the **Development** key, apply the definitions and check them:

   ```bash
   uv run --locked --extra dev python scripts/dev/novu_workflows.py apply
   uv run --locked --extra dev python scripts/dev/novu_workflows.py check
   ```

2. Trigger a test in Development and look at the Inbox, email and Telegram output.
3. Still with the Development key, publish to Production. The environment ID is in the Novu dashboard:

   ```bash
   uv run --locked --extra dev python scripts/dev/novu_workflows.py publish \
     --target-environment-id <production-environment-id>
   ```

4. With the **Production** key, run `check` again.

Every command exits 1 when a workflow is missing, differs from its definition or has a content error.
`publish` skips a workflow that is not in sync, but still publishes the others, so always finish with
step 4.

`check` has limits:

- It does not report a missing integration.
- It does not report a workflow that exists only in Novu.

A payload change needs an order. Novu rejects a field outside the schema with a 400, and the relay
records that as `failed`. Publish a schema that accepts the new optional field first, and deploy the
relay that sends it afterwards. To remove a field, do the opposite.

## Email through SES

1. In AWS, verify the sender domain in `us-east-2`, with DKIM, SPF and DMARC. While the account is in
   the SES sandbox, only verified recipient addresses receive email.
2. Create an IAM user for Novu that can only send with that identity. Novu's own guide suggests
   `AmazonSESFullAccess`; do not use it.
3. In the Novu integrations page, add Amazon SES with the access key, the sender address and the
   region `us-east-2`. Set the region explicitly, because Novu defaults to `us-east-1`.
4. Check that the account suppression list covers bounces and complaints. LimnoPulse does not record
   them.

The email address of a member reaches Novu when the panel opens the Inbox session, not when the API
mints the token. A member who never opened the panel has only the Inbox.

## Telegram

1. Create the bot with @BotFather, one per environment, and treat the token as a secret.
2. In the Novu integrations page, add Telegram under Chat and paste the token there. Set the
   integration identifier to `telegram`: the panel connects chats through that name.
3. Each member connects a chat from the panel, once per tenant.

Do not register another webhook or poller for the same bot: a Telegram bot has only one webhook.

## Inbox

The panel opens the Inbox with a [signed subscriber token](https://docs.novu.co/platform/sdks/authenticate-subscribers).
The API mints it for an active member, and it expires after 15 minutes. HMAC hashes are not used:
Production answers 403 even to a correct one.

- **Production** always requires a token. This cannot be turned off.
- **Development** accepts sessions without a token by default. To test the same behavior as
  Production, open **API Keys**, choose the environment and enable **Require signed subscriber tokens**.

To verify it, open an Inbox session without a token and one with an invalid token: Novu must reject
both. `/v1/inbox/session` answers 401 to a tampered token and 201 to a valid one. If the panel Inbox does not open, check in this order: the membership is active, the API holds the
key of the right environment, and the application identifier belongs to the same environment.

The API also needs the application identifier of the same Novu environment as its key. It is public,
but an identifier from another environment breaks the session.

## Diagnosis by transactionId

The delivery ID (`del_…`) is the Novu `transactionId`. Take it from the delivery row in DynamoDB and
read the run. The filter keeps personal data out of the terminal, and drops the internal `trigger`
job, which is not a channel:

```bash
curl -sS -H @<(printf 'Authorization: ApiKey %s' "$NOVU_SECRET_KEY") \
  "https://api.novu.co/v1/notifications?transactionId=<delivery-id>" \
  | jq '[.data[] | [.jobs[] | select(.type != "trigger") | {type, status}]]'
```

| Result | Meaning |
|---|---|
| `[]` | Novu has no run: the trigger did not arrive, was rejected, or is older than the history of the plan. |
| A step has any status other than `completed`, `skipped`, `canceled` or `failed` | The run is still in progress. Read it again before you conclude anything. |
| The run ended and a step is `completed` | That channel was handed to its provider. The delivery becomes `confirmed`, even when another step failed. |
| A step is `canceled` | The member has no destination for that channel. |
| The first step is `skipped` | The member muted the workflow. |
| Every step is `failed` or `canceled` | Nothing reached the member. The delivery becomes `failed`. |
| More than one run | The delivery was triggered twice in parallel. Treat it as a bug in the relay lease. |

A trigger answer of `processed` proves nothing about delivery. For the reason of a failed step, open
the run in the Novu activity feed. The Free plan does not keep it longer than seven days, so
diagnose early.

## States `failed` and `unknown`

There is no DLQ. Both states raise the relay metric and its alarm. The relay publishes the metric
before it records the state. When CloudWatch refuses it, the delivery stays open, the run ends partial
with `loss_report`, and the next run tries again.

The error categories `malformed_candidate` and `malformed_recipient` mean that the relay skipped a
corrupt row and continued with the others. A skipped recipient also counts in the `failed` metric. If
CloudWatch refuses that count, the members of the same page wait until it is accepted.

**`failed`** is final. Find the cause:

| Cause | Action |
|---|---|
| 422 `workflow_not_found` | The workflow was not published to this environment. Publish it. |
| 400 | The payload does not match the schema. Run `check`, then compare the release of the relay. |
| Inactive workflow, or one without steps | Run `check` and apply the definition again. |
| Attempts exhausted | Novu answered every attempt with a 402, 403 or 429, and the lookups worked. Eight attempts take about two hours. Check the plan and the rate limit. |
| The run ended without a completed step | An integration is broken. Read the step in the activity feed. |

**`unknown`** is final too. The relay could not establish whether Novu accepted the trigger, or an
accepted run had no final outcome within six hours. Timeouts, 5xx answers and failed lookups lead
here. So does a wrong key, because it also breaks the lookup. Look the run up as above and read its
steps. If there is no run, the member was not notified.

While a 401 repeats, the lookup before each retry fails too, so the delivery stays `pending` without new
attempts and ends as `unknown` six hours after the first one. Fix the key before that, and the relay
delivers it.

Do not edit a delivery row to force another send, and do not trigger by hand with the same
`transactionId` while the relay is active: parallel calls with one ID produce duplicates. The alert
event stays visible in the panel. After you fix the cause, tell the affected tenant through the usual
contact if the alert still matters.

A delivery with kind `billing` has no alert event. If it is a `stop_due` notice and nobody's trigger
was accepted, nothing stops, and the worker opens a new round at a later reconciliation. A run that
fails after a billing pass recorded the acceptance does not take the notice back, and the service
stops as scheduled. Fix the cause and watch the results `undelivered` and `no_member` of
`billing_notices_total`.

## Key rotation

Novu can hold two keys during a rotation. The old one stays valid until you delete it.

1. In the Novu dashboard, open the API keys of the environment and choose **Generate new key**.
2. Write the new key to its SSM parameter and wait for External Secrets to update the cluster.
3. Restart the API, and wait for the next run of the relay.
4. Verify both uses of the key: open the panel Inbox in a new session, and confirm that a new delivery reaches
   `confirmed`.
5. Delete the old key.

Rotation does not invalidate the subscriber tokens already issued. Open Inbox sessions continue, and
their tokens expire within 15 minutes.

After a leak, choose **Regenerate all keys** instead. Every old key stops working, within about one
minute, so suspend the relay first and resume it after step 3. A delivery whose first
attempt met a 401 waits for the lookup to work again, up to six hours. Whoever had the leaked key could mint tokens of up to one hour, the maximum that Novu allows,
so treat the Inbox as exposed for one hour after the regeneration.

The SES access key and the Telegram token rotate inside their Novu integrations.

## Kill switch

| Goal | Action |
|---|---|
| Stop every notification | Suspend the `notification-relay` CronJob in `limnopulse-gitops`. |
| Stop new alerts too | Suspend the `alert-evaluator` CronJob as well. |
| Stop one channel | Disable its integration in Novu. The other channels continue. |

Do not deactivate a workflow to stop notifications: the relay records every trigger of an inactive
workflow as `failed`, and those notifications are lost. A run that Novu already accepted continues
after the relay stops.

The outbox keeps the pending work while the relay is suspended. When the relay resumes, an opening
that was never tried follows this rule:

| Incident | Age of the outbox intent | Result |
|---|---|---|
| Open or acknowledged | Any | The member is notified, however old the intent is. |
| Resolved | One hour or less | The member is notified as usual. |
| Resolved | More than one hour | The delivery ends as `cancelled`, with the reason `incident_resolved`. Its recovery is not sent. |

A delivery that was already tried does not follow this rule: its six-hour horizon starts at the first
attempt, and it can end as `failed` or `unknown`. Before you resume after a long stop, review the
incidents that are still open: their members are notified at once.

## Offboarding a member

The order matters. A trigger, or a sign-in with a token that is still valid, can create a deleted
subscriber again.

1. Deactivate the membership in LimnoPulse. The relay checks it immediately before each trigger, and the
   API before it mints each token.
2. Wait 15 minutes. The relay run in progress ends within one minute, and the last token of the member
   expires within 15. The member loses the Inbox at that point.
3. Compute the subscriber ID. Use the user ID of the membership row, and repeat for each tenant:

   ```bash
   uv run --locked --extra dev python -c \
     'import sys; from limnopulse_core.domain.notification_handoff import notification_subscriber_id as f; print(f(*sys.argv[1:]))' \
     <tenant-id> <user-id>
   ```

4. Delete the subscriber. Novu also deletes its messages, preferences and topic subscriptions:

   ```bash
   curl -sS -X DELETE -H @<(printf 'Authorization: ApiKey %s' "$NOVU_SECRET_KEY") \
     "https://api.novu.co/v2/subscribers/<subscriber-id>"
   ```

5. Read it back with a `GET` on the same address. It must no longer exist.

Deleting the subscriber does not erase the copies held by SES, Telegram or the activity feed.
Retention is still open in [the PII backlog](../backlog/notification-pii-retention.md).

## Rollback

1. Suspend the relay and the evaluator in `limnopulse-gitops`.
2. If one channel is at fault, disable its integration in Novu and keep the relay running instead.
3. If a workflow is at fault, revert its definition in the repository, then apply, publish and check.
4. If the release is at fault, promote the previous one with the `rollback` label. This works between
   releases that both deliver through Novu. Once `enforce` has written notices, do not promote a relay
   that does not know billing while a billing intent is pending, or a billing delivery is pending or
   accepted. It reports an error for each of them and never closes them, and some hundreds of them can
   keep a new alert from being sent. Fix forward, or set the worker to `audit`, wait for the pass that
   withdraws the notices, let the present relay close the intents and their deliveries (an accepted
   one can take about 6 hours), and only then promote the older one.
5. Resume the relay, then the evaluator, and confirm that a controlled alert reaches `confirmed`.

A rollback to `main-4b11b91` or earlier crosses the cutover, and an image change alone is not enough:

- Revert the cutover manifests and the image pins in one `limnopulse-gitops` pull request. The policy
  rejects either change without the other.
- Alert rules created after the cutover have no `channels`, and one of them makes the old API fail to
  list the rules of its tenant. Fix forward instead when such a rule exists.
- The old release never sent notifications in production, so keep the relay and the evaluator suspended. Never delete outbox or delivery rows as part of a
rollback. They are the evidence of what was sent.
