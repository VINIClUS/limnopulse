# Notification PII Retention and Redaction Backlog

Since [ADR-024](../adr/ADR-024-novu-cloud-delivers-notifications.md), LimnoPulse does not store
email addresses, Telegram chats or rendered content on notification rows. The obligation moved
instead of disappearing: Novu Cloud, a processor in the United States, holds the email address, the
Telegram chat, the Inbox messages, the preferences and a history of each run. SES and Telegram
receive the content as well. In LimnoPulse, outbox and delivery rows keep tenant, user and event IDs,
currently without a TTL, and DynamoDB backups can outlive active rows.

A future milestone must establish, with product/legal/security owners:

- the legal basis and contract terms for the processor and for the international transfer;
- retention periods in Novu by plan, and in LimnoPulse by delivery state and tenant plan;
- the minimum idempotency evidence to keep when delivery rows are archived or deleted;
- backup/PITR expiry and deletion propagation expectations;
- tenant offboarding behavior, which must delete every subscriber of the tenant, and a verifiable
  deletion report;
- data-subject access, correction and deletion workflows that include Novu, SES and Telegram;
- what happens to an email address in Novu after it changes in Cognito;
- free text in rule names, which reaches Novu, email and Telegram;
- authorization and audit controls for operations, the Novu dashboard and support;
- encryption-key and regional-residency requirements;
- metrics that report lifecycle progress without address, content or tenant cardinality;
- treatment of the SES account suppression list, including the legal/product basis for retaining a
  do-not-contact signal after a member leaves.

Offboarding one member is a manual procedure today, described in the
[notifications runbook](../runbooks/notifications-novu.md#offboarding-a-member).

No retention worker should be introduced until its interaction with delivery idempotency, recovery
dependencies, late run confirmation and audit requirements is specified and tested.
