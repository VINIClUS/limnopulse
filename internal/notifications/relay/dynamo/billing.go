package dynamo

import (
	"context"
	"fmt"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
)

type billingFields struct {
	BillingStep        notifications.BillingStep `dynamodbav:"billing_step"`
	BillingCausedAt    string                    `dynamodbav:"billing_caused_at"`
	BillingRound       int64                     `dynamodbav:"billing_round"`
	BillingEffectiveAt string                    `dynamodbav:"billing_effective_at"`
	BillingSendUntil   string                    `dynamodbav:"billing_send_until"`
	CancelledAt        string                    `dynamodbav:"cancelled_at"`
}

func (fields billingFields) notice(tenantID, outboxID string) (notifications.BillingNotice, error) {
	notice := notifications.BillingNotice{
		TenantID: tenantID, OutboxID: outboxID, Step: fields.BillingStep, Round: fields.BillingRound,
	}
	for _, field := range []struct {
		name   string
		value  string
		target *time.Time
	}{
		{"billing cause time", fields.BillingCausedAt, &notice.CausedAt},
		{"billing effective time", fields.BillingEffectiveAt, &notice.EffectiveAt},
		{"billing last send time", fields.BillingSendUntil, &notice.SendUntil},
		{"billing cancellation time", fields.CancelledAt, &notice.CancelledAt},
	} {
		parsed, err := optionalTime(field.name, field.value)
		if err != nil {
			return notifications.BillingNotice{}, err
		}
		*field.target = parsed
	}
	return notice, notice.Validate()
}

func (store Store) planBilling(ctx context.Context, work relay.Work, now time.Time) (relay.HandoffPlan, error) {
	notice, err := store.loadBillingNotice(ctx, work)
	if err != nil {
		return relay.HandoffPlan{}, err
	}
	if cause := notice.SilencedBy(now); cause != "" {
		return relay.HandoffPlan{CancellationCause: cause}, nil
	}
	handoff, err := notifications.NewBillingHandoff(notice, work.Delivery.RecipientID, store.Links)
	if err != nil {
		return relay.HandoffPlan{}, fmt.Errorf("%w: %w", relay.ErrInvalidSource, err)
	}
	return store.planForMember(ctx, work, handoff)
}

func (store Store) loadBillingNotice(ctx context.Context, work relay.Work) (notifications.BillingNotice, error) {
	item, err := store.getConsistent(ctx, "TENANT#"+work.TenantID, "NOTIFICATION_OUTBOX#"+work.OutboxID)
	if err != nil {
		return notifications.BillingNotice{}, err
	}
	if len(item) == 0 {
		return notifications.BillingNotice{}, fmt.Errorf("%w: billing notice is missing", relay.ErrInvalidSource)
	}
	var intent relayItem
	if err := attributevalue.UnmarshalMap(item, &intent); err != nil {
		return notifications.BillingNotice{}, fmt.Errorf("%w: decode billing notice: %w", relay.ErrInvalidSource, err)
	}
	if intent.EntityType != "notification_outbox" || intent.Kind != notifications.NotificationKindBilling ||
		intent.TenantID != work.TenantID || intent.OutboxID != work.OutboxID {
		return notifications.BillingNotice{}, fmt.Errorf("%w: billing notice identity is invalid", relay.ErrInvalidSource)
	}
	notice, err := intent.notice(intent.TenantID, intent.OutboxID)
	if err != nil {
		return notifications.BillingNotice{}, fmt.Errorf("%w: %w", relay.ErrInvalidSource, err)
	}
	return notice, nil
}
