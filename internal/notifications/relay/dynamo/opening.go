package dynamo

import (
	"context"
	"fmt"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
)

func (store Store) ExpandIntent(
	ctx context.Context,
	work relay.Work,
	request relay.ExpandRequest,
) (relay.WorkResult, error) {
	if work.Kind != notifications.WorkKindIntent || (work.NotificationKind != notifications.NotificationKindOpening &&
		work.NotificationKind != notifications.NotificationKindBilling) {
		return relay.WorkResult{}, fmt.Errorf("invalid opening expansion work")
	}
	if err := validateExpansion(work, request); err != nil {
		return relay.WorkResult{}, err
	}
	if work.NotificationKind == notifications.NotificationKindBilling &&
		work.Billing.SilencedBy(request.RelayTime) != "" {
		return relay.WorkResult{}, store.commitFanoutPage(ctx, work, request, nil, relay.WorkResult{}, "")
	}
	page, err := store.queryMemberships(ctx, work, request.PageSize)
	if err != nil {
		return relay.WorkResult{}, err
	}
	expansionStartedAt := work.ExpansionStartedAt
	if expansionStartedAt.IsZero() {
		expansionStartedAt = request.RelayTime
	}
	result := relay.WorkResult{RecipientsExamined: page.Malformed, RecipientsMalformed: page.Malformed}
	deliveries := make([]notifications.Delivery, 0, len(page.Members))
	for _, member := range page.Members {
		result.RecipientsExamined++
		createdAt, parseErr := time.Parse(time.RFC3339Nano, member.CreatedAt)
		if parseErr != nil {
			return relay.WorkResult{}, fmt.Errorf("tenant membership timestamp is malformed")
		}
		if member.Status != "active" || createdAt.After(expansionStartedAt) {
			result.RecipientsFiltered++
			continue
		}
		delivery, buildErr := deliveryFor(work, request, member.RecipientID, "")
		if buildErr != nil {
			return relay.WorkResult{}, fmt.Errorf("build opening delivery: %w", buildErr)
		}
		deliveries = append(deliveries, delivery)
		result.DeliveriesCreated++
	}
	if err := store.commitFanoutPage(ctx, work, request, deliveries, result, page.NextCursor); err != nil {
		return relay.WorkResult{}, err
	}
	return result, nil
}

func validateExpansion(work relay.Work, request relay.ExpandRequest) error {
	if work.State != "pending" || work.LeaseOwner == "" || work.LeaseEpoch < 1 {
		return fmt.Errorf("invalid expansion lease")
	}
	if request.RelayTime.IsZero() || request.PageSize < 1 || request.PageSize > 99 {
		return fmt.Errorf("invalid expansion request")
	}
	return nil
}

func deliveryFor(
	work relay.Work,
	request relay.ExpandRequest,
	recipientID string,
	openingDeliveryID string,
) (notifications.Delivery, error) {
	sourceID := work.EventID
	if work.NotificationKind == notifications.NotificationKindBilling {
		sourceID = work.OutboxID
	}
	deliveryID, err := notifications.NewDeliveryID(sourceID, work.NotificationKind, recipientID)
	if err != nil {
		return notifications.Delivery{}, err
	}
	delivery := notifications.Delivery{
		TenantID: work.TenantID, OutboxID: work.OutboxID, DeliveryID: deliveryID,
		EventID: work.EventID, RuleID: work.RuleID, Kind: work.NotificationKind,
		DependsOnOutboxID: work.DependsOnOutboxID, DependsOnDeliveryID: openingDeliveryID,
		RecipientID: recipientID, CreatedAt: request.RelayTime,
	}
	return delivery, delivery.Validate()
}
