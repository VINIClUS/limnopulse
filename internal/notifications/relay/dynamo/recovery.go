package dynamo

import (
	"context"
	"fmt"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
)

func (store Store) ExpandDependency(
	ctx context.Context,
	work relay.Work,
	request relay.ExpandRequest,
) (relay.WorkResult, error) {
	if work.Kind != notifications.WorkKindDependency ||
		work.NotificationKind != notifications.NotificationKindRecovery || work.DependsOnOutboxID == "" {
		return relay.WorkResult{}, fmt.Errorf("invalid recovery expansion work")
	}
	if err := validateExpansion(work, request); err != nil {
		return relay.WorkResult{}, err
	}
	announced, err := store.findExpandedOpening(ctx, work, request.RelayTime)
	if err != nil {
		return relay.WorkResult{}, err
	}
	if !announced {
		return relay.WorkResult{}, store.commitFanoutPage(ctx, work, request, nil, relay.WorkResult{}, "")
	}
	page, err := store.queryOpeningDeliveries(ctx, work, request.PageSize)
	if err != nil {
		return relay.WorkResult{}, err
	}
	result := relay.WorkResult{RecipientsExamined: page.Malformed, RecipientsMalformed: page.Malformed}
	deliveries := make([]notifications.Delivery, 0, len(page.Deliveries))
	for _, opening := range page.Deliveries {
		delivery, buildErr := deliveryFor(work, request, opening.RecipientID, opening.DeliveryID)
		if buildErr != nil {
			return relay.WorkResult{}, fmt.Errorf("build recovery delivery: %w", buildErr)
		}
		deliveries = append(deliveries, delivery)
		result.RecipientsExamined++
		result.DeliveriesCreated++
	}
	if err := store.commitFanoutPage(ctx, work, request, deliveries, result, page.NextCursor); err != nil {
		return relay.WorkResult{}, err
	}
	return result, nil
}
