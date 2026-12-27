package dynamo

import (
	"context"
	"fmt"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
)

type eventSnapshot struct {
	EntityType  string  `dynamodbav:"entity_type"`
	TenantID    string  `dynamodbav:"tenant_id"`
	EventID     string  `dynamodbav:"event_id"`
	RuleID      string  `dynamodbav:"rule_id"`
	RuleName    string  `dynamodbav:"rule_name"`
	Severity    string  `dynamodbav:"severity"`
	Status      string  `dynamodbav:"status"`
	AssetID     string  `dynamodbav:"asset_id"`
	ComponentID string  `dynamodbav:"component_id"`
	MetricKey   string  `dynamodbav:"metric_key"`
	Operator    string  `dynamodbav:"operator"`
	Threshold   float64 `dynamodbav:"threshold"`
}

func (store Store) PlanHandoff(ctx context.Context, work relay.Work, now time.Time) (relay.HandoffPlan, error) {
	switch work.NotificationKind {
	case notifications.NotificationKindOpening, notifications.NotificationKindRecovery:
		return store.planAlert(ctx, work, now)
	case notifications.NotificationKindBilling:
		return store.planBilling(ctx, work, now)
	default:
		return relay.HandoffPlan{}, fmt.Errorf("%w: %w", relay.ErrInvalidSource, work.NotificationKind.Validate())
	}
}

func (store Store) planAlert(ctx context.Context, work relay.Work, now time.Time) (relay.HandoffPlan, error) {
	if work.NotificationKind == notifications.NotificationKindRecovery {
		opening, err := store.openingState(ctx, work)
		if err != nil {
			return relay.HandoffPlan{}, err
		}
		if opening == notifications.DeliveryStatePending {
			return relay.HandoffPlan{WaitForOpening: true}, nil
		}
		if !opening.ReachedTheProvider() {
			return relay.HandoffPlan{CancellationCause: notifications.ReasonOpeningNotAccepted}, nil
		}
	}
	event, err := store.loadEvent(ctx, work)
	if err != nil {
		return relay.HandoffPlan{}, err
	}
	if work.NotificationKind == notifications.NotificationKindOpening && work.Delivery.Attempts == 0 &&
		event.Status == "resolved" && notifications.StaleAfterResolution(work.IntentCreatedAt, now) {
		return relay.HandoffPlan{CancellationCause: notifications.ReasonIncidentResolved}, nil
	}
	handoff, err := notifications.NewHandoff(notifications.AlertSource{
		TenantID: work.TenantID, RecipientID: work.Delivery.RecipientID, EventID: work.EventID,
		Kind: work.NotificationKind, Severity: notifications.Severity(event.Severity),
		RuleName: event.RuleName, AssetID: event.AssetID, ComponentID: event.ComponentID,
		MetricKey: event.MetricKey, Operator: event.Operator, Threshold: event.Threshold,
		ObservedValue: work.Evaluation.Value, WindowStart: work.Evaluation.WindowStart,
		WindowEnd: work.Evaluation.WindowEnd,
	}, store.Links)
	if err != nil {
		return relay.HandoffPlan{}, fmt.Errorf("%w: %w", relay.ErrInvalidSource, err)
	}
	return store.planForMember(ctx, work, handoff)
}

func (store Store) planForMember(
	ctx context.Context,
	work relay.Work,
	handoff notifications.Handoff,
) (relay.HandoffPlan, error) {
	if handoff.DeliveryID != work.DeliveryID {
		return relay.HandoffPlan{}, fmt.Errorf("%w: delivery identity diverges", relay.ErrInvalidSource)
	}
	active, err := store.membershipActive(ctx, work.TenantID, work.Delivery.RecipientID)
	if err != nil {
		return relay.HandoffPlan{}, err
	}
	if !active {
		return relay.HandoffPlan{CancellationCause: notifications.ReasonMembershipInactive}, nil
	}
	return relay.HandoffPlan{Handoff: handoff}, nil
}

func (store Store) openingState(ctx context.Context, work relay.Work) (notifications.DeliveryState, error) {
	item, err := store.getConsistent(
		ctx, "NOTIFICATION_OUTBOX#"+work.Delivery.DependsOnOutboxID, "DELIVERY#"+work.Delivery.DependsOnDeliveryID,
	)
	if err != nil {
		return "", err
	}
	if len(item) == 0 {
		return "", fmt.Errorf("%w: opening delivery is missing", relay.ErrInvalidSource)
	}
	var opening openingDelivery
	if err := attributevalue.UnmarshalMap(item, &opening); err != nil {
		return "", fmt.Errorf("%w: decode opening delivery: %w", relay.ErrInvalidSource, err)
	}
	if err := opening.validate(work, work.Delivery.DependsOnOutboxID); err != nil {
		return "", fmt.Errorf("%w: %w", relay.ErrInvalidSource, err)
	}
	if opening.RecipientID != work.Delivery.RecipientID {
		return "", fmt.Errorf("%w: opening delivery has another recipient", relay.ErrInvalidSource)
	}
	return notifications.DeliveryState(opening.State), nil
}

func (store Store) loadEvent(ctx context.Context, work relay.Work) (eventSnapshot, error) {
	item, err := store.getConsistent(ctx, "TENANT#"+work.TenantID, "ALERT_EVENT#"+work.EventID)
	if err != nil {
		return eventSnapshot{}, err
	}
	if len(item) == 0 {
		return eventSnapshot{}, fmt.Errorf("%w: alert event is missing", relay.ErrInvalidSource)
	}
	var event eventSnapshot
	if err := attributevalue.UnmarshalMap(item, &event); err != nil {
		return eventSnapshot{}, fmt.Errorf("%w: decode alert event: %w", relay.ErrInvalidSource, err)
	}
	if event.EntityType != "alert_event" || event.TenantID != work.TenantID ||
		event.EventID != work.EventID || event.RuleID != work.RuleID {
		return eventSnapshot{}, fmt.Errorf("%w: alert event identity is invalid", relay.ErrInvalidSource)
	}
	return event, nil
}

func (store Store) membershipActive(ctx context.Context, tenantID, recipientID string) (bool, error) {
	item, err := store.getConsistent(ctx, "TENANT#"+tenantID, "MEMBER#"+recipientID)
	if err != nil || len(item) == 0 {
		return false, err
	}
	var member memberSnapshot
	if err := attributevalue.UnmarshalMap(item, &member); err != nil {
		return false, fmt.Errorf("%w: decode current membership: %w", relay.ErrInvalidSource, err)
	}
	if err := member.validate(tenantID); err != nil || member.RecipientID != recipientID {
		return false, fmt.Errorf("%w: current membership is malformed", relay.ErrInvalidSource)
	}
	return member.Status == "active", nil
}
