package dynamo

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type relayItem struct {
	PK                    string                         `dynamodbav:"PK"`
	SK                    string                         `dynamodbav:"SK"`
	EntityType            string                         `dynamodbav:"entity_type"`
	TenantID              string                         `dynamodbav:"tenant_id"`
	OutboxID              string                         `dynamodbav:"outbox_id"`
	DeliveryID            string                         `dynamodbav:"delivery_id"`
	EventID               string                         `dynamodbav:"event_id"`
	RuleID                string                         `dynamodbav:"rule_id"`
	DependsOnOutboxID     string                         `dynamodbav:"depends_on_outbox_id"`
	Kind                  notifications.NotificationKind `dynamodbav:"kind"`
	ExpansionStatus       string                         `dynamodbav:"expansion_status"`
	ExpansionRevision     int64                          `dynamodbav:"expansion_revision"`
	ExpansionCursor       string                         `dynamodbav:"expansion_cursor"`
	ExpansionStartedAt    string                         `dynamodbav:"expansion_started_at"`
	RecipientsExamined    int                            `dynamodbav:"recipients_examined"`
	DeliveriesCreated     int                            `dynamodbav:"deliveries_created"`
	RecipientsFiltered    int                            `dynamodbav:"recipients_filtered"`
	DeliveryState         string                         `dynamodbav:"state"`
	DeliveryRevision      int64                          `dynamodbav:"delivery_revision"`
	AvailableAt           string                         `dynamodbav:"available_at"`
	RelaySchemaVersion    int64                          `dynamodbav:"relay_schema_version"`
	RelayWorkKind         notifications.WorkKind         `dynamodbav:"relay_work_kind"`
	RelayPK               string                         `dynamodbav:"relay_gsi_pk"`
	RelaySK               string                         `dynamodbav:"relay_gsi_sk"`
	RelayLeaseOwner       string                         `dynamodbav:"relay_lease_owner"`
	RelayLeaseEpoch       int64                          `dynamodbav:"relay_lease_epoch"`
	EvaluationWindowStart string                         `dynamodbav:"evaluation_window_start"`
	EvaluationWindowEnd   string                         `dynamodbav:"evaluation_window_end"`
	EvaluatedAt           string                         `dynamodbav:"evaluated_at"`
	EvaluationValue       *float64                       `dynamodbav:"evaluation_value"`
	RecipientID           string                         `dynamodbav:"recipient_id"`
	DependsOnDeliveryID   string                         `dynamodbav:"depends_on_delivery_id"`
	CreatedAt             string                         `dynamodbav:"created_at"`
	IntentCreatedAt       string                         `dynamodbav:"intent_created_at"`
	AttemptCount          int                            `dynamodbav:"attempt_count"`
	FirstAttemptAt        string                         `dynamodbav:"first_attempt_at"`
	LastAttemptAt         string                         `dynamodbav:"last_attempt_at"`
	LastAttemptOutcome    notifications.AttemptOutcome   `dynamodbav:"last_attempt_outcome"`
	AcceptedAt            string                         `dynamodbav:"accepted_at"`
	billingFields
}

func (store Store) Reload(
	ctx context.Context,
	candidate relay.Candidate,
	relayTime time.Time,
) (relay.Work, bool, error) {
	if store.Client == nil || strings.TrimSpace(store.Table) == "" {
		return relay.Work{}, false, fmt.Errorf("relay DynamoDB store is not configured")
	}
	key, err := attributevalue.MarshalMap(map[string]string{"PK": candidate.PK, "SK": candidate.SK})
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("marshal relay base key: %w", err)
	}
	output, err := store.Client.GetItem(ctx, &awssdk.GetItemInput{
		TableName: aws.String(store.Table), Key: key, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("reload relay base item: %w", err)
	}
	if len(output.Item) == 0 {
		return relay.Work{}, false, nil
	}
	var item relayItem
	if err := attributevalue.UnmarshalMap(output.Item, &item); err != nil {
		return relay.Work{}, false, fmt.Errorf("decode relay base item: %w", err)
	}
	if item.PK != candidate.PK || item.SK != candidate.SK ||
		item.RelayPK != candidate.RelayPK || item.RelaySK != candidate.RelaySK {
		return relay.Work{}, false, nil
	}
	if item.RelaySchemaVersion != notifications.RelaySchemaVersion {
		return relay.Work{}, false, fmt.Errorf("unsupported relay schema version")
	}
	_, markerExists := output.Item["relay_work_kind"]
	if markerExists && item.RelayWorkKind != candidate.Kind {
		return relay.Work{}, false, fmt.Errorf(
			"relay base work kind %q does not match candidate %q",
			item.RelayWorkKind, candidate.Kind,
		)
	}
	availableAt, err := time.Parse(fixedUTCLayout, item.AvailableAt)
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("decode relay available time: %w", err)
	}
	if availableAt.After(relayTime) || !availableAt.Equal(candidate.AvailableAt) {
		return relay.Work{}, false, nil
	}
	itemID := item.OutboxID
	state := item.ExpansionStatus
	revision := item.ExpansionRevision
	switch candidate.Kind {
	case notifications.WorkKindIntent:
		if item.EntityType != "notification_outbox" ||
			(item.Kind != notifications.NotificationKindOpening && item.Kind != notifications.NotificationKindBilling) {
			return relay.Work{}, false, fmt.Errorf("intent base item has invalid type")
		}
		if item.PK != "TENANT#"+item.TenantID || item.SK != "NOTIFICATION_OUTBOX#"+item.OutboxID {
			return relay.Work{}, false, fmt.Errorf("intent base item has invalid storage key")
		}
		if state != "pending" {
			return relay.Work{}, false, nil
		}
	case notifications.WorkKindDependency:
		if item.EntityType != "notification_outbox" || item.Kind != notifications.NotificationKindRecovery {
			return relay.Work{}, false, fmt.Errorf("dependency base item has invalid type")
		}
		if item.PK != "TENANT#"+item.TenantID || item.SK != "NOTIFICATION_OUTBOX#"+item.OutboxID {
			return relay.Work{}, false, fmt.Errorf("dependency base item has invalid storage key")
		}
		if state != "pending" {
			return relay.Work{}, false, nil
		}
	case notifications.WorkKindDelivery:
		if item.EntityType != "notification_delivery" {
			return relay.Work{}, false, fmt.Errorf("delivery base item has invalid type")
		}
		if item.PK != "NOTIFICATION_OUTBOX#"+item.OutboxID || item.SK != "DELIVERY#"+item.DeliveryID {
			return relay.Work{}, false, fmt.Errorf("delivery base item has invalid storage key")
		}
		itemID = item.DeliveryID
		state = item.DeliveryState
		revision = item.DeliveryRevision
		deliveryState := notifications.DeliveryState(state)
		if err := deliveryState.Validate(); err != nil {
			return relay.Work{}, false, err
		}
		if deliveryState.IsTerminal() {
			return relay.Work{}, false, nil
		}
	default:
		return relay.Work{}, false, candidate.Kind.Validate()
	}
	if itemID == "" || item.TenantID == "" || item.OutboxID == "" || !sourceIsComplete(item) ||
		state == "" || item.Kind.Validate() != nil {
		return relay.Work{}, false, fmt.Errorf("relay base item is incomplete")
	}
	wantIndex, err := notifications.BuildRelayIndexKey(candidate.Kind, item.TenantID, itemID, availableAt)
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("validate relay index: %w", err)
	}
	if wantIndex.PartitionKey != item.RelayPK || wantIndex.SortKey != item.RelaySK {
		return relay.Work{}, false, nil
	}
	expansionStartedAt, err := optionalTime("expansion start time", item.ExpansionStartedAt)
	if err != nil {
		return relay.Work{}, false, err
	}
	createdAt, err := time.Parse(fixedUTCLayout, item.CreatedAt)
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("decode relay created time: %w", err)
	}
	intentCreatedAt := createdAt
	if candidate.Kind == notifications.WorkKindDelivery {
		if intentCreatedAt, err = time.Parse(fixedUTCLayout, item.IntentCreatedAt); err != nil {
			return relay.Work{}, false, fmt.Errorf("decode relay intent created time: %w", err)
		}
	}
	evaluation, billing, err := sourceSnapshot(candidate.Kind, item)
	if err != nil {
		return relay.Work{}, false, err
	}
	progress, err := deliveryProgress(candidate.Kind, item)
	if err != nil {
		return relay.Work{}, false, fmt.Errorf("decode delivery progress: %w", err)
	}
	return relay.Work{
		Candidate: candidate, TenantID: item.TenantID, ItemID: itemID,
		OutboxID: item.OutboxID, DeliveryID: item.DeliveryID, EventID: item.EventID, RuleID: item.RuleID,
		DependsOnOutboxID: item.DependsOnOutboxID, NotificationKind: item.Kind,
		State: state, Revision: revision, Cursor: item.ExpansionCursor,
		ExpansionStartedAt: expansionStartedAt, RecipientsExamined: item.RecipientsExamined,
		DeliveriesCreated:  item.DeliveriesCreated,
		RecipientsFiltered: item.RecipientsFiltered, LeaseOwner: item.RelayLeaseOwner,
		LeaseEpoch: item.RelayLeaseEpoch, CreatedAt: createdAt, IntentCreatedAt: intentCreatedAt,
		Evaluation: evaluation, Billing: billing, Delivery: progress,
	}, true, nil
}

func sourceIsComplete(item relayItem) bool {
	if item.Kind == notifications.NotificationKindBilling {
		return item.EventID == "" && item.RuleID == ""
	}
	return item.EventID != "" && item.RuleID != ""
}

func sourceSnapshot(
	kind notifications.WorkKind,
	item relayItem,
) (relay.EvaluationSnapshot, notifications.BillingNotice, error) {
	if item.Kind != notifications.NotificationKindBilling {
		evaluation, err := evaluationSnapshotFromItem(item)
		return evaluation, notifications.BillingNotice{}, err
	}
	if kind != notifications.WorkKindIntent {
		return relay.EvaluationSnapshot{}, notifications.BillingNotice{}, nil
	}
	notice, err := item.billingFields.notice(item.TenantID, item.OutboxID)
	return relay.EvaluationSnapshot{}, notice, err
}

func deliveryProgress(kind notifications.WorkKind, item relayItem) (notifications.DeliveryProgress, error) {
	if kind != notifications.WorkKindDelivery {
		return notifications.DeliveryProgress{}, nil
	}
	progress := notifications.DeliveryProgress{
		RecipientID: item.RecipientID, DependsOnOutboxID: item.DependsOnOutboxID,
		DependsOnDeliveryID: item.DependsOnDeliveryID, Attempts: item.AttemptCount,
		LastAttemptOutcome: item.LastAttemptOutcome,
	}
	for _, field := range []struct {
		name   string
		value  string
		target *time.Time
	}{
		{"first attempt time", item.FirstAttemptAt, &progress.FirstAttemptAt},
		{"last attempt time", item.LastAttemptAt, &progress.LastAttemptAt},
		{"accepted time", item.AcceptedAt, &progress.AcceptedAt},
	} {
		parsed, err := optionalTime(field.name, field.value)
		if err != nil {
			return notifications.DeliveryProgress{}, err
		}
		*field.target = parsed
	}
	return progress, progress.Validate(notifications.DeliveryState(item.DeliveryState))
}

func optionalTime(name, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	parsed, err := time.Parse(fixedUTCLayout, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("decode %s: %w", name, err)
	}
	return parsed, nil
}

func evaluationSnapshotFromItem(item relayItem) (relay.EvaluationSnapshot, error) {
	windowStart, err := time.Parse(fixedUTCLayout, item.EvaluationWindowStart)
	if err != nil {
		return relay.EvaluationSnapshot{}, fmt.Errorf("decode relay evaluation window start: %w", err)
	}
	windowEnd, err := time.Parse(fixedUTCLayout, item.EvaluationWindowEnd)
	if err != nil {
		return relay.EvaluationSnapshot{}, fmt.Errorf("decode relay evaluation window end: %w", err)
	}
	evaluatedAt, err := time.Parse(fixedUTCLayout, item.EvaluatedAt)
	if err != nil {
		return relay.EvaluationSnapshot{}, fmt.Errorf("decode relay evaluation time: %w", err)
	}
	snapshot := relay.EvaluationSnapshot{
		WindowStart: windowStart, WindowEnd: windowEnd, EvaluatedAt: evaluatedAt,
		Value: item.EvaluationValue,
	}
	if err := snapshot.Validate(); err != nil {
		return relay.EvaluationSnapshot{}, fmt.Errorf("validate relay evaluation snapshot: %w", err)
	}
	return snapshot, nil
}
