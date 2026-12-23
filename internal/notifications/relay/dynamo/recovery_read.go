package dynamo

import (
	"context"
	"fmt"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type openingDelivery struct {
	PK          string `dynamodbav:"PK"`
	SK          string `dynamodbav:"SK"`
	EntityType  string `dynamodbav:"entity_type"`
	TenantID    string `dynamodbav:"tenant_id"`
	OutboxID    string `dynamodbav:"outbox_id"`
	DeliveryID  string `dynamodbav:"delivery_id"`
	EventID     string `dynamodbav:"event_id"`
	RuleID      string `dynamodbav:"rule_id"`
	Kind        string `dynamodbav:"kind"`
	RecipientID string `dynamodbav:"recipient_id"`
	State       string `dynamodbav:"state"`
	Revision    int64  `dynamodbav:"delivery_revision"`
}

func (delivery openingDelivery) validate(work relay.Work, outboxID string) error {
	if delivery.EntityType != "notification_delivery" || delivery.TenantID != work.TenantID ||
		delivery.OutboxID != outboxID || delivery.EventID != work.EventID ||
		delivery.RuleID != work.RuleID || delivery.Kind != string(notifications.NotificationKindOpening) ||
		delivery.PK != "NOTIFICATION_OUTBOX#"+outboxID || delivery.SK != "DELIVERY#"+delivery.DeliveryID ||
		delivery.RecipientID == "" || notifications.DeliveryState(delivery.State).Validate() != nil ||
		delivery.Revision < 1 {
		return fmt.Errorf("opening delivery is malformed")
	}
	return nil
}

type openingDeliveryPage struct {
	Deliveries []openingDelivery
	NextCursor string
}

func (store Store) findExpandedOpening(
	ctx context.Context,
	work relay.Work,
	relayTime time.Time,
) (bool, error) {
	item, err := store.getConsistent(
		ctx, "TENANT#"+work.TenantID, "NOTIFICATION_OUTBOX#"+work.DependsOnOutboxID,
	)
	if err != nil || len(item) == 0 {
		return false, err
	}
	var opening struct {
		PK              string `dynamodbav:"PK"`
		SK              string `dynamodbav:"SK"`
		EntityType      string `dynamodbav:"entity_type"`
		TenantID        string `dynamodbav:"tenant_id"`
		OutboxID        string `dynamodbav:"outbox_id"`
		EventID         string `dynamodbav:"event_id"`
		Kind            string `dynamodbav:"kind"`
		ExpansionStatus string `dynamodbav:"expansion_status"`
		AvailableAt     string `dynamodbav:"available_at"`
	}
	if err := attributevalue.UnmarshalMap(item, &opening); err != nil {
		return false, fmt.Errorf("decode opening notification outbox: %w", err)
	}
	if opening.EntityType != "notification_outbox" || opening.TenantID != work.TenantID ||
		opening.OutboxID != work.DependsOnOutboxID || opening.EventID != work.EventID ||
		opening.Kind != string(notifications.NotificationKindOpening) {
		return false, fmt.Errorf("opening notification outbox identity is invalid")
	}
	if opening.ExpansionStatus == "expanded" {
		return true, nil
	}
	next := relayTime.Add(time.Minute)
	if opening.AvailableAt != "" {
		availableAt, parseErr := time.Parse(fixedUTCLayout, opening.AvailableAt)
		if parseErr != nil {
			return false, fmt.Errorf("opening notification availability is invalid")
		}
		if availableAt.After(relayTime) {
			next = availableAt
		}
	}
	return false, &relay.RetryAtError{At: next}
}

func (store Store) queryOpeningDeliveries(
	ctx context.Context,
	work relay.Work,
	pageSize int,
) (openingDeliveryPage, error) {
	values, err := attributevalue.MarshalMap(map[string]string{
		":pk": "NOTIFICATION_OUTBOX#" + work.DependsOnOutboxID, ":delivery_prefix": "DELIVERY#",
	})
	if err != nil {
		return openingDeliveryPage{}, err
	}
	input := &awssdk.QueryInput{
		TableName:                 aws.String(store.Table),
		KeyConditionExpression:    aws.String("#pk = :pk AND begins_with(#sk, :delivery_prefix)"),
		ExpressionAttributeNames:  map[string]string{"#pk": "PK", "#sk": "SK"},
		ExpressionAttributeValues: values, Limit: aws.Int32(int32(pageSize)),
		ConsistentRead: aws.Bool(true),
	}
	if work.Cursor != "" {
		input.ExclusiveStartKey, err = decodeBaseCursor(work.Cursor)
		if err != nil {
			return openingDeliveryPage{}, fmt.Errorf("decode dependency cursor: %w", err)
		}
	}
	output, err := store.Client.Query(ctx, input)
	if err != nil {
		return openingDeliveryPage{}, fmt.Errorf("query opening deliveries: %w", err)
	}
	page := openingDeliveryPage{Deliveries: make([]openingDelivery, 0, len(output.Items))}
	for _, item := range output.Items {
		var delivery openingDelivery
		if err := attributevalue.UnmarshalMap(item, &delivery); err != nil {
			return openingDeliveryPage{}, fmt.Errorf("decode opening delivery: %w", err)
		}
		if err := delivery.validate(work, work.DependsOnOutboxID); err != nil {
			return openingDeliveryPage{}, err
		}
		page.Deliveries = append(page.Deliveries, delivery)
	}
	if len(output.LastEvaluatedKey) != 0 {
		page.NextCursor, err = encodeBaseCursor(output.LastEvaluatedKey)
		if err != nil {
			return openingDeliveryPage{}, fmt.Errorf("encode dependency cursor: %w", err)
		}
	}
	return page, nil
}
