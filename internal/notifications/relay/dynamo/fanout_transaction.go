package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func reportMalformed(ctx context.Context, request relay.ExpandRequest, count int) error {
	if count == 0 || request.ReportMalformed == nil {
		return nil
	}
	if err := request.ReportMalformed(ctx, count); err != nil {
		return fmt.Errorf("%w: %w", relay.ErrLossUnreported, err)
	}
	return nil
}

func (store Store) commitFanoutPage(
	ctx context.Context,
	work relay.Work,
	request relay.ExpandRequest,
	deliveries []notifications.Delivery,
	result relay.WorkResult,
	nextCursor string,
) error {
	if err := reportMalformed(ctx, request, result.RecipientsMalformed); err != nil {
		return err
	}
	items := make([]types.TransactWriteItem, 0, len(deliveries)+1)
	for _, delivery := range deliveries {
		mutation, err := store.deliveryMutation(work, delivery, request.RelayTime)
		if err != nil {
			return err
		}
		items = append(items, types.TransactWriteItem{Update: mutation})
	}
	if len(items) >= 100 {
		return fmt.Errorf("relay fanout page exceeds DynamoDB transaction capacity")
	}
	outboxMutation, err := store.outboxMutation(work, request, result, nextCursor)
	if err != nil {
		return err
	}
	items = append(items, types.TransactWriteItem{Update: outboxMutation})
	token := fanoutToken(work, deliveries, request.RelayTime, nextCursor)
	_, err = store.Client.TransactWriteItems(ctx, &awssdk.TransactWriteItemsInput{
		TransactItems: items, ClientRequestToken: aws.String(token),
	})
	if err != nil {
		return fmt.Errorf("commit relay fanout page: %w", err)
	}
	return nil
}

func (store Store) deliveryMutation(
	work relay.Work,
	delivery notifications.Delivery,
	availableAt time.Time,
) (*types.Update, error) {
	key, err := notifications.DeliveryStorageKey(delivery.OutboxID, delivery.DeliveryID)
	if err != nil {
		return nil, err
	}
	encodedKey, err := attributevalue.MarshalMap(map[string]string{"PK": key.PartitionKey, "SK": key.SortKey})
	if err != nil {
		return nil, err
	}
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDelivery, delivery.TenantID, delivery.DeliveryID, availableAt,
	)
	if err != nil {
		return nil, err
	}
	createdAt := delivery.CreatedAt.UTC().Format(fixedUTCLayout)
	attributes := map[string]any{
		"entity_type": "notification_delivery", "relay_schema_version": notifications.RelaySchemaVersion,
		"tenant_id": delivery.TenantID, "outbox_id": delivery.OutboxID, "delivery_id": delivery.DeliveryID,
		"kind":         string(delivery.Kind),
		"recipient_id": delivery.RecipientID, "state": string(notifications.DeliveryStatePending),
		"delivery_revision": int64(1), "attempt_count": 0, "created_at": createdAt, "updated_at": createdAt,
		"intent_created_at": work.CreatedAt.UTC().Format(fixedUTCLayout),
		"available_at":      availableAt.UTC().Format(fixedUTCLayout),
		"relay_work_kind":   string(notifications.WorkKindDelivery),
		"relay_gsi_pk":      index.PartitionKey, "relay_gsi_sk": index.SortKey,
	}
	if delivery.Kind != notifications.NotificationKindBilling {
		attributes["event_id"] = delivery.EventID
		attributes["rule_id"] = delivery.RuleID
		attributes["evaluation_window_start"] = work.Evaluation.WindowStart.UTC().Format(fixedUTCLayout)
		attributes["evaluation_window_end"] = work.Evaluation.WindowEnd.UTC().Format(fixedUTCLayout)
		attributes["evaluated_at"] = work.Evaluation.EvaluatedAt.UTC().Format(fixedUTCLayout)
		if work.Evaluation.Value != nil {
			attributes["evaluation_value"] = *work.Evaluation.Value
		}
	}
	if delivery.Kind == notifications.NotificationKindRecovery {
		attributes["depends_on_outbox_id"] = delivery.DependsOnOutboxID
		attributes["depends_on_delivery_id"] = delivery.DependsOnDeliveryID
	}
	names := make(map[string]string, len(attributes))
	values := make(map[string]any, len(attributes))
	set := make([]string, 0, len(attributes))
	for _, name := range slices.Sorted(maps.Keys(attributes)) {
		names["#"+name] = name
		values[":"+name] = attributes[name]
		set = append(set, fmt.Sprintf("#%s = :%s", name, name))
	}
	encodedValues, err := attributevalue.MarshalMap(values)
	if err != nil {
		return nil, err
	}
	return &types.Update{
		TableName: aws.String(store.Table), Key: encodedKey,
		UpdateExpression:         aws.String("SET " + strings.Join(set, ", ")),
		ConditionExpression:      aws.String("attribute_not_exists(#delivery_id)"),
		ExpressionAttributeNames: names, ExpressionAttributeValues: encodedValues,
	}, nil
}

func (store Store) outboxMutation(
	work relay.Work,
	request relay.ExpandRequest,
	page relay.WorkResult,
	nextCursor string,
) (*types.Update, error) {
	key, err := attributevalue.MarshalMap(map[string]string{"PK": work.PK, "SK": work.SK})
	if err != nil {
		return nil, err
	}
	startedAt := work.ExpansionStartedAt
	if startedAt.IsZero() {
		startedAt = request.RelayTime
	}
	values := map[string]any{
		":state": work.State, ":revision": work.Revision, ":cursor": work.Cursor,
		":lease_owner": work.LeaseOwner, ":lease_epoch": work.LeaseEpoch,
		":relay_work_kind": string(work.Kind), ":relay_pk": work.RelayPK, ":relay_sk": work.RelaySK,
		":started_at":          startedAt.UTC().Format(fixedUTCLayout),
		":next_revision":       work.Revision + 1,
		":recipients_examined": work.RecipientsExamined + page.RecipientsExamined,
		":deliveries_created":  work.DeliveriesCreated + page.DeliveriesCreated,
		":recipients_filtered": work.RecipientsFiltered + page.RecipientsFiltered,
		":relay_time":          request.RelayTime.UTC().Format(fixedUTCLayout),
	}
	names := map[string]string{
		"#status": "expansion_status", "#revision": "expansion_revision",
		"#cursor": "expansion_cursor", "#lease_owner": "relay_lease_owner",
		"#lease_epoch": "relay_lease_epoch", "#lease_expires": "relay_lease_expires_at",
		"#relay_work_kind": "relay_work_kind", "#relay_pk": "relay_gsi_pk",
		"#relay_sk": "relay_gsi_sk", "#available_at": "available_at",
		"#started_at":          "expansion_started_at",
		"#recipients_examined": "recipients_examined", "#deliveries_created": "deliveries_created",
		"#recipients_filtered": "recipients_filtered",
	}
	condition := "#status = :state "
	if work.Revision == 0 {
		condition += "AND (attribute_not_exists(#revision) OR #revision = :revision) "
	} else {
		condition += "AND #revision = :revision "
	}
	if work.Cursor == "" {
		condition += "AND (attribute_not_exists(#cursor) OR #cursor = :cursor) "
	} else {
		condition += "AND #cursor = :cursor "
	}
	condition += "AND #lease_owner = :lease_owner AND #lease_epoch = :lease_epoch " +
		"AND #relay_work_kind = :relay_work_kind AND #relay_pk = :relay_pk AND #relay_sk = :relay_sk"
	set := []string{
		"#relay_work_kind = :relay_work_kind",
		"#started_at = if_not_exists(#started_at, :started_at)", "#revision = :next_revision",
		"#recipients_examined = :recipients_examined", "#deliveries_created = :deliveries_created",
		"#recipients_filtered = :recipients_filtered",
	}
	remove := []string{"#lease_owner", "#lease_epoch", "#lease_expires"}
	if nextCursor == "" {
		names["#expanded_at"] = "expanded_at"
		values[":expanded"] = "expanded"
		set = append(set, "#status = :expanded", "#expanded_at = :relay_time")
		remove = append(remove, "#cursor", "#relay_pk", "#relay_sk", "#available_at")
	} else {
		index, indexErr := notifications.BuildRelayIndexKey(
			work.Kind, work.TenantID, work.ItemID, request.RelayTime,
		)
		if indexErr != nil {
			return nil, indexErr
		}
		values[":next_cursor"] = nextCursor
		values[":next_relay_pk"] = index.PartitionKey
		values[":next_relay_sk"] = index.SortKey
		set = append(set, "#cursor = :next_cursor", "#available_at = :relay_time",
			"#relay_pk = :next_relay_pk", "#relay_sk = :next_relay_sk")
	}
	encodedValues, err := attributevalue.MarshalMap(values)
	if err != nil {
		return nil, err
	}
	return &types.Update{
		TableName: aws.String(store.Table), Key: key,
		UpdateExpression:    aws.String("SET " + strings.Join(set, ", ") + " REMOVE " + strings.Join(remove, ", ")),
		ConditionExpression: aws.String(condition), ExpressionAttributeNames: names,
		ExpressionAttributeValues: encodedValues,
	}, nil
}

func fanoutToken(
	work relay.Work,
	deliveries []notifications.Delivery,
	relayTime time.Time,
	nextCursor string,
) string {
	canonical := strings.Join([]string{
		work.PK, work.SK, strconv.FormatInt(work.LeaseEpoch, 10),
		strconv.FormatInt(work.Revision, 10), work.Cursor, nextCursor,
		relayTime.UTC().Format(fixedUTCLayout),
	}, "\x00")
	for _, delivery := range deliveries {
		canonical += "\x00" + delivery.DeliveryID
	}
	digest := sha256.Sum256([]byte(canonical))
	return "nrel-" + hex.EncodeToString(digest[:])[:31]
}
