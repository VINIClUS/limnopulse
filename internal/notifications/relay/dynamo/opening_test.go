package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestExpandIntentCreatesRenderedPendingDeliveryAndCompletesPageAtomically(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, relayTime)
	membership := marshalMap(t, map[string]any{
		"PK": "TENANT#tnt_1", "SK": "MEMBER#sub_1", "entity_type": "tenant_member",
		"tenant_id": "tnt_1", "cognito_sub": "sub_1", "role": "owner", "status": "active",
		"version": int64(7), "created_at": relayTime.Add(-time.Hour).Format(time.RFC3339Nano),
	})
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{membership}}},
		getOutputs: []*awssdk.GetItemOutput{
			{Item: marshalMap(t, openingEvent(relayTime))},
			{Item: marshalMap(t, map[string]any{
				"PK": "TENANT#tnt_1", "SK": "NOTIFICATION_PREFERENCE#USER#sub_1",
				"entity_type": "notification_preference", "tenant_id": "tnt_1", "cognito_sub": "sub_1",
				"version": int64(3), "email_enabled": true, "email_address": "owner@example.com",
				"email_verified": true, "minimum_severity": "warning",
			})},
			{},
		},
	}
	store := Store{Table: "domain", Client: client}

	result, err := store.ExpandIntent(context.Background(), work, relay.ExpandRequest{
		RelayTime: relayTime, PageSize: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.DeliveriesCreated != 1 || result.DeliveriesCancelled != 0 ||
		result.RecipientsExamined != 1 || result.RecipientsFiltered != 0 {
		t.Fatalf("result = %#v", result)
	}
	if len(client.queryInputs) != 1 {
		t.Fatalf("membership Query calls = %d", len(client.queryInputs))
	}
	if len(client.getInputs) != 3 {
		t.Fatalf("GetItem calls = %d", len(client.getInputs))
	}
	wantDeliverabilityKey, err := notifications.DeliverabilityStorageKey("owner@example.com")
	if err != nil {
		t.Fatal(err)
	}
	var deliverabilityKey map[string]string
	if err := attributevalue.UnmarshalMap(client.getInputs[2].Key, &deliverabilityKey); err != nil {
		t.Fatal(err)
	}
	if deliverabilityKey["PK"] != wantDeliverabilityKey.PartitionKey ||
		deliverabilityKey["SK"] != wantDeliverabilityKey.SortKey {
		t.Fatalf("deliverability key = %#v, want %#v", deliverabilityKey, wantDeliverabilityKey)
	}
	query := client.queryInputs[0]
	if query.IndexName != nil || !aws.ToBool(query.ConsistentRead) || aws.ToInt32(query.Limit) != 20 ||
		aws.ToString(query.KeyConditionExpression) != "#pk = :pk AND begins_with(#sk, :member_prefix)" {
		t.Fatalf("membership query = %#v", query)
	}
	var queryValues map[string]string
	if err := attributevalue.UnmarshalMap(query.ExpressionAttributeValues, &queryValues); err != nil {
		t.Fatal(err)
	}
	if queryValues[":pk"] != "TENANT#tnt_1" || queryValues[":member_prefix"] != "MEMBER#" {
		t.Fatalf("membership query values = %#v", queryValues)
	}
	if len(client.transactInputs) != 1 {
		t.Fatalf("TransactWriteItems calls = %d", len(client.transactInputs))
	}
	transaction := client.transactInputs[0]
	if transaction.ClientRequestToken == nil || len(aws.ToString(transaction.ClientRequestToken)) > 36 {
		t.Fatalf("client request token = %#v", transaction.ClientRequestToken)
	}
	if len(transaction.TransactItems) != 2 || transaction.TransactItems[0].Update == nil ||
		transaction.TransactItems[1].Update == nil {
		t.Fatalf("transaction shape = %#v", transaction.TransactItems)
	}
	deliveryUpdate := transaction.TransactItems[0].Update
	var deliveryKey map[string]string
	if err := attributevalue.UnmarshalMap(deliveryUpdate.Key, &deliveryKey); err != nil {
		t.Fatal(err)
	}
	deliveryID, err := notifications.NewDeliveryID(
		"event_1", notifications.NotificationKindOpening, notifications.ChannelEmail, "sub_1",
	)
	if err != nil {
		t.Fatal(err)
	}
	if deliveryKey["PK"] != "NOTIFICATION_OUTBOX#outbox_1" || deliveryKey["SK"] != "DELIVERY#"+deliveryID {
		t.Fatalf("delivery key = %#v", deliveryKey)
	}
	if !strings.Contains(aws.ToString(deliveryUpdate.UpdateExpression), "if_not_exists") {
		t.Fatalf("delivery replay is not non-regressive: %s", aws.ToString(deliveryUpdate.UpdateExpression))
	}
	deliveryCondition := aws.ToString(deliveryUpdate.ConditionExpression)
	for _, fragment := range []string{
		"#state = :state", "#delivery_revision = :revision", "#normalized_email = :email",
		"#membership_snapshot = :membership", "#content = :content",
	} {
		if !strings.Contains(deliveryCondition, fragment) {
			t.Fatalf("delivery replay condition missing %q: %s", fragment, deliveryCondition)
		}
	}
	var deliveryValues map[string]any
	if err := attributevalue.UnmarshalMap(deliveryUpdate.ExpressionAttributeValues, &deliveryValues); err != nil {
		t.Fatal(err)
	}
	if deliveryValues[":state"] != "pending" || deliveryValues[":email"] != "owner@example.com" ||
		deliveryValues[":relay_work_kind"] != string(notifications.WorkKindDelivery) ||
		deliveryValues[":relay_pk"] == "" || deliveryValues[":relay_sk"] == "" {
		t.Fatalf("delivery values = %#v", deliveryValues)
	}
	content, ok := deliveryValues[":content"].(map[string]any)
	if !ok || content["subject"] == "" || content["text"] == "" || content["html"] == "" ||
		content["locale"] != "pt-BR" {
		t.Fatalf("rendered content = %#v", deliveryValues[":content"])
	}
	outboxUpdate := transaction.TransactItems[1].Update
	if !strings.Contains(aws.ToString(outboxUpdate.ConditionExpression), "#lease_epoch = :lease_epoch") ||
		!strings.Contains(aws.ToString(outboxUpdate.ConditionExpression), "#revision = :revision") ||
		!strings.Contains(aws.ToString(outboxUpdate.ConditionExpression), "#relay_work_kind = :relay_work_kind") ||
		!strings.Contains(aws.ToString(outboxUpdate.ConditionExpression), "attribute_not_exists(#cursor)") {
		t.Fatalf("outbox condition = %s", aws.ToString(outboxUpdate.ConditionExpression))
	}
	updateExpression := aws.ToString(outboxUpdate.UpdateExpression)
	for _, fragment := range []string{"#status = :expanded", "#expanded_at = :relay_time", "#relay_work_kind = :relay_work_kind", "REMOVE", "#relay_pk", "#lease_owner"} {
		if !strings.Contains(updateExpression, fragment) {
			t.Fatalf("outbox update missing %q: %s", fragment, updateExpression)
		}
	}
	var outboxValues map[string]any
	if err := attributevalue.UnmarshalMap(outboxUpdate.ExpressionAttributeValues, &outboxValues); err != nil {
		t.Fatal(err)
	}
	if outboxValues[":relay_work_kind"] != string(notifications.WorkKindIntent) {
		t.Fatalf("outbox values = %#v", outboxValues)
	}
}

func TestFanoutTokenChangesWhenTelegramContentChanges(t *testing.T) {
	now := time.Date(2026, 8, 13, 18, 0, 0, 0, time.UTC)
	deliveryID, err := notifications.NewDeliveryID(
		"event_1", notifications.NotificationKindOpening, notifications.ChannelTelegram, "sub_1",
	)
	if err != nil {
		t.Fatal(err)
	}
	newDelivery := func(body string) notifications.Delivery {
		content, contentErr := notifications.NewTelegramRenderedContent(
			notifications.TemplateTelegramAlertOpeningV1, notifications.LocalePTBR, body,
		)
		if contentErr != nil {
			t.Fatal(contentErr)
		}
		delivery, deliveryErr := notifications.NewPendingDelivery(notifications.DeliveryParams{
			TenantID: "tnt_1", OutboxID: "outbox_1", DeliveryID: deliveryID,
			EventID: "event_1", RuleID: "rule_1", Kind: notifications.NotificationKindOpening,
			Channel: notifications.ChannelTelegram, RecipientID: "sub_1",
			DestinationID: "destination_1", TelegramChatID: 123,
			MembershipSnapshot: notifications.MembershipSnapshot{Role: "member", Status: "active", Version: 1},
			TelegramContent:    content, CreatedAt: now, UpdatedAt: now,
		})
		if deliveryErr != nil {
			t.Fatal(deliveryErr)
		}
		return delivery
	}
	work := relay.Work{Candidate: relay.Candidate{PK: "TENANT#tnt_1", SK: "NOTIFICATION_OUTBOX#outbox_1"}, LeaseEpoch: 1, Revision: 1}

	first := fanoutToken(work, []notifications.Delivery{newDelivery("first content")}, "")
	second := fanoutToken(work, []notifications.Delivery{newDelivery("second content")}, "")

	if first == second {
		t.Fatalf("Telegram fanout token did not change: %q", first)
	}
}

func TestExpandTelegramIntentUsesVerifiedActiveDestinationAndPlainSnapshot(t *testing.T) {
	relayTime := time.Date(2026, 8, 13, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, relayTime)
	work.Channel = notifications.ChannelTelegram
	work.RelaySchemaVersion = notifications.TelegramRelaySchemaVersion
	destinationID := notificationsHashChatForTest("123")
	preference := map[string]any{
		"PK": "TENANT#tnt_1", "SK": "NOTIFICATION_PREFERENCE#USER#sub_1",
		"entity_type": "notification_preference", "tenant_id": "tnt_1", "cognito_sub": "sub_1",
		"version": int64(1), "email_enabled": false, "telegram_enabled": true,
		"minimum_severity": "warning",
	}
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{
			activeMember(t, relayTime, "sub_1"),
		}}},
		getOutputs: []*awssdk.GetItemOutput{
			{Item: marshalMap(t, openingEvent(relayTime))},
			{Item: marshalMap(t, preference)},
			{Item: marshalMap(t, map[string]any{
				"entity_type": "telegram_binding", "tenant_id": "tnt_1", "recipient_id": "sub_1",
				"destination_id": destinationID, "status": "verified", "version": int64(1),
			})},
			{Item: marshalMap(t, map[string]any{
				"entity_type": "telegram_destination", "destination_id": destinationID,
				"recipient_id": "sub_1", "chat_id": int64(123), "status": "active", "version": int64(1),
			})},
		},
	}
	store := Store{
		Table: "domain", Client: client, WebURL: "http://localhost:3000",
		AllowInsecureWebURL: true,
	}
	result, err := store.ExpandIntent(context.Background(), work, relay.ExpandRequest{
		RelayTime: relayTime, PageSize: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.DeliveriesCreated != 1 || result.RecipientsFiltered != 0 {
		t.Fatalf("result = %#v", result)
	}
	update := client.transactInputs[0].TransactItems[0].Update
	var values map[string]any
	if err := attributevalue.UnmarshalMap(update.ExpressionAttributeValues, &values); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(values[":relay_schema"]) != "2" || values[":destination_id"] != destinationID ||
		fmt.Sprint(values[":telegram_chat_id"]) != "123" {
		t.Fatalf("Telegram delivery values = %#v", values)
	}
	content, ok := values[":content"].(map[string]any)
	if !ok || content["body_text"] == "" || content["locale"] != "pt-BR" ||
		content["subject"] != nil || content["html"] != nil {
		t.Fatalf("Telegram snapshot = %#v", content)
	}
	condition := aws.ToString(update.ConditionExpression)
	if strings.Contains(condition, "#normalized_email") ||
		!strings.Contains(condition, "#destination_id = :destination_id") {
		t.Fatalf("Telegram replay fence = %s", condition)
	}
}

func notificationsHashChatForTest(value string) string {
	hash := sha256.Sum256([]byte(value))
	return hex.EncodeToString(hash[:])
}

func TestAddressSuppressedReadsLegacyCasedKeyDuringRollout(t *testing.T) {
	client := &fakeClient{getOutputs: []*awssdk.GetItemOutput{
		{}, {Item: marshalMap(t, map[string]any{"deliverability": "suppressed"})},
	}}

	suppressed, err := (Store{Table: "domain", Client: client}).addressSuppressed(
		context.Background(), "Owner@Example.COM",
	)

	if err != nil || !suppressed {
		t.Fatalf("suppressed=%t err=%v", suppressed, err)
	}
	if len(client.getInputs) != 2 {
		t.Fatalf("deliverability reads = %d, want 2", len(client.getInputs))
	}
}

func TestExpandIntentFiltersBelowMinimumSeverityWithoutDelivery(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, relayTime)
	event := openingEvent(relayTime)
	event["severity"] = "warning"
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{activeMember(t, relayTime, "sub_1")}}},
		getOutputs: []*awssdk.GetItemOutput{
			{Item: marshalMap(t, event)},
			{Item: preferenceItem(t, "sub_1", "critical", "owner@example.com")},
		},
	}

	result, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), work, relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.RecipientsFiltered != 1 || result.FilteredBySeverity != 1 ||
		result.DeliveriesCreated != 0 || result.DeliveriesCancelled != 0 {
		t.Fatalf("result = %#v", result)
	}
	if len(client.getInputs) != 2 {
		t.Fatalf("GetItem calls = %d, deliverability should not be read", len(client.getInputs))
	}
	if len(client.transactInputs) != 1 || len(client.transactInputs[0].TransactItems) != 1 {
		t.Fatalf("filtered page transaction = %#v", client.transactInputs)
	}
}

func TestExpandIntentCreatesTerminalSuppressedDeliveryWithoutContentOrRelayIndex(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, relayTime)
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{activeMember(t, relayTime, "sub_1")}}},
		getOutputs: []*awssdk.GetItemOutput{
			{Item: marshalMap(t, openingEvent(relayTime))},
			{Item: preferenceItem(t, "sub_1", "warning", "owner@example.com")},
			{Item: marshalMap(t, map[string]any{"deliverability": "suppressed", "suppression_reason": "bounce"})},
		},
	}

	result, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), work, relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.DeliveriesCreated != 0 || result.DeliveriesCancelled != 1 || result.RecipientsFiltered != 0 {
		t.Fatalf("result = %#v", result)
	}
	update := client.transactInputs[0].TransactItems[0].Update
	var values map[string]any
	if err := attributevalue.UnmarshalMap(update.ExpressionAttributeValues, &values); err != nil {
		t.Fatal(err)
	}
	if values[":state"] != "cancelled" || values[":cancellation_reason"] != "email_suppressed" {
		t.Fatalf("cancelled delivery values = %#v", values)
	}
	condition := aws.ToString(update.ConditionExpression)
	for _, fragment := range []string{
		"#state = :state", "#delivery_revision = :revision",
		"#cancellation_reason = :cancellation_reason",
	} {
		if !strings.Contains(condition, fragment) {
			t.Fatalf("cancelled replay condition missing %q: %s", fragment, condition)
		}
	}
	for _, forbidden := range []string{":content", ":relay_pk", ":relay_sk", ":available_at"} {
		if _, exists := values[forbidden]; exists {
			t.Fatalf("suppressed delivery contains %s: %#v", forbidden, values)
		}
	}
}

func TestExpandIntentRejectsMalformedDeliverabilityRecordInsteadOfFailingOpen(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{activeMember(t, relayTime, "sub_1")}}},
		getOutputs: []*awssdk.GetItemOutput{
			{Item: marshalMap(t, openingEvent(relayTime))},
			{Item: preferenceItem(t, "sub_1", "warning", "owner@example.com")},
			{Item: marshalMap(t, map[string]any{"suppression_reason": "bounce"})},
		},
	}

	_, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), openingWork(t, relayTime),
		relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)
	if err == nil || !strings.Contains(err.Error(), "email deliverability is invalid") {
		t.Fatalf("error = %v", err)
	}
	if len(client.transactInputs) != 0 {
		t.Fatalf("malformed deliverability failed open: %#v", client.transactInputs)
	}
}

func TestTemplateDataTakesLabelAndUnitFromTheMetricCatalog(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	for _, test := range []struct {
		metricKey, label, unit string
	}{
		{"water.temperature", "Temperatura da água", "°C"},
		{"water.dissolved_oxygen", "Oxigênio dissolvido", "mg/L"},
		{"device.rssi", "Intensidade do sinal (RSSI)", "dBm"},
	} {
		event := openingEvent(relayTime)
		event["metric_key"] = test.metricKey
		var snapshot eventSnapshot
		if err := attributevalue.UnmarshalMap(marshalMap(t, event), &snapshot); err != nil {
			t.Fatal(err)
		}
		data, err := snapshot.templateData()
		if err != nil {
			t.Fatalf("%s: %v", test.metricKey, err)
		}
		if data.AssetID != "ast_1" || data.ComponentID != "cmp_1" || data.MetricKey != test.metricKey ||
			data.MetricLabel != test.label || data.Unit != test.unit {
			t.Fatalf("%s: data = %#v", test.metricKey, data)
		}
	}
}

func TestTemplateDataReadsANullComponentAsAssetWide(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	event := openingEvent(relayTime)
	event["component_id"] = nil
	var snapshot eventSnapshot
	if err := attributevalue.UnmarshalMap(marshalMap(t, event), &snapshot); err != nil {
		t.Fatal(err)
	}
	data, err := snapshot.templateData()
	if err != nil || data.ComponentID != "" || data.AssetID != "ast_1" {
		t.Fatalf("data = %#v, %v", data, err)
	}
}

func TestExpandIntentRejectsEventsOutsideTheMetricCatalog(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	for _, metricKey := range []string{"ph", "water.chlorophyll", ""} {
		event := openingEvent(relayTime)
		event["metric_key"] = metricKey
		client := &fakeClient{getOutputs: []*awssdk.GetItemOutput{{Item: marshalMap(t, event)}}}
		_, err := (Store{Table: "domain", Client: client}).ExpandIntent(
			context.Background(), openingWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
		)
		if err == nil || len(client.transactInputs) != 0 {
			t.Fatalf("metric_key %q: err = %v, transactions = %d", metricKey, err, len(client.transactInputs))
		}
	}
}

func TestLegacyOpeningSnapshotDoesNotMixLaterEvaluationWithOriginalWindow(t *testing.T) {
	windowEnd := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	later := windowEnd.Add(3 * time.Minute)
	value := 8.1
	data, err := (eventSnapshot{
		TenantID: "tnt_1", EventID: "event_1", RuleID: "rule_1", RuleName: "Oxigênio baixo",
		Severity: "critical", AssetID: "ast_1", ComponentID: "cmp_1", MetricKey: "water.dissolved_oxygen",
		Operator: "<", Threshold: 4.5,
		WindowStart: windowEnd.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		WindowEnd:   windowEnd.Format(time.RFC3339Nano), LastEvaluatedAt: later.Format(time.RFC3339Nano),
		LastEvaluationValue: &value,
	}).templateData()
	if err != nil {
		t.Fatal(err)
	}
	if data.ObservedValue != nil || !data.WindowStart.Equal(windowEnd.Add(-5*time.Minute)) ||
		!data.WindowEnd.Equal(windowEnd) || !data.EvaluatedAt.Equal(windowEnd) {
		t.Fatalf("legacy delayed opening data = %#v", data)
	}
}

func TestLegacyRuleNameControlsAreNormalizedBeforeRendering(t *testing.T) {
	now := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	data, err := (eventSnapshot{
		TenantID: "tnt_1", EventID: "event_1", RuleID: "rule_1",
		RuleName: "Oxigênio\r\nBcc: victim@example.test", Severity: "critical",
		AssetID: "ast_1", ComponentID: "cmp_1", MetricKey: "water.dissolved_oxygen", Operator: "<", Threshold: 4.5,
		WindowStart: now.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		WindowEnd:   now.Format(time.RFC3339Nano), LastEvaluatedAt: now.Format(time.RFC3339Nano),
	}).templateData()
	if err != nil {
		t.Fatal(err)
	}
	renderer, err := notifications.NewTemplateRenderer()
	if err != nil {
		t.Fatal(err)
	}
	content, err := renderer.Render(notifications.TemplateAlertOpeningV1, notifications.LocalePTBR, data)
	if err != nil {
		t.Fatalf("legacy relay render must converge, got %v", err)
	}
	if strings.ContainsAny(data.RuleName, "\r\n\t") || strings.ContainsAny(content.Subject(), "\r\n") ||
		data.RuleName != "Oxigênio Bcc: victim@example.test" {
		t.Fatalf("legacy rule name was not normalized: data=%q subject=%q", data.RuleName, content.Subject())
	}
}

func TestOutboxEvaluationSnapshotWinsOverLaterMutableEventMetadata(t *testing.T) {
	openingEnd := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	laterValue := 8.1
	openingValue := 4.2
	event := eventSnapshot{
		TenantID: "tnt_1", EventID: "event_1", RuleID: "rule_1", RuleName: "Oxigênio baixo",
		Severity: "critical", AssetID: "ast_1", ComponentID: "cmp_1", MetricKey: "water.dissolved_oxygen",
		Operator: "<", Threshold: 4.5,
		WindowStart:         openingEnd.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		WindowEnd:           openingEnd.Format(time.RFC3339Nano),
		LastEvaluatedAt:     openingEnd.Add(4 * time.Minute).Format(time.RFC3339Nano),
		LastEvaluationValue: &laterValue,
	}
	snapshot := relay.EvaluationSnapshot{
		WindowStart: openingEnd.Add(-5 * time.Minute), WindowEnd: openingEnd,
		EvaluatedAt: openingEnd, Value: &openingValue,
	}
	data, err := event.templateDataFor(notifications.NotificationKindOpening, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if data.ObservedValue == nil || *data.ObservedValue != openingValue ||
		!data.WindowStart.Equal(snapshot.WindowStart) || !data.WindowEnd.Equal(snapshot.WindowEnd) ||
		!data.EvaluatedAt.Equal(snapshot.EvaluatedAt) {
		t.Fatalf("delayed opening data = %#v", data)
	}
}

func TestRecoveryEvaluationSnapshotAndLegacyFallbackUseMatchingWindow(t *testing.T) {
	openingEnd := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	recoveryEnd := openingEnd.Add(4 * time.Minute)
	recoveryValue := 8.1
	event := eventSnapshot{
		TenantID: "tnt_1", EventID: "event_1", RuleID: "rule_1", RuleName: "Oxigênio baixo",
		Severity: "critical", AssetID: "ast_1", ComponentID: "cmp_1", MetricKey: "water.dissolved_oxygen",
		Operator: "<", Threshold: 4.5,
		WindowStart: openingEnd.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		WindowEnd:   openingEnd.Format(time.RFC3339Nano), LastEvaluatedAt: recoveryEnd.Format(time.RFC3339Nano),
		LastEvaluationValue: &recoveryValue,
	}

	for name, snapshot := range map[string]relay.EvaluationSnapshot{
		"durable outbox": {
			WindowStart: recoveryEnd.Add(-5 * time.Minute), WindowEnd: recoveryEnd,
			EvaluatedAt: recoveryEnd, Value: &recoveryValue,
		},
		"legacy backfill": {},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := event.templateDataFor(notifications.NotificationKindRecovery, snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if data.ObservedValue == nil || *data.ObservedValue != recoveryValue ||
				!data.WindowStart.Equal(recoveryEnd.Add(-5*time.Minute)) ||
				!data.WindowEnd.Equal(recoveryEnd) || !data.EvaluatedAt.Equal(recoveryEnd) {
				t.Fatalf("recovery data = %#v", data)
			}
		})
	}
}

func TestExpandIntentNextPageRequiresExactCursorAndPreservesSnapshotCounters(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 31, 0, 0, time.UTC)
	startedAt := relayTime.Add(-time.Minute)
	work := openingWork(t, relayTime)
	cursorKey := marshalMap(t, map[string]any{"PK": "TENANT#tnt_1", "SK": "MEMBER#sub_previous"})
	cursor, err := encodeBaseCursor(cursorKey)
	if err != nil {
		t.Fatal(err)
	}
	work.Cursor = cursor
	work.ExpansionStartedAt = startedAt
	work.Revision = 4
	work.RecipientsExamined = 20
	work.DeliveriesCreated = 8
	work.DeliveriesCancelled = 2
	work.RecipientsFiltered = 10
	client := &fakeClient{
		queryOutputs: []*awssdk.QueryOutput{{}},
		getOutputs:   []*awssdk.GetItemOutput{{Item: marshalMap(t, openingEvent(relayTime))}},
	}

	if _, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), work, relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	); err != nil {
		t.Fatal(err)
	}
	if len(client.queryInputs) != 1 || client.queryInputs[0].ExclusiveStartKey == nil {
		t.Fatalf("membership cursor was not used: %#v", client.queryInputs)
	}
	outbox := client.transactInputs[0].TransactItems[0].Update
	condition := aws.ToString(outbox.ConditionExpression)
	if !strings.Contains(condition, "#cursor = :cursor") || strings.Contains(condition, "attribute_not_exists(#cursor)") {
		t.Fatalf("next-page cursor is not exact: %s", condition)
	}
	var values map[string]any
	if err := attributevalue.UnmarshalMap(outbox.ExpressionAttributeValues, &values); err != nil {
		t.Fatal(err)
	}
	if values[":started_at"] != startedAt.Format(fixedUTCLayout) ||
		fmt.Sprint(values[":recipients_examined"]) != "20" ||
		fmt.Sprint(values[":deliveries_created"]) != "8" ||
		fmt.Sprint(values[":deliveries_cancelled"]) != "2" ||
		fmt.Sprint(values[":recipients_filtered"]) != "10" {
		t.Fatalf("persisted fanout counters = %#v", values)
	}
}

func openingWork(t *testing.T, relayTime time.Time) relay.Work {
	t.Helper()
	available := relayTime.Add(-time.Minute)
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindIntent, "tnt_1", "outbox_1", available,
	)
	if err != nil {
		t.Fatal(err)
	}
	return relay.Work{
		Candidate: relay.Candidate{
			PK: "TENANT#tnt_1", SK: "NOTIFICATION_OUTBOX#outbox_1",
			RelayPK: index.PartitionKey, RelaySK: index.SortKey,
			Kind: notifications.WorkKindIntent, AvailableAt: available,
		},
		TenantID: "tnt_1", ItemID: "outbox_1", OutboxID: "outbox_1",
		EventID: "event_1", RuleID: "rule_1", NotificationKind: notifications.NotificationKindOpening,
		Channel: notifications.ChannelEmail, State: "pending", Revision: 0,
		LeaseOwner: "run_1", LeaseEpoch: 1,
	}
}

func openingEvent(relayTime time.Time) map[string]any {
	return map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "entity_type": "alert_event",
		"tenant_id": "tnt_1", "event_id": "event_1", "rule_id": "rule_1",
		"rule_name": "Oxigênio baixo", "severity": "critical", "asset_id": "ast_1",
		"component_id": "cmp_1", "metric_key": "water.dissolved_oxygen", "operator": "<", "threshold": 4.5,
		"window_start":      relayTime.Add(-5 * time.Minute).Format(time.RFC3339Nano),
		"window_end":        relayTime.Format(time.RFC3339Nano),
		"last_evaluated_at": relayTime.Format(time.RFC3339Nano), "last_evaluation_value": 4.2,
	}
}

func activeMember(t *testing.T, relayTime time.Time, recipientID string) map[string]types.AttributeValue {
	t.Helper()
	return marshalMap(t, map[string]any{
		"PK": "TENANT#tnt_1", "SK": "MEMBER#" + recipientID, "entity_type": "tenant_member",
		"tenant_id": "tnt_1", "cognito_sub": recipientID, "role": "owner", "status": "active",
		"version": int64(7), "created_at": relayTime.Add(-time.Hour).Format(time.RFC3339Nano),
	})
}

func preferenceItem(t *testing.T, recipientID, minimumSeverity, address string) map[string]types.AttributeValue {
	t.Helper()
	return marshalMap(t, map[string]any{
		"PK": "TENANT#tnt_1", "SK": "NOTIFICATION_PREFERENCE#USER#" + recipientID,
		"entity_type": "notification_preference", "tenant_id": "tnt_1", "cognito_sub": recipientID,
		"version": int64(3), "email_enabled": true, "email_address": address,
		"email_verified": true, "minimum_severity": minimumSeverity,
	})
}
