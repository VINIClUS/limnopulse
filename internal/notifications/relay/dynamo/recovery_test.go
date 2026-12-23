package dynamo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func recoveryWork(t *testing.T, relayTime time.Time) relay.Work {
	t.Helper()
	work := openingWork(t, relayTime)
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDependency, "tnt_1", "recovery_outbox", work.AvailableAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	work.SK = "NOTIFICATION_OUTBOX#recovery_outbox"
	work.RelayPK, work.RelaySK, work.Kind = index.PartitionKey, index.SortKey, notifications.WorkKindDependency
	work.ItemID, work.OutboxID, work.DependsOnOutboxID = "recovery_outbox", "recovery_outbox", "opening_outbox"
	work.NotificationKind = notifications.NotificationKindRecovery
	return work
}

func openingItem(t *testing.T, recipientID string, state notifications.DeliveryState) map[string]any {
	t.Helper()
	deliveryID, err := notifications.NewDeliveryID("event_1", notifications.NotificationKindOpening, recipientID)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{
		"PK": "NOTIFICATION_OUTBOX#opening_outbox", "SK": "DELIVERY#" + deliveryID,
		"entity_type": "notification_delivery", "tenant_id": "tnt_1", "outbox_id": "opening_outbox",
		"delivery_id": deliveryID, "event_id": "event_1", "rule_id": "rule_1", "kind": "opening",
		"recipient_id": recipientID, "state": string(state), "delivery_revision": int64(1),
	}
}

func openingOutbox(status string) map[string]any {
	return map[string]any{
		"PK": "TENANT#tnt_1", "SK": "NOTIFICATION_OUTBOX#opening_outbox", "entity_type": "notification_outbox",
		"tenant_id": "tnt_1", "outbox_id": "opening_outbox", "event_id": "event_1", "kind": "opening",
		"expansion_status": status,
	}
}

func TestExpandDependencyMirrorsEveryOpeningDeliveryAsPending(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	states := notifications.DeliveryStates()
	openings := make([]map[string]types.AttributeValue, len(states))
	for index, state := range states {
		openings[index] = marshalMap(t, openingItem(t, "sub_"+string(state), state))
	}
	client := &fakeClient{
		getOutputs:   []*awssdk.GetItemOutput{{Item: marshalMap(t, openingOutbox("expanded"))}},
		queryOutputs: []*awssdk.QueryOutput{{Items: openings}},
	}

	result, err := Store{Table: "domain", Client: client}.ExpandDependency(
		context.Background(), recoveryWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)

	if err != nil || result.DeliveriesCreated != len(states) || result.RecipientsExamined != len(states) {
		t.Fatalf("result = %+v, %v", result, err)
	}
	items := client.transactInputs[0].TransactItems
	if len(items) != len(states)+1 {
		t.Fatalf("%d writes", len(items))
	}
	for index, state := range states {
		recipient := "sub_" + string(state)
		values := updateValues(t, items[index].Update)
		openingID := openingItem(t, recipient, state)["delivery_id"]
		if values[":state"] != "pending" || values[":kind"] != "recovery" || values[":recipient_id"] != recipient ||
			values[":depends_on_outbox_id"] != "opening_outbox" || values[":depends_on_delivery_id"] != openingID {
			t.Fatalf("recovery for a %s opening = %#v", state, values)
		}
	}
}

func TestExpandDependencyWaitsForTheOpeningFanout(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	scheduled := openingOutbox("pending")
	scheduled["available_at"] = relayTime.Add(5 * time.Minute).Format(fixedUTCLayout)
	for name, scenario := range map[string]struct {
		outbox map[string]any
		want   time.Time
	}{
		"due now":   {openingOutbox("pending"), relayTime.Add(time.Minute)},
		"scheduled": {scheduled, relayTime.Add(5 * time.Minute)},
	} {
		client := &fakeClient{getOutputs: []*awssdk.GetItemOutput{{Item: marshalMap(t, scenario.outbox)}}}
		_, err := Store{Table: "domain", Client: client}.ExpandDependency(
			context.Background(), recoveryWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
		)
		if at, expected := relay.RetryAt(err); !expected || !at.Equal(scenario.want) || len(client.transactInputs) != 0 {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestARecoveryWithoutAnOpeningOutboxClosesWithoutDeliveries(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	client := &fakeClient{}
	result, err := Store{Table: "domain", Client: client}.ExpandDependency(
		context.Background(), recoveryWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)
	if err != nil || result != (relay.WorkResult{}) || len(client.queryInputs) != 0 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	items := client.transactInputs[0].TransactItems
	if len(items) != 1 || updateValues(t, items[0].Update)[":expanded"] != "expanded" {
		t.Fatalf("writes = %+v", items)
	}
}

func TestAMalformedOpeningDeliveryDoesNotSilenceTheOtherRecoveries(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	for field, value := range map[string]any{"event_id": "event_2", "state": "succeeded"} {
		broken := openingItem(t, "sub_1", notifications.DeliveryStateAccepted)
		broken[field] = value
		client := &fakeClient{
			getOutputs: []*awssdk.GetItemOutput{{Item: marshalMap(t, openingOutbox("expanded"))}},
			queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{
				marshalMap(t, broken), marshalMap(t, openingItem(t, "sub_2", notifications.DeliveryStateAccepted)),
			}}},
		}
		result, err := Store{Table: "domain", Client: client}.ExpandDependency(
			context.Background(), recoveryWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
		)
		if err != nil || result != (relay.WorkResult{DeliveriesCreated: 1, RecipientsExamined: 2, RecipientsMalformed: 1}) {
			t.Errorf("%s: result = %+v, %v", field, result, err)
		}
	}
}

func TestExpandDependencyRejectsForeignOpenings(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	foreignOutbox := openingOutbox("expanded")
	foreignOutbox["event_id"] = "event_2"
	client := &fakeClient{getOutputs: []*awssdk.GetItemOutput{{Item: marshalMap(t, foreignOutbox)}}}
	_, err := Store{Table: "domain", Client: client}.ExpandDependency(
		context.Background(), recoveryWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)
	var wait *relay.RetryAtError
	if err == nil || errors.As(err, &wait) || len(client.transactInputs) != 0 {
		t.Fatalf("error = %v", err)
	}
}
