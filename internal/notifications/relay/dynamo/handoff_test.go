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

var handoffTime = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

type tableClient struct {
	fakeClient
	items   map[[2]string]map[string]any
	reads   []string
	failing string
}

func (client *tableClient) GetItem(
	_ context.Context, input *awssdk.GetItemInput, _ ...func(*awssdk.Options),
) (*awssdk.GetItemOutput, error) {
	pk := input.Key["PK"].(*types.AttributeValueMemberS).Value
	sk := input.Key["SK"].(*types.AttributeValueMemberS).Value
	client.reads = append(client.reads, sk)
	if input.ConsistentRead == nil || !*input.ConsistentRead {
		return nil, errors.New("eventually consistent read")
	}
	if sk == client.failing {
		return nil, errors.New("throttled")
	}
	item, found := client.items[[2]string{pk, sk}]
	if !found {
		return &awssdk.GetItemOutput{}, nil
	}
	encoded := make(map[string]types.AttributeValue, len(item))
	for name, value := range item {
		attribute, err := marshalValue(value)
		if err != nil {
			return nil, err
		}
		encoded[name] = attribute
	}
	return &awssdk.GetItemOutput{Item: encoded}, nil
}

func (client *tableClient) put(item map[string]any) {
	client.items[[2]string{item["PK"].(string), item["SK"].(string)}] = item
}

func alertEvent() map[string]any {
	return map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "entity_type": "alert_event",
		"tenant_id": "tnt_1", "event_id": "event_1", "rule_id": "rule_1", "rule_name": "Oxigênio baixo",
		"severity": "critical", "status": "open", "asset_id": "ast_1", "metric_key": "water.dissolved_oxygen",
		"operator": "<", "threshold": 4.5, "last_evaluation_value": 9.9,
	}
}

func handoffFixture(t *testing.T, kind notifications.NotificationKind) (*tableClient, relay.Work) {
	t.Helper()
	work := deliveryWork(t, handoffTime)
	work.IntentCreatedAt = handoffTime
	value := 4.2
	work.Evaluation = relay.EvaluationSnapshot{
		WindowStart: handoffTime.Add(-5 * time.Minute), WindowEnd: handoffTime, EvaluatedAt: handoffTime, Value: &value,
	}
	client := &tableClient{items: map[[2]string]map[string]any{}}
	client.put(alertEvent())
	client.put(member(handoffTime, "sub_1"))
	if kind == notifications.NotificationKindRecovery {
		opening := openingItem(t, "sub_1", notifications.DeliveryStateAccepted)
		client.put(opening)
		recoveryID, err := notifications.NewDeliveryID("event_1", kind, "sub_1")
		if err != nil {
			t.Fatal(err)
		}
		work.NotificationKind, work.DeliveryID, work.ItemID = kind, recoveryID, recoveryID
		work.Delivery.DependsOnOutboxID = "opening_outbox"
		work.Delivery.DependsOnDeliveryID = opening["delivery_id"].(string)
	}
	return client, work
}

func plan(client *tableClient, work relay.Work) (relay.HandoffPlan, error) {
	store := Store{Table: "domain", Client: client, Links: notifications.WebLinks{BaseURL: "https://limnopulse.com"}}
	return store.PlanHandoff(context.Background(), work, handoffTime)
}

func TestPlanHandoffUsesTheDeliverySnapshotAndReadsTheMembershipLast(t *testing.T) {
	client, work := handoffFixture(t, notifications.NotificationKindOpening)
	got, err := plan(client, work)
	if err != nil {
		t.Fatal(err)
	}
	handoff := got.Handoff
	if handoff.DeliveryID != work.DeliveryID || handoff.ObservedValue != "4,2 mg/L" || handoff.Condition != "< 4,5 mg/L" ||
		handoff.Severity != notifications.SeverityCritical || !handoff.WindowEnd.Equal(handoffTime) ||
		handoff.URL != "https://limnopulse.com/tenants/tnt_1/alert-events/event_1" {
		t.Fatalf("handoff = %+v", handoff)
	}
	if client.reads[len(client.reads)-1] != "MEMBER#sub_1" {
		t.Fatalf("reads = %v", client.reads)
	}
}

func TestPlanHandoffCancelsForAnyoneWhoLeftTheTenant(t *testing.T) {
	for name, change := range map[string]func(*tableClient){
		"inactive": func(client *tableClient) {
			gone := member(handoffTime, "sub_1")
			gone["status"] = "removed"
			client.put(gone)
		},
		"missing": func(client *tableClient) { delete(client.items, [2]string{"TENANT#tnt_1", "MEMBER#sub_1"}) },
	} {
		client, work := handoffFixture(t, notifications.NotificationKindOpening)
		change(client)
		if got, err := plan(client, work); err != nil || got.CancellationCause != notifications.ReasonMembershipInactive ||
			got.Handoff != (notifications.Handoff{}) {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
}

func TestAnOldIntentIsSilencedOnlyWhenItsIncidentIsAlreadyResolved(t *testing.T) {
	grace := notifications.ResolvedAlertGrace
	for name, scenario := range map[string]struct {
		status    string
		age       time.Duration
		attempts  int
		kind      notifications.NotificationKind
		cancelled bool
	}{
		"resolved at the limit":         {"resolved", grace, 0, notifications.NotificationKindOpening, false},
		"resolved past the limit":       {"resolved", grace + time.Nanosecond, 0, notifications.NotificationKindOpening, true},
		"open for days":                 {"open", 72 * time.Hour, 0, notifications.NotificationKindOpening, false},
		"acknowledged for days":         {"acknowledged", 72 * time.Hour, 0, notifications.NotificationKindOpening, false},
		"resolved after the first call": {"resolved", 2 * grace, 1, notifications.NotificationKindOpening, false},
		"recovery of an old incident":   {"resolved", 72 * time.Hour, 0, notifications.NotificationKindRecovery, false},
	} {
		t.Run(name, func(t *testing.T) {
			client, work := handoffFixture(t, scenario.kind)
			event := alertEvent()
			event["status"] = scenario.status
			client.put(event)
			work.IntentCreatedAt = handoffTime.Add(-scenario.age)
			work.Delivery.Attempts = scenario.attempts
			got, err := plan(client, work)
			if err != nil || (got.CancellationCause == notifications.ReasonIncidentResolved) != scenario.cancelled ||
				(got.Handoff.DeliveryID != "") == scenario.cancelled {
				t.Fatalf("plan = %+v, %v", got, err)
			}
		})
	}
}

func TestARecoveryFollowsTheStateOfItsOpening(t *testing.T) {
	for _, state := range notifications.DeliveryStates() {
		client, work := handoffFixture(t, notifications.NotificationKindRecovery)
		client.put(openingItem(t, "sub_1", state))
		got, err := plan(client, work)
		if err != nil {
			t.Fatalf("%s: %v", state, err)
		}
		waits := state == notifications.DeliveryStatePending
		sends := state == notifications.DeliveryStateAccepted || state == notifications.DeliveryStateConfirmed
		if got.WaitForOpening != waits || (got.Handoff.DeliveryID != "") != sends ||
			(got.CancellationCause == notifications.ReasonOpeningNotAccepted) != (!waits && !sends) {
			t.Errorf("%s opening: %+v", state, got)
		}
	}
}

func TestPlanHandoffSeparatesInvalidSourcesFromUnavailableOnes(t *testing.T) {
	for name, scenario := range map[string]struct {
		change  func(*tableClient, *relay.Work)
		invalid bool
	}{
		"missing event": {func(client *tableClient, _ *relay.Work) {
			delete(client.items, [2]string{"TENANT#tnt_1", "ALERT_EVENT#event_1"})
		}, true},
		"other rule": {func(client *tableClient, _ *relay.Work) {
			client.items[[2]string{"TENANT#tnt_1", "ALERT_EVENT#event_1"}]["rule_id"] = "rule_2"
		}, true},
		"unknown metric": {func(client *tableClient, _ *relay.Work) {
			client.items[[2]string{"TENANT#tnt_1", "ALERT_EVENT#event_1"}]["metric_key"] = "x"
		}, true},
		"other identity": {func(_ *tableClient, work *relay.Work) { work.DeliveryID = "del_other" }, true},
		"foreign member": {func(client *tableClient, _ *relay.Work) {
			client.items[[2]string{"TENANT#tnt_1", "MEMBER#sub_1"}]["tenant_id"] = "tnt_2"
		}, true},
		"missing opening": {func(client *tableClient, work *relay.Work) {
			work.NotificationKind = notifications.NotificationKindRecovery
			work.Delivery.DependsOnOutboxID, work.Delivery.DependsOnDeliveryID = "opening_outbox", "del_missing"
		}, true},
		"event unavailable":  {func(client *tableClient, _ *relay.Work) { client.failing = "ALERT_EVENT#event_1" }, false},
		"member unavailable": {func(client *tableClient, _ *relay.Work) { client.failing = "MEMBER#sub_1" }, false},
	} {
		client, work := handoffFixture(t, notifications.NotificationKindOpening)
		scenario.change(client, &work)
		if got, err := plan(client, work); err == nil || errors.Is(err, relay.ErrInvalidSource) != scenario.invalid {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
}
