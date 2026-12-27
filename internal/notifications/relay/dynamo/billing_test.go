package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type billingRecord struct {
	Name    string         `json:"name"`
	Record  map[string]any `json:"record"`
	Trigger struct {
		Payload struct {
			Date string `json:"date"`
		} `json:"payload"`
	} `json:"trigger"`
}

func billingRecords(t *testing.T) []billingRecord {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "testdata", "billing_notice_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []billingRecord `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Vectors) == 0 {
		t.Fatalf("%d vectors, %v", len(fixture.Vectors), err)
	}
	return fixture.Vectors
}

func parseFixed(t *testing.T, value any) time.Time {
	t.Helper()
	parsed, err := time.Parse(fixedUTCLayout, value.(string))
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func reloadRow(t *testing.T, row map[string]any, kind notifications.WorkKind) (relay.Work, bool, error) {
	t.Helper()
	available := parseFixed(t, row["available_at"])
	client := &tableClient{items: map[[2]string]map[string]any{}}
	client.put(row)
	return Store{Table: "domain", Client: client}.Reload(context.Background(), relay.Candidate{
		PK: row["PK"].(string), SK: row["SK"].(string), RelayPK: row["relay_gsi_pk"].(string),
		RelaySK: row["relay_gsi_sk"].(string), Kind: kind, AvailableAt: available,
	}, available)
}

func billingWork(t *testing.T) (map[string]any, relay.Work) {
	t.Helper()
	row := billingRecords(t)[0].Record
	return row, reloadedIntent(t, row)
}

func reloadedIntent(t *testing.T, row map[string]any) relay.Work {
	t.Helper()
	work, current, err := reloadRow(t, row, notifications.WorkKindIntent)
	if err != nil || !current {
		t.Fatalf("reload = %t, %v", current, err)
	}
	work.LeaseOwner, work.LeaseEpoch = "run_1", 1
	return work
}

func TestReloadReadsEveryBillingRecordOfTheSharedVectors(t *testing.T) {
	for _, vector := range billingRecords(t) {
		work, current, err := reloadRow(t, vector.Record, notifications.WorkKindIntent)
		if err != nil || !current || work.NotificationKind != notifications.NotificationKindBilling ||
			work.EventID != "" || work.RuleID != "" || work.Evaluation != (relay.EvaluationSnapshot{}) ||
			work.OutboxID != vector.Record["outbox_id"] ||
			string(work.Billing.Step) != vector.Record["billing_step"] ||
			!work.Billing.SendUntil.Equal(parseFixed(t, vector.Record["billing_send_until"])) {
			t.Errorf("%s: %+v, %t, %v", vector.Name, work, current, err)
		}
	}
}

func TestReloadReportsAMalformedOrUnknownIntentAndLeavesIt(t *testing.T) {
	for name, change := range map[string]func(map[string]any){
		"unknown kind":      func(row map[string]any) { row["kind"] = "invoice" },
		"alert without one": func(row map[string]any) { row["kind"] = "opening" },
		"no step":           func(row map[string]any) { delete(row, "billing_step") },
		"unknown step":      func(row map[string]any) { row["billing_step"] = "reminder" },
		"other round":       func(row map[string]any) { row["billing_round"] = 7 },
		"broken cause":      func(row map[string]any) { row["billing_caused_at"] = "yesterday" },
		"broken limit":      func(row map[string]any) { row["billing_send_until"] = "2027-01-01T00:00:00Z" },
		"broken cancel":     func(row map[string]any) { row["cancelled_at"] = "true" },
		"an alert event":    func(row map[string]any) { row["event_id"] = "event_1" },
		"a rule":            func(row map[string]any) { row["rule_id"] = "rule_1" },
	} {
		row := maps.Clone(billingRecords(t)[0].Record)
		change(row)
		if work, current, err := reloadRow(t, row, notifications.WorkKindIntent); err == nil || current {
			t.Errorf("%s: accepted %+v", name, work)
		}
	}
}

func TestAnAlertStillNeedsItsEventItsRuleAndItsEvaluation(t *testing.T) {
	at := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, at)
	complete := outboxItem(work)
	if _, current, err := reloadRow(t, complete, notifications.WorkKindIntent); err != nil || !current {
		t.Fatalf("a complete alert = %t, %v", current, err)
	}
	for _, field := range []string{"event_id", "rule_id", "evaluation_window_start", "evaluation_window_end", "evaluated_at"} {
		row := maps.Clone(complete)
		delete(row, field)
		if _, current, err := reloadRow(t, row, notifications.WorkKindIntent); err == nil || current {
			t.Errorf("an alert without %s was accepted", field)
		}
	}
}

func deliveryAttributes(t *testing.T, client *fakeClient) []string {
	t.Helper()
	names := make([]string, 0)
	for _, name := range client.transactInputs[0].TransactItems[0].Update.ExpressionAttributeNames {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func expandOneMember(t *testing.T, work relay.Work, at time.Time) *fakeClient {
	t.Helper()
	client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{
		Items: []map[string]types.AttributeValue{marshalMap(t, member(at, "sub_1"))},
	}}}
	if _, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), work, relay.ExpandRequest{RelayTime: at, PageSize: 20},
	); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestTheAttributesOfADeliveryDependOnItsKind(t *testing.T) {
	at := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	common := []string{
		"attempt_count", "available_at", "created_at", "delivery_id", "delivery_revision", "entity_type",
		"intent_created_at", "kind", "outbox_id", "recipient_id", "relay_gsi_pk", "relay_gsi_sk",
		"relay_schema_version", "relay_work_kind", "state", "tenant_id", "updated_at",
	}
	alert := append(slices.Clone(common),
		"evaluated_at", "evaluation_value", "evaluation_window_end", "evaluation_window_start", "event_id", "rule_id")
	slices.Sort(alert)
	if got := deliveryAttributes(t, expandOneMember(t, openingWork(t, at), at)); !slices.Equal(got, alert) {
		t.Errorf("alert delivery = %v", got)
	}
	_, work := billingWork(t)
	client := expandOneMember(t, work, work.CreatedAt.Add(time.Minute))
	if got := deliveryAttributes(t, client); !slices.Equal(got, common) {
		t.Errorf("billing delivery = %v", got)
	}
	values := updateValues(t, client.transactInputs[0].TransactItems[0].Update)
	wantID, err := notifications.NewDeliveryID(work.OutboxID, notifications.NotificationKindBilling, "sub_1")
	if err != nil || values[":delivery_id"] != wantID || values[":kind"] != "billing" {
		t.Errorf("billing delivery values = %v, %v", values, err)
	}
}

func TestAnAlertDeliveryCarriesTheValuesOfItsWork(t *testing.T) {
	at := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, at)
	work.Evaluation.WindowStart = at.Add(-5 * time.Minute)
	work.Evaluation.WindowEnd = at.Add(-3 * time.Minute)
	work.Evaluation.EvaluatedAt = at.Add(-2 * time.Minute)
	work.CreatedAt = at.Add(-time.Minute)
	client := expandOneMember(t, work, at)
	values := updateValues(t, client.transactInputs[0].TransactItems[0].Update)
	for name, want := range map[string]string{
		"evaluation_window_start": work.Evaluation.WindowStart.Format(fixedUTCLayout),
		"evaluation_window_end":   work.Evaluation.WindowEnd.Format(fixedUTCLayout),
		"evaluated_at":            work.Evaluation.EvaluatedAt.Format(fixedUTCLayout),
		"intent_created_at":       work.CreatedAt.Format(fixedUTCLayout),
		"event_id":                work.EventID,
		"rule_id":                 work.RuleID,
	} {
		if got := values[":"+name]; got != want {
			t.Errorf("%s = %v, want %s", name, got, want)
		}
	}
}

func TestASilencedNoticeClosesWithoutReadingTheMembers(t *testing.T) {
	_, work := billingWork(t)
	cancelled := work
	cancelled.Billing.CancelledAt = work.CreatedAt
	for name, scenario := range map[string]struct {
		work relay.Work
		at   time.Time
	}{
		"cancelled": {cancelled, work.CreatedAt.Add(time.Minute)},
		"expired":   {work, work.Billing.SendUntil},
	} {
		client := &fakeClient{}
		result, err := Store{Table: "domain", Client: client}.ExpandIntent(
			context.Background(), scenario.work, relay.ExpandRequest{RelayTime: scenario.at, PageSize: 20},
		)
		if err != nil || result != (relay.WorkResult{}) || len(client.queryInputs) != 0 ||
			len(client.transactInputs) != 1 || len(client.transactInputs[0].TransactItems) != 1 {
			t.Errorf("%s: %+v, %v, %d queries", name, result, err, len(client.queryInputs))
			continue
		}
		update := *client.transactInputs[0].TransactItems[0].Update.UpdateExpression
		if !strings.Contains(update, "#status = :expanded") {
			t.Errorf("%s: outbox update = %s", name, update)
		}
	}
}

func billingDelivery(t *testing.T) (*tableClient, map[string]any, relay.Work) {
	t.Helper()
	row := billingRecords(t)[0].Record
	client, work := billingDeliveryOf(t, row)
	return client, row, work
}

func billingDeliveryOf(t *testing.T, row map[string]any) (*tableClient, relay.Work) {
	t.Helper()
	work := reloadedIntent(t, row)
	deliveryID, err := notifications.NewDeliveryID(work.OutboxID, notifications.NotificationKindBilling, "sub_1")
	if err != nil {
		t.Fatal(err)
	}
	work.Kind, work.DeliveryID, work.ItemID = notifications.WorkKindDelivery, deliveryID, deliveryID
	work.Delivery = notifications.DeliveryProgress{RecipientID: "sub_1"}
	work.Billing = notifications.BillingNotice{}
	client := &tableClient{items: map[[2]string]map[string]any{}}
	client.put(row)
	client.put(member(work.CreatedAt, "sub_1"))
	return client, work
}

func planAt(client *tableClient, work relay.Work, now time.Time) (relay.HandoffPlan, error) {
	store := Store{Table: "domain", Client: client, Links: notifications.WebLinks{BaseURL: "https://limnopulse.com"}}
	return store.PlanHandoff(context.Background(), work, now)
}

func TestABillingPlanShowsTheDateOfEverySharedVector(t *testing.T) {
	for _, vector := range billingRecords(t) {
		client, work := billingDeliveryOf(t, vector.Record)
		plan, err := planAt(client, work, work.CreatedAt)
		if err != nil || plan.Handoff.Billing.Date != vector.Trigger.Payload.Date {
			t.Errorf("%s: date = %q, want %q, %v",
				vector.Name, plan.Handoff.Billing.Date, vector.Trigger.Payload.Date, err)
		}
	}
}

func TestABillingPlanReadsTheNoticeAgainAndTheMembershipLast(t *testing.T) {
	client, row, work := billingDelivery(t)
	plan, err := planAt(client, work, work.CreatedAt)
	if err != nil || plan.Handoff.DeliveryID != work.DeliveryID || plan.Handoff.Billing.TenantID != "tnt_1" ||
		string(plan.Handoff.Billing.Step) != row["billing_step"] || plan.CancellationCause != "" {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	if want := []string{row["SK"].(string), "MEMBER#sub_1"}; !slices.Equal(client.reads, want) {
		t.Fatalf("reads = %v", client.reads)
	}
}

func TestABillingPlanCancelsWhateverTheNumberOfAttempts(t *testing.T) {
	for name, scenario := range map[string]struct {
		change func(*tableClient, map[string]any)
		late   bool
		want   notifications.SettlementReason
	}{
		"cancelled": {func(_ *tableClient, row map[string]any) {
			row["cancelled_at"] = "2027-01-12T07:00:00.000000000Z"
		}, false, notifications.ReasonNoticeCancelled},
		"expired": {func(*tableClient, map[string]any) {}, true, notifications.ReasonNoticeExpired},
		"left": {func(client *tableClient, _ map[string]any) {
			gone := member(handoffTime, "sub_1")
			gone["status"] = "inactive"
			client.put(gone)
		}, false, notifications.ReasonMembershipInactive},
	} {
		for _, attempts := range []int{0, 1, 7} {
			client, row, work := billingDelivery(t)
			scenario.change(client, row)
			work.Delivery.Attempts = attempts
			now := work.CreatedAt
			if scenario.late {
				now = parseFixed(t, row["billing_send_until"])
			}
			plan, err := planAt(client, work, now)
			if err != nil || plan.CancellationCause != scenario.want || plan.Handoff != (notifications.Handoff{}) {
				t.Errorf("%s after %d attempts: %+v, %v", name, attempts, plan, err)
			}
		}
	}
}

func TestABillingPlanSeparatesAnInvalidNoticeFromAnUnavailableOne(t *testing.T) {
	for name, scenario := range map[string]struct {
		change  func(*tableClient, map[string]any, *relay.Work)
		invalid bool
	}{
		"missing": {func(client *tableClient, row map[string]any, _ *relay.Work) {
			delete(client.items, [2]string{row["PK"].(string), row["SK"].(string)})
		}, true},
		"an alert":       {func(_ *tableClient, row map[string]any, _ *relay.Work) { row["kind"] = "opening" }, true},
		"other tenant":   {func(_ *tableClient, row map[string]any, _ *relay.Work) { row["tenant_id"] = "tnt_2" }, true},
		"other identity": {func(_ *tableClient, row map[string]any, _ *relay.Work) { row["billing_round"] = 9 }, true},
		"other delivery": {func(_ *tableClient, _ map[string]any, work *relay.Work) { work.DeliveryID = "del_other" }, true},
		"unknown kind":   {func(_ *tableClient, _ map[string]any, work *relay.Work) { work.NotificationKind = "invoice" }, true},
		"unavailable": {func(client *tableClient, row map[string]any, _ *relay.Work) {
			client.failing = row["SK"].(string)
		}, false},
	} {
		client, row, work := billingDelivery(t)
		scenario.change(client, row, &work)
		plan, err := planAt(client, work, work.CreatedAt)
		if err == nil || errors.Is(err, relay.ErrInvalidSource) != scenario.invalid || plan != (relay.HandoffPlan{}) {
			t.Errorf("%s: %+v, %v", name, plan, err)
		}
	}
}
