package dynamo

import (
	"context"
	"errors"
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

func openingWork(t *testing.T, relayTime time.Time) relay.Work {
	t.Helper()
	available := relayTime.Add(-time.Minute)
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindIntent, "tnt_1", "outbox_1", available,
	)
	if err != nil {
		t.Fatal(err)
	}
	value := 4.2
	return relay.Work{
		Candidate: relay.Candidate{
			PK: "TENANT#tnt_1", SK: "NOTIFICATION_OUTBOX#outbox_1",
			RelayPK: index.PartitionKey, RelaySK: index.SortKey,
			Kind: notifications.WorkKindIntent, AvailableAt: available,
		},
		TenantID: "tnt_1", ItemID: "outbox_1", OutboxID: "outbox_1",
		EventID: "event_1", RuleID: "rule_1", NotificationKind: notifications.NotificationKindOpening,
		CreatedAt: available,
		State:     "pending", Revision: 0, LeaseOwner: "run_1", LeaseEpoch: 1,
		Evaluation: relay.EvaluationSnapshot{
			WindowStart: relayTime.Add(-5 * time.Minute), WindowEnd: relayTime, EvaluatedAt: relayTime, Value: &value,
		},
	}
}

func member(relayTime time.Time, recipientID string) map[string]any {
	return map[string]any{
		"PK": "TENANT#tnt_1", "SK": "MEMBER#" + recipientID, "entity_type": "tenant_member",
		"tenant_id": "tnt_1", "cognito_sub": recipientID, "role": "viewer", "status": "active",
		"version": int64(7), "created_at": relayTime.Add(-time.Hour).Format(time.RFC3339Nano),
	}
}

func updateValues(t *testing.T, update *types.Update) map[string]any {
	t.Helper()
	var values map[string]any
	if err := attributevalue.UnmarshalMap(update.ExpressionAttributeValues, &values); err != nil {
		t.Fatal(err)
	}
	return values
}

func requireEveryPlaceholderUsed(t *testing.T, update *types.Update) {
	t.Helper()
	expressions := aws.ToString(update.UpdateExpression) + " " + aws.ToString(update.ConditionExpression) + " "
	used := map[string]bool{}
	for _, token := range strings.FieldsFunc(expressions, func(char rune) bool {
		return strings.ContainsRune(" ,()=+", char)
	}) {
		used[token] = true
	}
	for name := range update.ExpressionAttributeNames {
		if !used[name] {
			t.Errorf("name %s is declared and never used", name)
		}
	}
	for value := range update.ExpressionAttributeValues {
		if !used[value] {
			t.Errorf("value %s is declared and never used", value)
		}
	}
}

func TestFanoutUpdatesDeclareOnlyThePlaceholdersTheyUse(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	for _, last := range []map[string]types.AttributeValue{
		nil, marshalMap(t, map[string]any{"PK": "TENANT#tnt_1", "SK": "MEMBER#sub_1"}),
	} {
		client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{
			Items: []map[string]types.AttributeValue{marshalMap(t, member(relayTime, "sub_1"))}, LastEvaluatedKey: last,
		}}}
		if _, err := (Store{Table: "domain", Client: client}).ExpandIntent(
			context.Background(), openingWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 1},
		); err != nil {
			t.Fatal(err)
		}
		for _, item := range client.transactInputs[0].TransactItems {
			requireEveryPlaceholderUsed(t, item.Update)
		}
	}
}

func TestFanoutTokenChangesWithTheRelayTimeOfAReleasedLease(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	work := openingWork(t, relayTime)
	first := fanoutToken(work, nil, relayTime, "")
	if first != fanoutToken(work, nil, relayTime, "") {
		t.Fatal("the same request has two tokens")
	}
	if first == fanoutToken(work, nil, relayTime.Add(time.Minute), "") {
		t.Fatal("two different requests share a token")
	}
}

func TestExpandIntentReachesEveryActiveMemberWhateverTheirPreferences(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	inactive := member(relayTime, "sub_inactive")
	inactive["status"] = "inactive"
	late := member(relayTime, "sub_late")
	late["created_at"] = relayTime.Add(time.Second).Format(time.RFC3339Nano)
	client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{
		marshalMap(t, member(relayTime, "sub_1")), marshalMap(t, inactive),
		marshalMap(t, member(relayTime, "sub_2")), marshalMap(t, late),
	}}}}

	result, err := Store{Table: "domain", Client: client}.ExpandIntent(
		context.Background(), openingWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	)

	if err != nil || result != (relay.WorkResult{DeliveriesCreated: 2, RecipientsExamined: 4, RecipientsFiltered: 2}) {
		t.Fatalf("result = %+v, %v", result, err)
	}
	if len(client.getInputs) != 0 {
		t.Fatalf("fan-out read %d items besides the memberships", len(client.getInputs))
	}
	query := client.queryInputs[0]
	if query.IndexName != nil || !aws.ToBool(query.ConsistentRead) || aws.ToInt32(query.Limit) != 20 {
		t.Fatalf("membership query = %#v", query)
	}
	transaction := client.transactInputs[0]
	if token := aws.ToString(transaction.ClientRequestToken); token == "" || len(token) > 36 || len(transaction.TransactItems) != 3 {
		t.Fatalf("token = %q, %d items", token, len(transaction.TransactItems))
	}
	for index, recipient := range []string{"sub_1", "sub_2"} {
		update := transaction.TransactItems[index].Update
		deliveryID, err := notifications.NewDeliveryID("event_1", notifications.NotificationKindOpening, recipient)
		if err != nil {
			t.Fatal(err)
		}
		var key map[string]string
		if err := attributevalue.UnmarshalMap(update.Key, &key); err != nil {
			t.Fatal(err)
		}
		if key["PK"] != "NOTIFICATION_OUTBOX#outbox_1" || key["SK"] != "DELIVERY#"+deliveryID ||
			aws.ToString(update.ConditionExpression) != "attribute_not_exists(#delivery_id)" {
			t.Fatalf("delivery %v under %q", key, aws.ToString(update.ConditionExpression))
		}
		values := updateValues(t, update)
		if values[":state"] != "pending" || values[":recipient_id"] != recipient || values[":evaluation_value"] != 4.2 ||
			values[":relay_work_kind"] != "DELIVERY" || fmt.Sprint(values[":relay_schema_version"]) != "3" ||
			values[":intent_created_at"] != relayTime.Add(-time.Minute).Format(fixedUTCLayout) ||
			values[":evaluation_window_end"] != relayTime.Format(fixedUTCLayout) || values[":relay_gsi_pk"] == "" {
			t.Fatalf("delivery values = %#v", values)
		}
		for _, attribute := range update.ExpressionAttributeNames {
			for _, private := range []string{"email", "content", "channel", "membership", "chat"} {
				if strings.Contains(attribute, private) {
					t.Fatalf("delivery stores %q", attribute)
				}
			}
		}
	}
	outbox := transaction.TransactItems[2].Update
	for _, fragment := range []string{
		"#lease_epoch = :lease_epoch", "#revision = :revision", "#relay_work_kind = :relay_work_kind",
		"attribute_not_exists(#cursor)",
	} {
		if !strings.Contains(aws.ToString(outbox.ConditionExpression), fragment) {
			t.Fatalf("outbox condition misses %q: %s", fragment, aws.ToString(outbox.ConditionExpression))
		}
	}
	if !strings.Contains(aws.ToString(outbox.UpdateExpression), "#status = :expanded") {
		t.Fatalf("outbox update = %s", aws.ToString(outbox.UpdateExpression))
	}
}

func TestExpandIntentNextPageRequiresExactCursorAndPreservesSnapshotCounters(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 31, 0, 0, time.UTC)
	startedAt := relayTime.Add(-time.Minute)
	work := openingWork(t, relayTime)
	cursor, err := encodeBaseCursor(marshalMap(t, map[string]any{"PK": "TENANT#tnt_1", "SK": "MEMBER#sub_previous"}))
	if err != nil {
		t.Fatal(err)
	}
	work.Cursor, work.ExpansionStartedAt, work.Revision = cursor, startedAt, 4
	work.RecipientsExamined, work.DeliveriesCreated, work.RecipientsFiltered = 20, 8, 12
	lastKey := marshalMap(t, map[string]any{"PK": "TENANT#tnt_1", "SK": "MEMBER#sub_1"})
	client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{
		Items: []map[string]types.AttributeValue{marshalMap(t, member(relayTime, "sub_1"))}, LastEvaluatedKey: lastKey,
	}}}

	if _, err := (Store{Table: "domain", Client: client}).ExpandIntent(
		context.Background(), work, relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
	); err != nil {
		t.Fatal(err)
	}

	if client.queryInputs[0].ExclusiveStartKey == nil {
		t.Fatal("membership cursor was not used")
	}
	outbox := client.transactInputs[0].TransactItems[1].Update
	condition, update := aws.ToString(outbox.ConditionExpression), aws.ToString(outbox.UpdateExpression)
	if !strings.Contains(condition, "#cursor = :cursor") || strings.Contains(condition, "attribute_not_exists(#cursor)") {
		t.Fatalf("next-page cursor is not exact: %s", condition)
	}
	if !strings.Contains(update, "#cursor = :next_cursor") || strings.Contains(update, ":expanded") {
		t.Fatalf("an unfinished page closed the outbox: %s", update)
	}
	values := updateValues(t, outbox)
	if values[":started_at"] != startedAt.Format(fixedUTCLayout) || fmt.Sprint(values[":recipients_examined"]) != "21" ||
		fmt.Sprint(values[":deliveries_created"]) != "9" || fmt.Sprint(values[":recipients_filtered"]) != "12" {
		t.Fatalf("persisted fanout counters = %#v", values)
	}
}

func TestAMalformedMembershipIsCountedAndDoesNotSilenceTheOthers(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	for field, value := range map[string]any{"tenant_id": "tnt_2", "created_at": "yesterday", "version": "one"} {
		broken := member(relayTime, "sub_1")
		broken[field] = value
		client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{
			marshalMap(t, broken), marshalMap(t, member(relayTime, "sub_2")),
		}}}}
		result, err := Store{Table: "domain", Client: client}.ExpandIntent(
			context.Background(), openingWork(t, relayTime), relay.ExpandRequest{RelayTime: relayTime, PageSize: 20},
		)
		if err != nil || result != (relay.WorkResult{DeliveriesCreated: 1, RecipientsExamined: 2, RecipientsMalformed: 1}) ||
			len(client.transactInputs[0].TransactItems) != 2 {
			t.Errorf("%s: result = %+v, %v", field, result, err)
		}
	}
}

func TestAMalformedMembershipIsReportedBeforeThePageCommits(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	broken := member(relayTime, "sub_1")
	broken["created_at"] = "yesterday"
	for _, reportErr := range []error{nil, errors.New("cloudwatch is down")} {
		client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{marshalMap(t, broken)}}}}
		reported := 0
		_, err := Store{Table: "domain", Client: client}.ExpandIntent(
			context.Background(), openingWork(t, relayTime), relay.ExpandRequest{
				RelayTime: relayTime, PageSize: 20,
				ReportMalformed: func(_ context.Context, count int) error {
					reported += count
					if len(client.transactInputs) != 0 {
						t.Error("the page was committed before the report")
					}
					return reportErr
				},
			},
		)
		if reported != 1 || errors.Is(err, relay.ErrLossUnreported) != (reportErr != nil) ||
			(len(client.transactInputs) == 0) != (reportErr != nil) {
			t.Errorf("reported = %d, err = %v, writes = %d", reported, err, len(client.transactInputs))
		}
	}
}

func TestExpandIntentRejectsForeignWork(t *testing.T) {
	relayTime := time.Date(2026, 7, 16, 12, 30, 0, 0, time.UTC)
	for name, change := range map[string]func(*relay.Work, *relay.ExpandRequest){
		"no lease": func(work *relay.Work, _ *relay.ExpandRequest) { work.LeaseOwner = "" },
		"recovery": func(work *relay.Work, _ *relay.ExpandRequest) {
			work.NotificationKind = notifications.NotificationKindRecovery
		},
		"page size": func(_ *relay.Work, request *relay.ExpandRequest) { request.PageSize = 100 },
	} {
		item, work := member(relayTime, "sub_1"), openingWork(t, relayTime)
		request := relay.ExpandRequest{RelayTime: relayTime, PageSize: 20}
		change(&work, &request)
		client := &fakeClient{queryOutputs: []*awssdk.QueryOutput{{Items: []map[string]types.AttributeValue{marshalMap(t, item)}}}}
		if _, err := (Store{Table: "domain", Client: client}).ExpandIntent(context.Background(), work, request); err == nil ||
			len(client.transactInputs) != 0 {
			t.Errorf("%s: err = %v, writes = %d", name, err, len(client.transactInputs))
		}
	}
}
