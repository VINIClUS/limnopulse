package dynamo

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/alertevaluator"
	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeClient struct {
	queryInput    *dynamodb.QueryInput
	queryOutput   *dynamodb.QueryOutput
	queryOutputs  []*dynamodb.QueryOutput
	queryInputs   []*dynamodb.QueryInput
	queryCalls    int
	updateInput   *dynamodb.UpdateItemInput
	updateOutput  *dynamodb.UpdateItemOutput
	updateErr     error
	getOutput     *dynamodb.GetItemOutput
	transactInput *dynamodb.TransactWriteItemsInput
	updateInputs  []*dynamodb.UpdateItemInput
}

func (client *fakeClient) Query(_ context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	client.queryInput = input
	client.queryInputs = append(client.queryInputs, input)
	if len(client.queryOutputs) > 0 {
		index := client.queryCalls
		if index >= len(client.queryOutputs) {
			index = len(client.queryOutputs) - 1
		}
		client.queryCalls++
		return client.queryOutputs[index], nil
	}
	client.queryCalls++
	return client.queryOutput, nil
}

func (client *fakeClient) UpdateItem(_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	client.updateInput = input
	client.updateInputs = append(client.updateInputs, input)
	return client.updateOutput, client.updateErr
}

func TestBackfillQueriesExplicitTenantAndOnlyUpdatesEnabledActiveRules(t *testing.T) {
	active, _ := attributevalue.MarshalMap(ruleItem())
	disabledValue := ruleItem()
	disabledValue["rule_id"] = "rule_disabled"
	disabledValue["SK"] = "ALERT_RULE#rule_disabled"
	disabledValue["enabled"] = false
	disabled, _ := attributevalue.MarshalMap(disabledValue)
	client := &fakeClient{
		queryOutput:  &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{active, disabled}},
		updateOutput: &dynamodb.UpdateItemOutput{},
	}
	store := Store{Table: "domain", Client: client}
	now := time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)

	summary, err := store.BackfillSchedule(context.Background(), BackfillOptions{
		Tenants: []string{"tnt_1"}, EvaluationTime: now, Apply: true, PageSize: 25,
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Queried != 2 || summary.Eligible != 1 || summary.Updated != 1 || len(client.updateInputs) != 1 {
		t.Fatalf("summary = %#v, updates = %d", summary, len(client.updateInputs))
	}
	if client.queryInput.IndexName != nil || !strings.Contains(*client.queryInput.KeyConditionExpression, "begins_with(SK") {
		t.Fatalf("backfill did not use tenant Query: %#v", client.queryInput)
	}
	update := client.updateInputs[0]
	if !strings.Contains(
		*update.UpdateExpression,
		"#evaluation_revision = if_not_exists(#evaluation_revision, :initial_revision)",
	) {
		t.Fatalf("backfill did not initialize evaluation revision: %s", *update.UpdateExpression)
	}
	if update.ExpressionAttributeNames["#evaluation_revision"] != "evaluation_revision" {
		t.Fatalf("evaluation revision attribute name = %#v", update.ExpressionAttributeNames)
	}
	initialRevision, ok := update.ExpressionAttributeValues[":initial_revision"].(*types.AttributeValueMemberN)
	if !ok || initialRevision.Value != "1" {
		t.Fatalf("initial evaluation revision = %#v", update.ExpressionAttributeValues[":initial_revision"])
	}
}

func TestBackfillActiveAlertIndexIsDryRunByDefaultAndIdempotentShape(t *testing.T) {
	active, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "tenant_id": "tnt_1",
		"event_id": "event_1", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
	})
	resolved, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_2", "tenant_id": "tnt_1",
		"event_id": "event_2", "status": "resolved", "opened_at": "2026-07-15T12:00:00.000000000Z",
	})
	client := &fakeClient{queryOutput: &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{active, resolved}}}
	store := Store{Table: "domain", Client: client}
	summary, err := store.BackfillActiveAlertIndex(context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10})
	if err != nil || !summary.DryRun || summary.AlertEventsQueried != 2 || summary.AlertEventsEligible != 1 || len(client.updateInputs) != 0 {
		t.Fatalf("dry-run summary = %#v, updates = %d, err = %v", summary, len(client.updateInputs), err)
	}
	_, err = store.BackfillActiveAlertIndex(context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10, Apply: true})
	if err != nil || len(client.updateInputs) != 1 {
		t.Fatalf("apply err = %v, updates = %d", err, len(client.updateInputs))
	}
	update := client.updateInputs[0]
	if !strings.Contains(*update.ConditionExpression, "attribute_not_exists") || update.ExpressionAttributeNames["#gsi_pk"] != "GSI3PK" {
		t.Fatalf("active index update = %#v", update)
	}
}

func TestBackfillActiveAlertIndexDoesNotCountTransitionRowsTowardLimit(t *testing.T) {
	transition, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1#TRANSITION#2026-07-15T12:00:00.000000000Z#opened",
		"tenant_id": "tnt_1", "event_id": "event_1", "transition": "opened",
	})
	active, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_2", "tenant_id": "tnt_1",
		"event_id": "event_2", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
	})
	lastKey := map[string]types.AttributeValue{
		"PK": &types.AttributeValueMemberS{Value: "TENANT#tnt_1"},
		"SK": &types.AttributeValueMemberS{Value: "ALERT_EVENT#event_1#TRANSITION#2026-07-15T12:00:00.000000000Z#opened"},
	}
	client := &fakeClient{
		queryOutputs: []*dynamodb.QueryOutput{
			{Items: []map[string]types.AttributeValue{transition}, LastEvaluatedKey: lastKey},
			{Items: []map[string]types.AttributeValue{active}},
		},
		updateOutput: &dynamodb.UpdateItemOutput{},
	}

	summary, err := (Store{Table: "domain", Client: client}).BackfillActiveAlertIndex(
		context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 1, Limit: 1, Apply: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if client.queryCalls != 2 || summary.AlertEventsQueried != 1 || summary.AlertEventsUpdated != 1 || len(client.updateInputs) != 1 {
		t.Fatalf("summary = %#v, query calls = %d, updates = %d", summary, client.queryCalls, len(client.updateInputs))
	}
	if got := client.queryInputs[1].ExclusiveStartKey["SK"].(*types.AttributeValueMemberS).Value; got != "ALERT_EVENT#event_1#TRANSITION#2026-07-15T12:00:00.000000000Z#opened" {
		t.Fatalf("continuation key = %s", got)
	}
}

func TestBackfillActiveAlertIndexDryRunSkipsCompleteProjection(t *testing.T) {
	indexed, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "tenant_id": "tnt_1",
		"event_id": "event_1", "status": "acknowledged", "opened_at": "2026-07-15T12:00:00.000000000Z",
		"GSI3PK": "TENANT#tnt_1#ACTIVE_ALERT_EVENTS", "GSI3SK": "2026-07-15T12:00:00.000000000Z#EVENT#event_1",
	})
	client := &fakeClient{queryOutput: &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{indexed}}}
	summary, err := (Store{Table: "domain", Client: client}).BackfillActiveAlertIndex(
		context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10},
	)
	if err != nil {
		t.Fatal(err)
	}
	if summary.AlertEventsQueried != 1 || summary.AlertEventsEligible != 0 || summary.AlertEventsSkipped != 1 || len(client.updateInputs) != 0 {
		t.Fatalf("summary = %#v, updates = %d", summary, len(client.updateInputs))
	}
}

func TestBackfillActiveAlertIndexLimitSkipsAlreadyIndexedEvents(t *testing.T) {
	indexed, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "tenant_id": "tnt_1",
		"event_id": "event_1", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
		"GSI3PK": "TENANT#tnt_1#ACTIVE_ALERT_EVENTS", "GSI3SK": "2026-07-15T12:00:00.000000000Z#EVENT#event_1",
	})
	pending, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_2", "tenant_id": "tnt_1",
		"event_id": "event_2", "status": "acknowledged", "opened_at": "2026-07-15T12:01:00.000000000Z",
	})
	client := &fakeClient{
		queryOutput:  &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{indexed, pending}},
		updateOutput: &dynamodb.UpdateItemOutput{},
	}

	summary, err := (Store{Table: "domain", Client: client}).BackfillActiveAlertIndex(
		context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10, Limit: 1, Apply: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if summary.AlertEventsQueried != 2 || summary.AlertEventsEligible != 1 || summary.AlertEventsUpdated != 1 || len(client.updateInputs) != 1 {
		t.Fatalf("summary = %#v, updates = %d", summary, len(client.updateInputs))
	}
	if got := client.updateInputs[0].Key["SK"].(*types.AttributeValueMemberS).Value; got != "ALERT_EVENT#event_2" {
		t.Fatalf("updated event = %s", got)
	}
}

func TestBackfillActiveAlertIndexCompletesPartialProjection(t *testing.T) {
	partial, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "tenant_id": "tnt_1",
		"event_id": "event_1", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
		"GSI3PK": "TENANT#tnt_1#ACTIVE_ALERT_EVENTS",
	})
	client := &fakeClient{
		queryOutput:  &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{partial}},
		updateOutput: &dynamodb.UpdateItemOutput{},
	}
	summary, err := (Store{Table: "domain", Client: client}).BackfillActiveAlertIndex(
		context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10, Apply: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if summary.AlertEventsEligible != 1 || summary.AlertEventsUpdated != 1 || len(client.updateInputs) != 1 {
		t.Fatalf("summary = %#v, updates = %d", summary, len(client.updateInputs))
	}
	if !strings.Contains(*client.updateInputs[0].ConditionExpression, "attribute_not_exists(#gsi_pk) OR attribute_not_exists(#gsi_sk)") {
		t.Fatalf("partial projection condition = %s", *client.updateInputs[0].ConditionExpression)
	}
}

func TestBackfillActiveAlertIndexSkipsConditionalConflict(t *testing.T) {
	active, _ := attributevalue.MarshalMap(map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_EVENT#event_1", "tenant_id": "tnt_1",
		"event_id": "event_1", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
	})
	client := &fakeClient{
		queryOutput: &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{active}},
		updateErr:   &types.ConditionalCheckFailedException{Message: aws.String("already indexed")},
	}

	summary, err := (Store{Table: "domain", Client: client}).BackfillActiveAlertIndex(
		context.Background(), BackfillOptions{Tenants: []string{"tnt_1"}, PageSize: 10, Apply: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if summary.AlertEventsEligible != 1 || summary.AlertEventsUpdated != 0 || summary.AlertEventsSkipped != 1 {
		t.Fatalf("summary = %#v", summary)
	}
}

func (client *fakeClient) GetItem(_ context.Context, _ *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return client.getOutput, nil
}

func (client *fakeClient) TransactWriteItems(_ context.Context, input *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	client.transactInput = input
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func TestQueryDueUsesEvaluationGSIAndPaginatesWithoutScan(t *testing.T) {
	lastKey := map[string]types.AttributeValue{
		"PK":     &types.AttributeValueMemberS{Value: "TENANT#tnt_1"},
		"SK":     &types.AttributeValueMemberS{Value: "ALERT_RULE#rule_1"},
		"GSI1PK": &types.AttributeValueMemberS{Value: "ALERT_EVALUATION#V1#BUCKET#06"},
		"GSI1SK": &types.AttributeValueMemberS{Value: "2026-07-15T12:00:45.000000000Z#TENANT#tnt_1#RULE#rule_1"},
	}
	client := &fakeClient{queryOutput: &dynamodb.QueryOutput{
		Items: []map[string]types.AttributeValue{lastKey}, LastEvaluatedKey: lastKey,
	}}
	store := Store{Table: "domain", Client: client}
	due := time.Date(2026, 7, 15, 12, 0, 45, 0, time.UTC)

	page, err := store.QueryDue(context.Background(), alertevaluator.DueRequest{Bucket: 6, DueThrough: due, PageSize: 25})
	if err != nil {
		t.Fatal(err)
	}
	if *client.queryInput.IndexName != EvaluationIndex || *client.queryInput.KeyConditionExpression != "GSI1PK = :pk AND GSI1SK <= :due" || *client.queryInput.Limit != 25 {
		t.Fatalf("query = %#v", client.queryInput)
	}
	if page.Candidates[0].RuleID != "rule_1" || page.Candidates[0].Bucket != 6 || page.NextToken == "" {
		t.Fatalf("page = %#v", page)
	}
	decoded, err := decodeToken(page.NextToken)
	if err != nil || len(decoded) != 4 {
		t.Fatalf("token = %q, err = %v", page.NextToken, err)
	}
}

func TestClaimUsesDueBoundLeaseExpiryAndFencingEpoch(t *testing.T) {
	rule := ruleItem()
	rule["lease_owner"] = "run_1"
	rule["lease_epoch"] = int64(4)
	attributes, err := attributevalue.MarshalMap(rule)
	if err != nil {
		t.Fatal(err)
	}
	client := &fakeClient{updateOutput: &dynamodb.UpdateItemOutput{Attributes: attributes}}
	store := Store{Table: "domain", Client: client}
	now := time.Date(2026, 7, 15, 12, 1, 1, 0, time.UTC)

	work, err := store.Claim(context.Background(), alertevaluator.Candidate{PK: "TENANT#tnt_1", SK: "ALERT_RULE#rule_1"}, alertevaluator.LeaseRequest{
		Owner: "run_1", Now: now, ExpiresAt: now.Add(15 * time.Second), DueThrough: now.Add(-16 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	condition := *client.updateInput.ConditionExpression
	for _, fragment := range []string{"#enabled = :true", "#status = :active", "#next_due <= :due_through", "#lease_expires <= :now", "#lease_owner = :owner"} {
		if !strings.Contains(condition, fragment) {
			t.Fatalf("condition missing %q: %s", fragment, condition)
		}
	}
	if work.LeaseEpoch != 4 || work.Rule.Duration != 2*time.Minute || work.Rule.EvaluationRevision != 3 {
		t.Fatalf("work = %#v", work)
	}
}

func TestWorkDecodeReadsAssetComponentAndMetricKey(t *testing.T) {
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	if work.Rule.AssetID != "ast_1" || work.Rule.ComponentID != "cmp_1" || work.Rule.MetricKey != "water.dissolved_oxygen" {
		t.Fatalf("rule = %#v", work.Rule)
	}
	item := ruleItem()
	item["component_id"] = nil
	encoded, err := attributevalue.MarshalMap(item)
	if err != nil {
		t.Fatal(err)
	}
	if work, err = workFromItem(encoded); err != nil || work.Rule.ComponentID != "" {
		t.Fatalf("asset-wide rule = %#v, %v", work.Rule, err)
	}
}

func TestWorkDecodeRequiresAssetAndMetricKey(t *testing.T) {
	for _, field := range []string{"asset_id", "metric_key"} {
		for _, value := range []any{nil, ""} {
			item := ruleItem()
			item[field] = value
			encoded, err := attributevalue.MarshalMap(item)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := workFromItem(encoded); err == nil {
				t.Fatalf("%s = %#v accepted", field, value)
			}
		}
	}
}

func TestWorkDecodeLeavesUnknownMetricKeysToTheWindowQuery(t *testing.T) {
	item := ruleItem()
	item["metric_key"] = "water.chlorophyll"
	encoded, err := attributevalue.MarshalMap(item)
	if err != nil {
		t.Fatal(err)
	}
	if work, err := workFromItem(encoded); err != nil || work.Rule.MetricKey != "water.chlorophyll" {
		t.Fatalf("work = %#v, %v", work.Rule, err)
	}
}

func TestWorkDecodeRejectsUnknownOperatorInsteadOfTreatingItAsClean(t *testing.T) {
	item := ruleItem()
	item["operator"] = "unknown"
	encoded, err := attributevalue.MarshalMap(item)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workFromItem(encoded); err == nil || !strings.Contains(err.Error(), "operator") {
		t.Fatalf("workFromItem() error = %v", err)
	}
}

func TestCommitOpeningAtomicallyWritesEventTransitionAndOutboxes(t *testing.T) {
	client := &fakeClient{}
	store := Store{Table: "domain", Client: client}
	slot := time.Date(2026, 7, 15, 12, 0, 45, 0, time.UTC)
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	work.Rule.Duration = time.Minute
	evaluation := alertevaluator.Evaluation{Slot: slot, Quality: alertevaluator.QualitySufficient, Breached: true, Value: alertevaluator.Measured(4.2)}
	decision := alertevaluator.Decide(work.Rule.Rule, alertevaluator.State{}, evaluation, time.Minute)

	err = store.Commit(context.Background(), alertevaluator.CommitRequest{
		Work: work, PreviousState: alertevaluator.VersionedState{}, Evaluation: evaluation,
		Decision: decision, Slot: slot, NextDue: slot.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	items := client.transactInput.TransactItems
	if len(items) != 6 {
		t.Fatalf("transaction has %d items, want rule + state + event + transition + 2 outboxes", len(items))
	}
	if items[0].Update == nil || items[1].Put == nil || items[2].Put == nil || items[3].Put == nil || items[4].Put == nil || items[5].Put == nil {
		t.Fatalf("transaction shape = %#v", items)
	}
	if client.transactInput.ClientRequestToken == nil || len(*client.transactInput.ClientRequestToken) > 36 {
		t.Fatalf("client token = %#v", client.transactInput.ClientRequestToken)
	}
	event := unmarshalItem(t, items[2].Put.Item)
	if event["event_id"] != decision.EventID || fmt.Sprint(event["rule_version"]) != "2" || event["window_end"] != alertevaluator.FixedUTCTimestamp(slot) {
		t.Fatalf("event = %#v", event)
	}
	if event["asset_id"] != "ast_1" || event["component_id"] != "cmp_1" || event["metric_key"] != "water.dissolved_oxygen" {
		t.Fatalf("event target = %#v", event)
	}
	wantKeys := []string{
		"GSI2PK", "GSI2SK", "GSI3PK", "GSI3SK", "PK", "SK", "aggregation", "asset_id", "component_id",
		"confirmed_open_window_end", "created_at", "entity_type", "evaluation_revision", "event_id",
		"last_evaluated_at", "last_evaluation_quality", "last_evaluation_value", "metric_key", "opened_at",
		"operator", "rule_id", "rule_name", "rule_version", "schema_version", "severity", "status",
		"suppression_source_event_id", "tenant_id", "threshold", "updated_at", "version", "window_end",
		"window_start",
	}
	gotKeys := make([]string, 0, len(event))
	for key := range event {
		gotKeys = append(gotKeys, key)
	}
	sort.Strings(gotKeys)
	if strings.Join(gotKeys, ",") != strings.Join(wantKeys, ",") {
		t.Fatalf("event attributes = %v, want %v", gotKeys, wantKeys)
	}

	email := unmarshalItem(t, items[4].Put.Item)
	wantRelay, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindIntent,
		work.Rule.TenantID,
		decision.Outboxes[0].OutboxID,
		slot,
	)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(email["relay_schema_version"]) != "1" ||
		email["expansion_status"] != "pending" ||
		email["available_at"] != alertevaluator.FixedUTCTimestamp(slot) ||
		email["relay_work_kind"] != string(notifications.WorkKindIntent) ||
		email["relay_gsi_pk"] != wantRelay.PartitionKey ||
		email["relay_gsi_sk"] != wantRelay.SortKey {
		t.Fatalf("email outbox relay fields = %#v", email)
	}
	if email["channel"] != "email" || email["kind"] != "opening" || email["status"] != "ready" {
		t.Fatalf("email outbox legacy fields changed = %#v", email)
	}
	telegram := unmarshalItem(t, items[5].Put.Item)
	for _, snapshot := range []map[string]any{email, telegram} {
		if snapshot["evaluation_window_start"] != alertevaluator.FixedUTCTimestamp(slot.Add(-work.Rule.Window)) ||
			snapshot["evaluation_window_end"] != alertevaluator.FixedUTCTimestamp(slot) ||
			snapshot["evaluated_at"] != alertevaluator.FixedUTCTimestamp(slot) ||
			fmt.Sprint(snapshot["evaluation_value"]) != "4.2" {
			t.Fatalf("opening outbox evaluation snapshot = %#v", snapshot)
		}
	}
	if len(email) != 22 || email["outbox_id"] != decision.Outboxes[0].OutboxID ||
		email["event_id"] != decision.EventID || email["rule_id"] != work.Rule.RuleID ||
		email["created_at"] != alertevaluator.FixedUTCTimestamp(slot) {
		t.Fatalf("email outbox identity or field set changed = %#v", email)
	}

	if telegram["expansion_status"] != "deferred_unsupported_channel" {
		t.Fatalf("disabled Telegram opening outbox = %#v", telegram)
	}
	for _, field := range []string{"relay_schema_version", "available_at", "relay_work_kind", "relay_gsi_pk", "relay_gsi_sk"} {
		if _, exists := telegram[field]; exists {
			t.Fatalf("telegram outbox unexpectedly has %s: %#v", field, telegram)
		}
	}
	if telegram["channel"] != "telegram" || telegram["kind"] != "opening" || telegram["status"] != "ready" {
		t.Fatalf("telegram outbox changed = %#v", telegram)
	}
	if len(telegram) != 17 || telegram["outbox_id"] != decision.Outboxes[1].OutboxID ||
		telegram["event_id"] != decision.EventID || telegram["rule_id"] != work.Rule.RuleID ||
		telegram["created_at"] != alertevaluator.FixedUTCTimestamp(slot) {
		t.Fatalf("telegram outbox identity or field set changed = %#v", telegram)
	}
}

func TestCommitOpeningWritesNullComponentForAssetWideRule(t *testing.T) {
	client := &fakeClient{}
	store := Store{Table: "domain", Client: client}
	slot := time.Date(2026, 7, 15, 12, 0, 45, 0, time.UTC)
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	work.Rule.ComponentID = ""
	work.Rule.Duration = time.Minute
	evaluation := alertevaluator.Evaluation{Slot: slot, Quality: alertevaluator.QualitySufficient, Breached: true, Value: alertevaluator.Measured(4.2)}
	decision := alertevaluator.Decide(work.Rule.Rule, alertevaluator.State{}, evaluation, time.Minute)
	if err := store.Commit(context.Background(), alertevaluator.CommitRequest{
		Work: work, Evaluation: evaluation, Decision: decision, Slot: slot, NextDue: slot.Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	componentID, ok := client.transactInput.TransactItems[2].Put.Item["component_id"].(*types.AttributeValueMemberNULL)
	if !ok || !componentID.Value {
		t.Fatalf("component_id = %#v, want NULL", client.transactInput.TransactItems[2].Put.Item["component_id"])
	}
}

func TestCommitRecoveryAddsDependencyRelayIndexOnlyToEmailOutbox(t *testing.T) {
	client := &fakeClient{}
	store := Store{Table: "domain", Client: client}
	slot := time.Date(2026, 7, 15, 12, 5, 45, 0, time.UTC)
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	current := alertevaluator.State{
		Mode:          alertevaluator.ModeActive,
		ActiveEventID: "alert_existing",
		ActiveStatus:  alertevaluator.StatusOpen,
		OpeningOutboxes: map[alertevaluator.Channel]string{
			alertevaluator.ChannelEmail:    "outbox_open_email",
			alertevaluator.ChannelTelegram: "outbox_open_telegram",
		},
	}
	evaluation := alertevaluator.Evaluation{Slot: slot, Quality: alertevaluator.QualitySufficient, Value: alertevaluator.Measured(8.1)}
	decision := alertevaluator.Decide(work.Rule.Rule, current, evaluation, time.Minute)

	err = store.Commit(context.Background(), alertevaluator.CommitRequest{
		Work: work, PreviousState: alertevaluator.VersionedState{State: current, Revision: 1},
		Evaluation: evaluation, Decision: decision, Slot: slot, NextDue: slot.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	items := client.transactInput.TransactItems
	if len(items) != 6 {
		t.Fatalf("transaction has %d items, want rule + state + event update + transition + 2 outboxes", len(items))
	}

	email := unmarshalItem(t, items[4].Put.Item)
	wantRelay, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDependency,
		work.Rule.TenantID,
		decision.Outboxes[0].OutboxID,
		slot,
	)
	if err != nil {
		t.Fatal(err)
	}
	if email["status"] != "blocked" || email["depends_on_outbox_id"] != "outbox_open_email" ||
		fmt.Sprint(email["relay_schema_version"]) != "1" || email["expansion_status"] != "pending" ||
		email["available_at"] != alertevaluator.FixedUTCTimestamp(slot) ||
		email["relay_work_kind"] != string(notifications.WorkKindDependency) ||
		email["relay_gsi_pk"] != wantRelay.PartitionKey || email["relay_gsi_sk"] != wantRelay.SortKey {
		t.Fatalf("email recovery outbox = %#v", email)
	}
	telegram := unmarshalItem(t, items[5].Put.Item)
	for _, snapshot := range []map[string]any{email, telegram} {
		if snapshot["evaluation_window_start"] != alertevaluator.FixedUTCTimestamp(slot.Add(-work.Rule.Window)) ||
			snapshot["evaluation_window_end"] != alertevaluator.FixedUTCTimestamp(slot) ||
			snapshot["evaluated_at"] != alertevaluator.FixedUTCTimestamp(slot) ||
			fmt.Sprint(snapshot["evaluation_value"]) != "8.1" {
			t.Fatalf("recovery outbox evaluation snapshot = %#v", snapshot)
		}
	}
	if len(email) != 22 || email["outbox_id"] != decision.Outboxes[0].OutboxID ||
		email["event_id"] != decision.ResolvedEventID || email["kind"] != "recovery" {
		t.Fatalf("email recovery identity or field set changed = %#v", email)
	}

	if telegram["expansion_status"] != "deferred_unsupported_channel" {
		t.Fatalf("disabled Telegram recovery outbox = %#v", telegram)
	}
	for _, field := range []string{"relay_schema_version", "available_at", "relay_work_kind", "relay_gsi_pk", "relay_gsi_sk"} {
		if _, exists := telegram[field]; exists {
			t.Fatalf("telegram recovery unexpectedly has %s: %#v", field, telegram)
		}
	}
	if telegram["status"] != "blocked" || telegram["depends_on_outbox_id"] != "outbox_open_telegram" {
		t.Fatalf("telegram recovery changed = %#v", telegram)
	}
	if len(telegram) != 17 || telegram["outbox_id"] != decision.Outboxes[1].OutboxID ||
		telegram["event_id"] != decision.ResolvedEventID || telegram["kind"] != "recovery" {
		t.Fatalf("telegram recovery identity or field set changed = %#v", telegram)
	}
}

func TestCommitIndexesTelegramOutboxWithV2OnlyWhenWriterEnabled(t *testing.T) {
	client := &fakeClient{}
	store := Store{Table: "domain", Client: client, TelegramDeliveryEnabled: true}
	slot := time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC)
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	work.Rule.Duration = time.Minute
	evaluation := alertevaluator.Evaluation{
		Slot: slot, Quality: alertevaluator.QualitySufficient, Breached: true, Value: alertevaluator.Measured(4.2),
	}
	decision := alertevaluator.Decide(work.Rule.Rule, alertevaluator.State{}, evaluation, time.Minute)
	if err := store.Commit(context.Background(), alertevaluator.CommitRequest{
		Work: work, Evaluation: evaluation, Decision: decision,
		Slot: slot, NextDue: slot.Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	telegram := unmarshalItem(t, client.transactInput.TransactItems[5].Put.Item)
	wantRelay, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindIntent, work.Rule.TenantID, decision.Outboxes[1].OutboxID, slot,
	)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(telegram["relay_schema_version"]) != "2" ||
		telegram["expansion_status"] != "pending" ||
		telegram["relay_gsi_pk"] != wantRelay.PartitionKey ||
		telegram["relay_gsi_sk"] != wantRelay.SortKey {
		t.Fatalf("Telegram v2 relay fields = %#v", telegram)
	}
}

func TestCommitMarksDisabledTelegramOutboxForBackfill(t *testing.T) {
	client := &fakeClient{}
	store := Store{Table: "domain", Client: client}
	slot := time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC)
	work, err := workFromItem(ruleItemWithLease())
	if err != nil {
		t.Fatal(err)
	}
	work.Rule.Duration = time.Minute
	evaluation := alertevaluator.Evaluation{
		Slot: slot, Quality: alertevaluator.QualitySufficient, Breached: true, Value: alertevaluator.Measured(4.2),
	}
	decision := alertevaluator.Decide(work.Rule.Rule, alertevaluator.State{}, evaluation, time.Minute)
	if err := store.Commit(context.Background(), alertevaluator.CommitRequest{
		Work: work, Evaluation: evaluation, Decision: decision,
		Slot: slot, NextDue: slot.Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	telegram := unmarshalItem(t, client.transactInput.TransactItems[5].Put.Item)
	if telegram["expansion_status"] != "deferred_unsupported_channel" {
		t.Fatalf("disabled Telegram outbox = %#v", telegram)
	}
	for _, field := range []string{
		"relay_schema_version", "available_at", "relay_work_kind", "relay_gsi_pk", "relay_gsi_sk",
	} {
		if _, exists := telegram[field]; exists {
			t.Fatalf("disabled Telegram outbox unexpectedly has %s: %#v", field, telegram)
		}
	}
}

func TestCommitStoresEvaluationValueOnlyForSufficientQuality(t *testing.T) {
	qualities := []struct {
		name      string
		quality   alertevaluator.Quality
		value     float64
		wantValue bool
	}{
		{name: "insufficient data", quality: alertevaluator.QualityInsufficientData},
		{name: "stale data", quality: alertevaluator.QualityStaleData, value: 9.9},
		{name: "query error", quality: alertevaluator.QualityQueryError},
		{name: "sufficient zero", quality: alertevaluator.QualitySufficient, value: 0, wantValue: true},
	}
	for _, test := range qualities {
		t.Run(test.name, func(t *testing.T) {
			work, err := workFromItem(ruleItemWithLease())
			if err != nil {
				t.Fatal(err)
			}
			slot := time.Date(2026, 7, 15, 12, 1, 45, 0, time.UTC)
			current := alertevaluator.State{
				Mode:          alertevaluator.ModeActive,
				ActiveEventID: "alert_1",
				ActiveStatus:  alertevaluator.StatusOpen,
				LastValue:     alertevaluator.Measured(4.2),
			}
			evaluation := alertevaluator.Evaluation{
				Slot: slot, Quality: test.quality, Value: alertevaluator.Measured(test.value), Breached: true,
			}
			decision := alertevaluator.Decide(work.Rule.Rule, current, evaluation, time.Minute)
			request := alertevaluator.CommitRequest{
				Work: work, PreviousState: alertevaluator.VersionedState{State: current, Revision: 1},
				Evaluation: evaluation, Decision: decision, Slot: slot, NextDue: slot.Add(time.Minute),
			}

			items, err := (Store{Table: "domain"}).commitItems(request)
			if err != nil {
				t.Fatal(err)
			}
			if len(items) != 3 || items[0].Update == nil || items[2].Update == nil {
				t.Fatalf("transaction shape = %#v", items)
			}
			for name, update := range map[string]*types.Update{
				"rule": items[0].Update, "event": items[2].Update,
			} {
				expression := *update.UpdateExpression
				_, hasValue := update.ExpressionAttributeValues[":value"]
				if test.wantValue {
					if !strings.Contains(expression, "#last_value = :value") || !hasValue {
						t.Fatalf("%s sufficient update = %s, values = %#v", name, expression, update.ExpressionAttributeValues)
					}
				} else if !strings.Contains(expression, "REMOVE #last_value") || hasValue {
					t.Fatalf("%s indeterminate update = %s, values = %#v", name, expression, update.ExpressionAttributeValues)
				}
			}
		})
	}
}

func ruleItem() map[string]any {
	return map[string]any{
		"PK": "TENANT#tnt_1", "SK": "ALERT_RULE#rule_1", "tenant_id": "tnt_1", "rule_id": "rule_1",
		"name": "Low oxygen", "asset_id": "ast_1", "component_id": "cmp_1", "metric_key": "water.dissolved_oxygen",
		"operator": "<", "threshold": 5.0,
		"aggregation": "min", "window": "1m", "duration": "2m", "severity": "critical",
		"channels": []string{"email", "telegram"}, "cooldown_seconds": int64(1800), "enabled": true,
		"status": "active", "version": int64(2), "evaluation_revision": int64(3),
		"next_evaluation_at": "2026-07-15T12:00:45.000000000Z",
	}
}

func ruleItemWithLease() map[string]types.AttributeValue {
	item := ruleItem()
	item["lease_owner"] = "run_1"
	item["lease_epoch"] = int64(4)
	encoded, _ := attributevalue.MarshalMap(item)
	return encoded
}

func unmarshalItem(t *testing.T, item map[string]types.AttributeValue) map[string]any {
	t.Helper()
	var value map[string]any
	if err := attributevalue.UnmarshalMap(item, &value); err != nil {
		t.Fatal(err)
	}
	return value
}
