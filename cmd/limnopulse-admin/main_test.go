package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	alertdynamo "github.com/VINIClUS/limnopulse/internal/alertevaluator/dynamo"
	"github.com/VINIClUS/limnopulse/internal/workercmd"
	"github.com/VINIClUS/limnopulse/internal/workerproc"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeDynamo struct {
	queryOutput  *awssdk.QueryOutput
	queryError   error
	queryInputs  []*awssdk.QueryInput
	updateInputs []*awssdk.UpdateItemInput
}

func (client *fakeDynamo) Query(
	_ context.Context,
	input *awssdk.QueryInput,
	_ ...func(*awssdk.Options),
) (*awssdk.QueryOutput, error) {
	client.queryInputs = append(client.queryInputs, input)
	if client.queryError != nil {
		return nil, client.queryError
	}
	if client.queryOutput != nil {
		return client.queryOutput, nil
	}
	return &awssdk.QueryOutput{}, nil
}

func (client *fakeDynamo) UpdateItem(
	_ context.Context,
	input *awssdk.UpdateItemInput,
	_ ...func(*awssdk.Options),
) (*awssdk.UpdateItemOutput, error) {
	client.updateInputs = append(client.updateInputs, input)
	return &awssdk.UpdateItemOutput{}, nil
}

func (client *fakeDynamo) GetItem(context.Context, *awssdk.GetItemInput, ...func(*awssdk.Options)) (*awssdk.GetItemOutput, error) {
	return nil, errors.New("no backfill reads single items")
}

func (client *fakeDynamo) TransactWriteItems(context.Context, *awssdk.TransactWriteItemsInput, ...func(*awssdk.Options)) (*awssdk.TransactWriteItemsOutput, error) {
	return nil, errors.New("no backfill writes transactions")
}

func noEnvironment(string) (string, bool) { return "", false }

// fakeDependencies serves client to every command and counts how often one connected.
func fakeDependencies(output *bytes.Buffer, client *fakeDynamo, loadCalls *int) dependencies {
	return dependencies{
		Output: output, LookupEnv: noEnvironment,
		LoadDynamo: func(context.Context, workercmd.AWSLoader, string, string) (alertdynamo.Client, error) {
			*loadCalls++
			return client, nil
		},
	}
}

type decodedResult[S any] struct {
	Result           string         `json:"result"`
	ExitCode         int            `json:"exit_code"`
	ScopeCompleted   bool           `json:"scope_completed"`
	RetryRecommended bool           `json:"retry_recommended"`
	ErrorCategories  map[string]int `json:"error_categories"`
	Settings         []string       `json:"settings"`
	Summary          *S             `json:"summary"`
}

func decode[S any](t *testing.T, output *bytes.Buffer) decodedResult[S] {
	t.Helper()
	var result decodedResult[S]
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatalf("decode output: %v; output = %s", err, output.String())
	}
	return result
}

func item(t *testing.T, value map[string]any) map[string]types.AttributeValue {
	t.Helper()
	encoded, err := attributevalue.MarshalMap(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestAdminExits78OnAMissingOrUnknownCommand(t *testing.T) {
	for _, args := range [][]string{nil, {"run"}, {"backfill"}, {"worker"}, {"backfill-relay"}, {"backfill-telegram"}} {
		var output bytes.Buffer
		loadCalls := 0
		code := runMain(context.Background(), args, fakeDependencies(&output, &fakeDynamo{}, &loadCalls))
		result := decode[struct{}](t, &output)
		if code != workerproc.ExitConfiguration || loadCalls != 0 || result.ExitCode != code ||
			result.RetryRecommended || result.ErrorCategories["usage"] != 1 {
			t.Fatalf("args %v: exit=%d loads=%d result=%+v", args, code, loadCalls, result)
		}
	}
}

func TestAdminExits78WithoutCredentialsUnderSystemd(t *testing.T) {
	var output bytes.Buffer
	loadCalls := 0
	deps := fakeDependencies(&output, &fakeDynamo{}, &loadCalls)
	deps.LookupEnv = func(key string) (string, bool) {
		if key == workerproc.SupervisorEnv {
			return "kubernetes", true
		}
		return "", false
	}
	code := runMain(context.Background(), []string{"backfill-schedule", "--tenant", "private_tenant"}, deps)
	result := decode[struct{}](t, &output)
	if code != workerproc.ExitConfiguration || loadCalls != 0 || result.ErrorCategories["credentials"] != 1 {
		t.Fatalf("exit=%d loads=%d result=%+v", code, loadCalls, result)
	}
}

func TestLoadDynamoBuildsTheClientFromTheAWSLoader(t *testing.T) {
	var gotRegion, gotEndpoint string
	client, err := loadDynamo(context.Background(), func(_ context.Context, region, endpoint string) (aws.Config, error) {
		gotRegion, gotEndpoint = region, endpoint
		return aws.Config{Region: region}, nil
	}, "eu-west-1", "http://dynamodb:8000")
	if err != nil || client == nil || gotRegion != "eu-west-1" || gotEndpoint != "http://dynamodb:8000" {
		t.Fatalf("client=%v err=%v region=%q endpoint=%q", client, err, gotRegion, gotEndpoint)
	}
	if _, err := loadDynamo(context.Background(), func(context.Context, string, string) (aws.Config, error) {
		return aws.Config{}, errors.New("no profile")
	}, "eu-west-1", ""); err == nil {
		t.Fatal("expected the AWS load error")
	}
}

func TestBackfillResolvesRepeatedTenantFlagsInFirstSeenOrder(t *testing.T) {
	for _, command := range []string{"backfill-schedule", "backfill-active-alert-index"} {
		client := &fakeDynamo{}
		loadCalls := 0
		var output bytes.Buffer
		exitCode := runMain(context.Background(), []string{
			command, "--tenant", " tnt_2 ", "--tenant", "tnt_1", "--tenant", "tnt_2", "--tenant=tnt_3",
		}, fakeDependencies(&output, client, &loadCalls))
		if exitCode != 0 || loadCalls != 1 {
			t.Fatalf("%s: exit=%d loads=%d output=%s", command, exitCode, loadCalls, output.String())
		}
		var gotTenants []string
		for _, input := range client.queryInputs {
			var values map[string]string
			if err := attributevalue.UnmarshalMap(input.ExpressionAttributeValues, &values); err != nil {
				t.Fatal(err)
			}
			gotTenants = append(gotTenants, strings.TrimPrefix(values[":pk"], "TENANT#"))
			if input.Limit == nil || *input.Limit != 25 {
				t.Fatalf("%s: query limit = %#v, want 25", command, input.Limit)
			}
		}
		if want := []string{"tnt_2", "tnt_1", "tnt_3"}; !reflect.DeepEqual(gotTenants, want) {
			t.Fatalf("%s: tenant order = %v, want %v", command, gotTenants, want)
		}
		if strings.Contains(output.String(), "tnt_") {
			t.Fatalf("%s: output leaked identifiers: %s", command, output.String())
		}
	}
}

func TestBackfillExitCodesCoverConnectionFailures(t *testing.T) {
	tests := []struct {
		name         string
		loadError    error
		lookupEnv    func(string) (string, bool)
		wantExit     int
		wantCategory string
		wantSettings []string
	}{
		{
			name: "AWS load failure", loadError: errors.New("private credentials detail"),
			wantExit: workerproc.ExitFailure, wantCategory: "aws_configuration",
		},
		{
			name: "empty table configuration", lookupEnv: emptySetting("DYNAMODB_DOMAIN_TABLE"),
			wantExit: workerproc.ExitConfiguration, wantCategory: "configuration",
			wantSettings: []string{"DYNAMODB_DOMAIN_TABLE"},
		},
		{
			name: "empty region configuration", lookupEnv: emptySetting("AWS_REGION"),
			wantExit: workerproc.ExitConfiguration, wantCategory: "configuration",
			wantSettings: []string{"AWS_REGION"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			lookupEnv := test.lookupEnv
			if lookupEnv == nil {
				lookupEnv = noEnvironment
			}
			exitCode := runMain(context.Background(), []string{"backfill-schedule", "--tenant", "private_tenant"}, dependencies{
				Output: &output, LookupEnv: lookupEnv,
				LoadDynamo: func(context.Context, workercmd.AWSLoader, string, string) (alertdynamo.Client, error) {
					return &fakeDynamo{}, test.loadError
				},
			})
			result := decode[struct{}](t, &output)
			if exitCode != test.wantExit || result.ExitCode != test.wantExit || result.Result != "fatal_failure" ||
				result.ErrorCategories[test.wantCategory] != 1 || len(result.ErrorCategories) != 1 ||
				!reflect.DeepEqual(result.Settings, test.wantSettings) || strings.Contains(output.String(), "private") {
				t.Fatalf("exit=%d output=%s", exitCode, output.String())
			}
		})
	}
}

func alertRule(t *testing.T, id string, enabled bool) map[string]types.AttributeValue {
	return item(t, map[string]any{
		"PK": "TENANT#private_tenant", "SK": "ALERT_RULE#" + id, "rule_id": id,
		"enabled": enabled, "status": "active",
	})
}

func TestBackfillScheduleCountsDryRunAndWritesOnApply(t *testing.T) {
	for _, apply := range []bool{false, true} {
		client := &fakeDynamo{queryOutput: &awssdk.QueryOutput{Items: []map[string]types.AttributeValue{
			alertRule(t, "private_rule", true), alertRule(t, "private_disabled", false),
		}}}
		args := []string{"backfill-schedule", "--tenant=private_tenant", "--evaluation-time=2026-07-15T12:00:00Z"}
		if apply {
			args = append(args, "--apply")
		}
		var output bytes.Buffer
		loadCalls := 0
		code := runMain(context.Background(), args, fakeDependencies(&output, client, &loadCalls))
		result := decode[alertdynamo.BackfillSummary](t, &output)
		wantUpdates := 0
		if apply {
			wantUpdates = 1
		}
		if code != 0 || result.Result != "success" || !result.ScopeCompleted || result.Summary == nil ||
			result.Summary.Queried != 2 || result.Summary.Eligible != 1 || result.Summary.Updated != wantUpdates ||
			len(client.updateInputs) != wantUpdates || result.Summary.DryRun == apply ||
			!result.Summary.EvaluationTime.Equal(time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)) {
			t.Fatalf("apply=%t exit=%d result=%+v summary=%+v", apply, code, result, result.Summary)
		}
		if strings.Contains(output.String(), "private_") {
			t.Fatalf("summary leaked identifiers: %s", output.String())
		}
	}
}

func TestBackfillScheduleReportsAQueryFailureWithoutItsDetail(t *testing.T) {
	var output bytes.Buffer
	loadCalls := 0
	code := runMain(context.Background(), []string{"backfill-schedule", "--tenant=private_tenant"},
		fakeDependencies(&output, &fakeDynamo{queryError: errors.New("private query detail")}, &loadCalls))
	result := decode[alertdynamo.BackfillSummary](t, &output)
	if code != workerproc.ExitFailure || result.Result != "fatal_failure" || !result.RetryRecommended ||
		result.ErrorCategories["query_failure"] != 1 || strings.Contains(output.String(), "private_") ||
		strings.Contains(output.String(), "private query detail") {
		t.Fatalf("exit=%d output=%s", code, output.String())
	}
}

func TestAlertBackfillsExit78OnInvalidScopeOrFlagsBeforeAWS(t *testing.T) {
	for _, test := range []struct {
		args     []string
		category string
		setting  string
	}{
		{args: []string{"backfill-schedule"}, category: "tenant_scope"},
		{args: []string{"backfill-schedule", "--tenant= "}, category: "tenant_scope"},
		{args: []string{"backfill-schedule", "--tenant=private\x00tenant"}, category: "tenant_scope"},
		{args: []string{"backfill-schedule", "--tenant=private_a", "--evaluation-time=yesterday"}, category: "configuration", setting: "evaluation-time"},
		{args: []string{"backfill-schedule", "--tenant=private_a", "--page-size=0"}, category: "configuration", setting: "page-size"},
		{args: []string{"backfill-schedule", "--tenant=private_a", "--page-size=2147483648"}, category: "configuration", setting: "page-size"},
		{args: []string{"backfill-schedule", "--tenant=private_a", "--tenant-file=tenants.txt"}, category: "configuration", setting: "tenant-file"},
		{args: []string{"backfill-schedule", "--tenant=private_a", "extra"}, category: "configuration"},
		{args: []string{"backfill-active-alert-index"}, category: "tenant_scope"},
		{args: []string{"backfill-active-alert-index", "--tenant-id=private_a", "--limit=-1"}, category: "configuration", setting: "limit"},
		{args: []string{"backfill-active-alert-index", "--tenant-id=private_a", "--page-size=0"}, category: "configuration", setting: "page-size"},
	} {
		var output bytes.Buffer
		loadCalls := 0
		code := runMain(context.Background(), test.args, fakeDependencies(&output, &fakeDynamo{}, &loadCalls))
		result := decode[alertdynamo.BackfillSummary](t, &output)
		if code != workerproc.ExitConfiguration || loadCalls != 0 || result.ErrorCategories[test.category] != 1 ||
			result.RetryRecommended || result.ScopeCompleted || strings.Contains(output.String(), "private") ||
			(test.setting != "" && !slices.Contains(result.Settings, test.setting)) {
			t.Fatalf("args %v: exit=%d loads=%d result=%+v", test.args, code, loadCalls, result)
		}
	}
}

func activeEvent(t *testing.T, id string) map[string]types.AttributeValue {
	return item(t, map[string]any{
		"PK": "TENANT#private_tenant", "SK": "ALERT_EVENT#" + id, "event_id": id,
		"tenant_id": "private_tenant", "status": "open", "opened_at": "2026-07-15T12:00:00.000000000Z",
	})
}

func TestBackfillActiveAlertIndexAcceptsTheTenantIDAliasAndApplies(t *testing.T) {
	client := &fakeDynamo{queryOutput: &awssdk.QueryOutput{Items: []map[string]types.AttributeValue{
		activeEvent(t, "private_1"), activeEvent(t, "private_2"),
	}}}
	var output bytes.Buffer
	loadCalls := 0
	code := runMain(context.Background(), []string{"backfill-active-alert-index", "--tenant-id", "private_tenant", "--apply"},
		fakeDependencies(&output, client, &loadCalls))
	result := decode[alertdynamo.BackfillSummary](t, &output)
	if code != 0 || !result.ScopeCompleted || result.Summary == nil || result.Summary.AlertEventsUpdated != 2 ||
		len(client.updateInputs) != 2 || strings.Contains(output.String(), "private_") {
		t.Fatalf("exit=%d result=%+v output=%s", code, result, output.String())
	}
}

func TestBackfillActiveAlertIndexReportsALimitedBatchAsNotCompleted(t *testing.T) {
	client := &fakeDynamo{queryOutput: &awssdk.QueryOutput{Items: []map[string]types.AttributeValue{
		activeEvent(t, "private_1"), activeEvent(t, "private_2"),
	}}}
	var output bytes.Buffer
	loadCalls := 0
	code := runMain(context.Background(), []string{"backfill-active-alert-index", "--tenant=private_tenant", "--limit=1"},
		fakeDependencies(&output, client, &loadCalls))
	result := decode[alertdynamo.BackfillSummary](t, &output)
	if code != 0 || result.Result != "success" || result.ScopeCompleted || result.Summary == nil ||
		result.Summary.AlertEventsEligible != 1 || len(client.updateInputs) != 0 {
		t.Fatalf("exit=%d result=%+v", code, result)
	}
}

func TestAdminPrintsACommandsUsageAndExits0OnHelp(t *testing.T) {
	for _, test := range []struct{ command, flag string }{
		{"backfill-schedule", "-evaluation-time"},
		{"backfill-active-alert-index", "-tenant-id"},
	} {
		var output bytes.Buffer
		loadCalls := 0
		code := runMain(context.Background(), []string{test.command, "-h"}, fakeDependencies(&output, &fakeDynamo{}, &loadCalls))
		if code != 0 || loadCalls != 0 || !strings.Contains(output.String(), test.flag) ||
			!strings.HasPrefix(output.String(), "Usage of limnopulse-admin "+test.command+":") {
			t.Fatalf("%s: exit=%d loads=%d output=%s", test.command, code, loadCalls, output.String())
		}
	}
}

// emptySetting is an environment that sets key, and only key, to the empty string.
func emptySetting(key string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		return "", name == key
	}
}
