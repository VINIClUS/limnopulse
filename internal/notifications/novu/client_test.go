package novu

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/VINIClUS/limnopulse/internal/notifications"
)

const testKey = "test-novu-key"

type contractVector struct {
	Name  string `json:"name"`
	Input struct {
		TenantID      string    `json:"tenant_id"`
		RecipientID   string    `json:"recipient_id"`
		EventID       string    `json:"event_id"`
		Kind          string    `json:"kind"`
		Severity      string    `json:"severity"`
		RuleName      string    `json:"rule_name"`
		AssetID       string    `json:"asset_id"`
		ComponentID   string    `json:"component_id"`
		MetricKey     string    `json:"metric_key"`
		Operator      string    `json:"operator"`
		Threshold     float64   `json:"threshold"`
		ObservedValue *float64  `json:"observed_value"`
		WindowStart   time.Time `json:"window_start"`
		WindowEnd     time.Time `json:"window_end"`
		WebURL        string    `json:"web_url"`
	} `json:"input"`
	Trigger any `json:"trigger"`
}

type contract struct {
	Vectors     []contractVector `json:"vectors"`
	RunOutcomes []struct {
		Name        string                   `json:"name"`
		JobStatuses []string                 `json:"job_statuses"`
		Outcome     notifications.RunOutcome `json:"outcome"`
		FailedSteps int                      `json:"failed_steps"`
	} `json:"run_outcomes"`
}

func loadContract(t *testing.T) contract {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "notification_handoff_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var loaded contract
	if err := json.Unmarshal(data, &loaded); err != nil {
		t.Fatal(err)
	}
	if len(loaded.Vectors) == 0 || len(loaded.RunOutcomes) == 0 {
		t.Fatal("the contract has no vectors")
	}
	return loaded
}

func (vector contractVector) handoff(t *testing.T) notifications.Handoff {
	t.Helper()
	input := vector.Input
	handoff, err := notifications.NewHandoff(notifications.AlertSource{
		TenantID: input.TenantID, RecipientID: input.RecipientID, EventID: input.EventID,
		Kind: notifications.NotificationKind(input.Kind), Severity: notifications.Severity(input.Severity),
		RuleName: input.RuleName, AssetID: input.AssetID, ComponentID: input.ComponentID,
		MetricKey: input.MetricKey, Operator: input.Operator, Threshold: input.Threshold,
		ObservedValue: input.ObservedValue, WindowStart: input.WindowStart, WindowEnd: input.WindowEnd,
	}, notifications.WebLinks{BaseURL: input.WebURL})
	if err != nil {
		t.Fatal(err)
	}
	return handoff
}

func serve(t *testing.T, timeout time.Duration, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL+"/", testKey, timeout)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func answer(t *testing.T, status int, body string) *Client {
	t.Helper()
	return serve(t, 5*time.Second, func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(status)
		_, _ = io.WriteString(response, body)
	})
}

func TestTriggerSendsExactlyTheSharedVectors(t *testing.T) {
	for _, vector := range loadContract(t).Vectors {
		t.Run(vector.Name, func(t *testing.T) {
			var sent any
			client := serve(t, 5*time.Second, func(response http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost || request.URL.Path != "/v1/events/trigger" ||
					request.Header.Get("Authorization") != "ApiKey "+testKey ||
					request.Header.Get("Content-Type") != "application/json" ||
					request.Header.Get("Idempotency-Key") != "" {
					t.Errorf("request = %s %s %v", request.Method, request.URL, request.Header)
				}
				if err := json.NewDecoder(request.Body).Decode(&sent); err != nil {
					t.Error(err)
				}
				response.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(response, `{"data":{"acknowledged":true,"status":"processed"}}`)
			})
			if err := client.Trigger(context.Background(), vector.handoff(t)); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(sent, vector.Trigger) {
				t.Fatalf("sent %v, want %v", sent, vector.Trigger)
			}
		})
	}
}

func TestTriggerClassifiesEveryAnswer(t *testing.T) {
	handoff := loadContract(t).Vectors[0].handoff(t)
	for name, scenario := range map[string]struct {
		status int
		body   string
		want   notifications.HandoffErrorClass
	}{
		"invalid payload":     {http.StatusBadRequest, `{}`, notifications.HandoffErrorPermanent},
		"unknown workflow":    {http.StatusUnprocessableEntity, `{"message":"workflow_not_found"}`, notifications.HandoffErrorPermanent},
		"invalid key":         {http.StatusUnauthorized, `{}`, notifications.HandoffErrorRetryable},
		"quota":               {http.StatusPaymentRequired, `{}`, notifications.HandoffErrorRetryable},
		"forbidden":           {http.StatusForbidden, `{}`, notifications.HandoffErrorRetryable},
		"rate limited":        {http.StatusTooManyRequests, `{}`, notifications.HandoffErrorRetryable},
		"request timeout":     {http.StatusRequestTimeout, `{}`, notifications.HandoffErrorAmbiguous},
		"conflict":            {http.StatusConflict, `{}`, notifications.HandoffErrorAmbiguous},
		"server error":        {http.StatusInternalServerError, `{}`, notifications.HandoffErrorAmbiguous},
		"unavailable":         {http.StatusServiceUnavailable, `{}`, notifications.HandoffErrorAmbiguous},
		"redirect":            {http.StatusFound, ``, notifications.HandoffErrorAmbiguous},
		"inactive workflow":   {http.StatusCreated, `{"data":{"status":"trigger_not_active"}}`, notifications.HandoffErrorPermanent},
		"unrecognized status": {http.StatusCreated, `{"data":{"status":"queued"}}`, notifications.HandoffErrorAmbiguous},
		"missing status":      {http.StatusCreated, `{}`, notifications.HandoffErrorAmbiguous},
		"malformed body":      {http.StatusCreated, `<html>`, notifications.HandoffErrorAmbiguous},
	} {
		t.Run(name, func(t *testing.T) {
			err := answer(t, scenario.status, scenario.body).Trigger(context.Background(), handoff)
			if err == nil {
				t.Fatal("the trigger succeeded")
			}
			if class, _ := notifications.ClassifyHandoffError(err); class != scenario.want {
				t.Fatalf("%v is %q, want %q", err, class, scenario.want)
			}
		})
	}
}

func TestATimeoutIsAmbiguousAndLeaksNothing(t *testing.T) {
	release := make(chan struct{})
	client := serve(t, 30*time.Millisecond, func(_ http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		<-release
	})
	defer close(release)

	err := client.Trigger(context.Background(), loadContract(t).Vectors[0].handoff(t))

	if class, _ := notifications.ClassifyHandoffError(err); err == nil || class != notifications.HandoffErrorAmbiguous {
		t.Fatalf("error = %v", err)
	}
	if strings.Contains(err.Error(), testKey) || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("error exposes the request: %v", err)
	}
}

func TestRetryAfterIsReadAsSecondsOrDateAndStaysBounded(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	for header, want := range map[string]time.Duration{
		"":                              0,
		"soon":                          0,
		"-5":                            0,
		"30":                            30 * time.Second,
		"999999999":                     notifications.HandoffHorizon,
		"Wed, 23 Dec 2026 12:02:00 GMT": 2 * time.Minute,
		"Wed, 23 Dec 2026 11:00:00 GMT": 0,
	} {
		if got := retryAfter(header, now); got != want {
			t.Errorf("retryAfter(%q) = %s, want %s", header, got, want)
		}
	}
	client := serve(t, 5*time.Second, func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Retry-After", "90")
		response.WriteHeader(http.StatusTooManyRequests)
	})
	err := client.Trigger(context.Background(), loadContract(t).Vectors[0].handoff(t))
	if _, wait := notifications.ClassifyHandoffError(err); wait != 90*time.Second {
		t.Fatalf("wait = %s", wait)
	}
}

func TestLookupReportsAnAbsentRun(t *testing.T) {
	client := serve(t, 5*time.Second, func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != "/v1/notifications" ||
			request.URL.Query().Get("transactionId") != "del_1" ||
			request.Header.Get("Authorization") != "ApiKey "+testKey {
			t.Errorf("request = %s %s", request.Method, request.URL)
		}
		_, _ = io.WriteString(response, `{"page":0,"data":[]}`)
	})
	if run, found, err := client.LookupRun(context.Background(), "del_1"); err != nil || found {
		t.Fatalf("run = %+v, %t, %v", run, found, err)
	}
}

func TestLookupReadsChannelJobsAndIgnoresTheTriggerJob(t *testing.T) {
	body := `{"data":[
		{"transactionId":"del_other","jobs":[{"type":"in_app","status":"failed"}]},
		{"transactionId":"del_1","jobs":[
			{"type":"trigger","status":"completed"},{"type":"in_app","status":"completed"},
			{"type":"email","status":"failed"},{"type":"chat","status":"canceled"}]}]}`
	run, found, err := answer(t, http.StatusOK, body).LookupRun(context.Background(), "del_1")
	if err != nil || !found || run != (notifications.Run{Outcome: notifications.RunOutcomeConfirmed, FailedSteps: 1}) {
		t.Fatalf("run = %+v, %t, %v", run, found, err)
	}
	onlyTrigger := `{"data":[{"transactionId":"del_1","jobs":[{"type":"trigger","status":"completed"}]}]}`
	run, found, err = answer(t, http.StatusOK, onlyTrigger).LookupRun(context.Background(), "del_1")
	if err != nil || !found || run.Outcome != notifications.RunOutcomeProcessing {
		t.Fatalf("run without channel jobs = %+v, %t, %v", run, found, err)
	}
}

func TestLookupFailuresNeverReadAsAnAbsentRun(t *testing.T) {
	for name, client := range map[string]*Client{
		"server error":   answer(t, http.StatusBadGateway, `{}`),
		"rate limited":   answer(t, http.StatusTooManyRequests, `{}`),
		"malformed body": answer(t, http.StatusOK, `not json`),
		"missing list":   answer(t, http.StatusOK, `{}`),
	} {
		if run, found, err := client.LookupRun(context.Background(), "del_1"); err == nil || found {
			t.Errorf("%s: run = %+v, %t, %v", name, run, found, err)
		}
	}
}

func TestRunOutcomesMatchTheSharedVectors(t *testing.T) {
	for _, vector := range loadContract(t).RunOutcomes {
		want := notifications.Run{Outcome: vector.Outcome, FailedSteps: vector.FailedSteps}
		if got := summarizeRun(vector.JobStatuses); got != want {
			t.Errorf("%s: %+v, want %+v", vector.Name, got, want)
		}
	}
}

func TestRunSummariesDoNotDependOnStepOrder(t *testing.T) {
	statuses := rapid.SampledFrom([]string{"completed", "skipped", "failed", "canceled", "pending", "delayed", "new"})
	rapid.Check(t, func(t *rapid.T) {
		jobs := rapid.SliceOfN(statuses, 0, 6).Draw(t, "jobs")
		run := summarizeRun(jobs)
		if shuffled := rapid.Permutation(jobs).Draw(t, "shuffled"); summarizeRun(shuffled) != run {
			t.Fatalf("%v and %v disagree", jobs, shuffled)
		}
		if run.Outcome == notifications.RunOutcomeProcessing && run.FailedSteps != 0 {
			t.Fatalf("a running run reports failures: %+v", run)
		}
	})
}

func TestDuplicateRunsKeepTheMostAdvancedOutcome(t *testing.T) {
	outcomes := []notifications.Run{
		{Outcome: notifications.RunOutcomeFailed, FailedSteps: 3},
		{Outcome: notifications.RunOutcomeProcessing},
		{Outcome: notifications.RunOutcomeConfirmed, FailedSteps: 1},
	}
	rapid.Check(t, func(t *rapid.T) {
		order := rapid.Permutation(outcomes).Draw(t, "order")
		if got := combineRuns(order); got != outcomes[2] {
			t.Fatalf("combined %+v from %+v", got, order)
		}
	})
	if got := combineRuns(outcomes[:2]); got != outcomes[1] {
		t.Fatalf("combined %+v", got)
	}
}

func TestClientNeedsItsConfiguration(t *testing.T) {
	for _, input := range []struct {
		base, key string
		timeout   time.Duration
	}{{"", testKey, time.Second}, {"https://example.test", "", time.Second}, {"https://example.test", testKey, 0}} {
		if _, err := NewClient(input.base, input.key, input.timeout); err == nil {
			t.Errorf("accepted %+v", input)
		}
	}
	client, err := NewClient("https://example.test", testKey, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = client.LookupRun(ctx, "del_1")
	var handoff *notifications.HandoffError
	if !errors.As(err, &handoff) || handoff.Class != notifications.HandoffErrorAmbiguous {
		t.Fatalf("cancelled lookup = %v", err)
	}
}
