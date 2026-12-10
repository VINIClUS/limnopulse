package workermonitor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
)

var testNow = time.Date(2026, 11, 1, 12, 0, 30, 0, time.UTC)

type fakeWorkloads struct {
	states  map[string]WorkloadState
	err     error
	queried []string
}

func (fake *fakeWorkloads) State(_ context.Context, kind, name string) (WorkloadState, error) {
	fake.queried = append(fake.queried, kind+"/"+name)
	return fake.states[name], fake.err
}

type fakeCloudWatch struct {
	inputs []*cloudwatch.PutMetricDataInput
	err    error
}

func (fake *fakeCloudWatch) PutMetricData(_ context.Context, input *cloudwatch.PutMetricDataInput, _ ...func(*cloudwatch.Options)) (*cloudwatch.PutMetricDataOutput, error) {
	fake.inputs = append(fake.inputs, input)
	if fake.err != nil {
		return nil, fake.err
	}
	return &cloudwatch.PutMetricDataOutput{}, nil
}

func (fake *fakeCloudWatch) published(t *testing.T) map[string]float64 {
	t.Helper()
	values := make(map[string]float64)
	if len(fake.inputs) == 0 {
		return values
	}
	if len(fake.inputs) > 1 {
		t.Fatalf("PutMetricData called %d times, want once", len(fake.inputs))
	}
	for _, datum := range fake.inputs[0].MetricData {
		if len(datum.Dimensions) != 1 {
			t.Fatalf("datum dimensions = %+v, want only the role", datum.Dimensions)
		}
		values[aws.ToString(datum.Dimensions[0].Value)] = aws.ToFloat64(datum.Value)
	}
	return values
}

func cronJob(suspended bool, lastSuccess time.Time) WorkloadState {
	return WorkloadState{Found: true, Suspended: suspended, LastSuccess: lastSuccess}
}

func withRun(state WorkloadState, run RunOutcome) WorkloadState {
	state.LatestRun = run
	return state
}

func deployment(desired, available int) WorkloadState {
	return WorkloadState{Found: true, DesiredReplicas: desired, AvailableReplicas: available}
}

func runMonitor(t *testing.T, states map[string]WorkloadState) (*fakeWorkloads, *fakeCloudWatch, Summary, error) {
	t.Helper()
	table, err := EmbeddedTable()
	if err != nil {
		t.Fatal(err)
	}
	workloads := &fakeWorkloads{states: states}
	publisher := &fakeCloudWatch{}
	summary, err := Monitor{Workloads: workloads, Publisher: publisher, Now: func() time.Time { return testNow }}.Run(context.Background(), table)
	return workloads, publisher, summary, err
}

func TestMonitorPublishesHealthForEnabledRolesOnly(t *testing.T) {
	ago := func(seconds int) time.Time { return testNow.Add(-time.Duration(seconds) * time.Second) }
	cases := []struct {
		name   string
		states map[string]WorkloadState
		want   map[string]float64
	}{
		{"nothing installed", nil, map[string]float64{}},
		{"everything suspended or scaled to zero", map[string]WorkloadState{
			"alert-evaluator": cronJob(true, ago(10)), "notification-relay": cronJob(true, ago(10)),
			"worker-monitor": cronJob(true, ago(10)), "email-worker": deployment(0, 0),
			"ses-feedback-worker": deployment(0, 0), "telegram-worker": deployment(0, 0),
		}, map[string]float64{}},
		{"fresh cronjob and available deployment", map[string]WorkloadState{
			"alert-evaluator": cronJob(false, ago(61)), "email-worker": deployment(1, 1),
		}, map[string]float64{"alert-evaluator": 1, "email-worker": 1}},
		{"stale cronjob", map[string]WorkloadState{
			"alert-evaluator": cronJob(false, ago(181)),
		}, map[string]float64{"alert-evaluator": 0}},
		{"cronjob at the stale boundary", map[string]WorkloadState{
			"alert-evaluator": cronJob(false, ago(180)),
		}, map[string]float64{"alert-evaluator": 1}},
		{"cronjob without a success", map[string]WorkloadState{
			"notification-relay": cronJob(false, time.Time{}),
		}, map[string]float64{"notification-relay": 0}},
		{"cronjob success ahead of the clock", map[string]WorkloadState{
			"notification-relay": cronJob(false, testNow.Add(time.Minute)),
		}, map[string]float64{"notification-relay": 0}},
		{"latest run failed after an earlier success", map[string]WorkloadState{
			"alert-evaluator": withRun(cronJob(false, ago(61)), RunFailed),
		}, map[string]float64{"alert-evaluator": 0}},
		{"latest run partial after an earlier success", map[string]WorkloadState{
			"notification-relay": withRun(cronJob(false, ago(30)), RunFailed),
		}, map[string]float64{"notification-relay": 0}},
		{"latest run succeeded", map[string]WorkloadState{
			"alert-evaluator": withRun(cronJob(false, ago(61)), RunSucceeded),
		}, map[string]float64{"alert-evaluator": 1}},
		{"deployment with no available replica", map[string]WorkloadState{
			"telegram-worker": deployment(1, 0),
		}, map[string]float64{"telegram-worker": 0}},
		{"the monitor reports itself healthy without a success", map[string]WorkloadState{
			"worker-monitor": cronJob(false, time.Time{}),
		}, map[string]float64{"worker-monitor": 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, publisher, summary, err := runMonitor(t, tc.states)
			if err != nil {
				t.Fatal(err)
			}
			got := publisher.published(t)
			if len(got) != len(tc.want) || summary.Published != len(tc.want) {
				t.Fatalf("published %v (%d), want %v", got, summary.Published, tc.want)
			}
			for role, value := range tc.want {
				if got[role] != value {
					t.Errorf("%s = %v, want %v", role, got[role], value)
				}
			}
		})
	}
}

func TestMonitorQueriesOnlyRolesWithWorkloadHealth(t *testing.T) {
	workloads, _, _, err := runMonitor(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"CronJob/alert-evaluator", "CronJob/notification-relay", "Deployment/email-worker",
		"Deployment/ses-feedback-worker", "Deployment/telegram-worker", "CronJob/worker-monitor",
	}
	if len(workloads.queried) != len(want) {
		t.Fatalf("queried %v, want %v", workloads.queried, want)
	}
	for index, query := range want {
		if workloads.queried[index] != query {
			t.Fatalf("queried %v, want %v", workloads.queried, want)
		}
	}
}

func TestMonitorPublishesUnderTheTableNames(t *testing.T) {
	_, publisher, _, err := runMonitor(t, map[string]WorkloadState{"email-worker": deployment(1, 1)})
	if err != nil {
		t.Fatal(err)
	}
	input := publisher.inputs[0]
	datum := input.MetricData[0]
	if aws.ToString(input.Namespace) != "Limnopulse/Workers" || aws.ToString(datum.MetricName) != "UnitHealthy" ||
		aws.ToString(datum.Dimensions[0].Name) != "Role" {
		t.Fatalf("namespace %q metric %q dimension %q", aws.ToString(input.Namespace), aws.ToString(datum.MetricName), aws.ToString(datum.Dimensions[0].Name))
	}
	if !aws.ToTime(datum.Timestamp).Equal(testNow) {
		t.Fatalf("timestamp %v", aws.ToTime(datum.Timestamp))
	}
}

func TestMonitorPublishesNothingWhenAQueryFails(t *testing.T) {
	table, _ := EmbeddedTable()
	publisher := &fakeCloudWatch{}
	_, err := Monitor{Workloads: &fakeWorkloads{err: errors.New("api down")}, Publisher: publisher, Now: time.Now}.Run(context.Background(), table)
	if err == nil || len(publisher.inputs) != 0 {
		t.Fatalf("err %v, calls %d", err, len(publisher.inputs))
	}
}

func TestMonitorReportsAFailedPublishAsARuntimeFailure(t *testing.T) {
	table, _ := EmbeddedTable()
	publisher := &fakeCloudWatch{err: errors.New("throttled")}
	workloads := &fakeWorkloads{states: map[string]WorkloadState{"email-worker": deployment(1, 1)}}
	summary, err := Monitor{Workloads: workloads, Publisher: publisher, Now: time.Now}.Run(context.Background(), table)
	if err == nil || summary.Published != 0 {
		t.Fatalf("err %v published %d", err, summary.Published)
	}
}
