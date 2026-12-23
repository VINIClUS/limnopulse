package compose

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awscloudwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
)

type refusingHTTPClient struct{ calls atomic.Int32 }

func (client *refusingHTTPClient) Do(*http.Request) (*http.Response, error) {
	client.calls.Add(1)
	return nil, errors.New("connection refused")
}

func relayConfig(t *testing.T, appEnv string) relayconfig.RunConfig {
	t.Helper()
	values := map[string]string{
		"AWS_REGION": "us-east-1", "DYNAMODB_DOMAIN_TABLE": "domain",
		"DYNAMODB_ENDPOINT_URL": "http://dynamodb.test",
		"LIMNOPULSE_WEB_URL":    "https://app.example.com", "NOVU_SECRET_KEY": "key",
		"APP_ENV": appEnv, "NOTIFICATION_HANDOFF_ENABLED": "true",
	}
	config, err := relayconfig.Load(nil, func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	config.BudgetStartedAt = &started
	return config
}

func refusingLoader(client *refusingHTTPClient, endpoints *[]string) func(context.Context, string, string) (aws.Config, error) {
	return func(_ context.Context, region, endpoint string) (aws.Config, error) {
		*endpoints = append(*endpoints, endpoint)
		config := aws.Config{
			Region: region, HTTPClient: client, Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer: func() aws.Retryer { return aws.NopRetryer{} },
		}
		if endpoint != "" {
			config.BaseEndpoint = aws.String(endpoint)
		}
		return config, nil
	}
}

func TestAFailedDiscoveryPublishesNoBacklog(t *testing.T) {
	for appEnv, wantEndpoints := range map[string][]string{
		"local": {"http://dynamodb.test"}, "prod": {"http://dynamodb.test", ""},
	} {
		t.Run(appEnv, func(t *testing.T) {
			config := relayConfig(t, appEnv)
			config.OTLPEndpoint = "http://127.0.0.1:9"
			config.OTLPFlushTimeout = 200 * time.Millisecond
			client := &refusingHTTPClient{}
			var endpoints []string
			summary, err := Run(context.Background(), config, refusingLoader(client, &endpoints))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(endpoints, wantEndpoints) || client.calls.Load() == 0 {
				t.Fatalf("endpoints = %q, calls = %d", endpoints, client.calls.Load())
			}
			if summary.ExitCode != relay.ExitFatal || summary.ErrorCategories["discovery"] != 1 ||
				summary.TelemetryExportError != "export_failed" || summary.BacklogMeasured || summary.MetricPublishError != "" {
				t.Fatalf("summary = %#v", summary)
			}
		})
	}
}

type deniedMetrics struct{}

func (deniedMetrics) PutMetricData(
	context.Context, *awscloudwatch.PutMetricDataInput, ...func(*awscloudwatch.Options),
) (*awscloudwatch.PutMetricDataOutput, error) {
	return nil, errors.New("denied")
}

func TestTheRunnerReportsLossesWheneverMetricsAreEnabled(t *testing.T) {
	config := relayConfig(t, "prod")
	runner := buildRunner(config, aws.Config{}, deniedMetrics{}, nil)
	if runner.Losses == nil || runner.Losses.ReportLoss(context.Background(), relay.Loss{Failed: 1}) == nil {
		t.Fatal("a hosted relay does not report its losses")
	}
	if buildRunner(config, aws.Config{}, nil, nil).Losses != nil {
		t.Fatal("a local relay reports losses")
	}
}

func TestAFailedPublishMakesASuccessfulRunPartial(t *testing.T) {
	summary := relay.RunSummary{Result: "success", BacklogMeasured: true}
	publishMetrics(context.Background(), deniedMetrics{}, time.Second, &summary)
	if summary.ExitCode != relay.ExitPartial || summary.Result != "partial_failure" || summary.MetricPublishError == "" {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestRunReturnsTheLoaderError(t *testing.T) {
	for failAt := 1; failAt <= 2; failAt++ {
		calls := 0
		_, err := Run(context.Background(), relayConfig(t, "prod"), func(context.Context, string, string) (aws.Config, error) {
			calls++
			if calls == failAt {
				return aws.Config{}, errors.New("no region")
			}
			return aws.Config{}, nil
		})
		if err == nil || calls != failAt {
			t.Fatalf("fail at %d: err=%v calls=%d", failAt, err, calls)
		}
	}
}

func TestTelemetryFlushContextOutlivesTheRun(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()
	flushCtx, cancel := TelemetryFlushContext(parent, 2*time.Second)
	defer cancel()
	if flushCtx.Err() != nil {
		t.Fatalf("flush context inherited the cancellation: %v", flushCtx.Err())
	}
	if deadline, ok := flushCtx.Deadline(); !ok || time.Until(deadline) > 2*time.Second {
		t.Fatalf("deadline = %s, %t", deadline, ok)
	}
}
