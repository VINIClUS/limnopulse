// Package compose builds the notification relay (ADR-020 notification-relay) from its run
// configuration: the outbox store, the notification provider and the run's telemetry. The relay
// stays a one-shot; its leases, fencing and conditional writes live in relay/dynamo.
package compose

import (
	"context"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications/novu"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	relaycloudwatch "github.com/VINIClUS/limnopulse/internal/notifications/relay/cloudwatch"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
	relaydynamo "github.com/VINIClUS/limnopulse/internal/notifications/relay/dynamo"
	relaytelemetry "github.com/VINIClUS/limnopulse/internal/notifications/relay/telemetry"
	"github.com/VINIClUS/limnopulse/internal/workercmd"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscloudwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func Run(ctx context.Context, config relayconfig.RunConfig, load workercmd.AWSLoader) (relay.RunSummary, error) {
	dynamoConfig, err := load(ctx, config.AWSRegion, config.DynamoDBEndpoint)
	if err != nil {
		return relay.RunSummary{}, err
	}
	var metrics relaycloudwatch.Client
	if config.Hosted() {
		metricsConfig, err := load(ctx, config.AWSRegion, "")
		if err != nil {
			return relay.RunSummary{}, err
		}
		metrics = awscloudwatch.NewFromConfig(metricsConfig)
	}
	courier, err := novu.NewClient(config.NovuBaseURL, config.NovuSecretKey, config.RequestTimeout)
	if err != nil {
		return relay.RunSummary{}, err
	}
	runner := buildRunner(config, dynamoConfig, metrics, courier)
	summary := runner.Run(ctx, config)
	publishMetrics(ctx, metrics, config.MetricPublishTimeout, &summary)
	flushCtx, cancel := TelemetryFlushContext(ctx, config.OTLPFlushTimeout)
	defer cancel()
	recorder, metricsErr := relaytelemetry.New(flushCtx, config.OTLPEndpoint)
	if metricsErr != nil {
		summary.TelemetryExportError = "initialization_failed"
		return summary, nil
	}
	if recorder != nil {
		recorder.Record(flushCtx, summary)
		if err := recorder.Shutdown(flushCtx); err != nil {
			summary.TelemetryExportError = "export_failed"
		}
	}
	return summary, nil
}

func buildRunner(
	config relayconfig.RunConfig,
	dynamoConfig aws.Config,
	metrics relaycloudwatch.Client,
	courier relay.Courier,
) relay.Runner {
	var losses relay.LossReporter
	if metrics != nil {
		losses = relaycloudwatch.LossReporter{Client: metrics}
	}
	return relay.Runner{
		Store: relaydynamo.Store{
			Table: config.DynamoDBTable, Client: awsdynamodb.NewFromConfig(dynamoConfig), Links: config.WebLinks,
		},
		Courier: courier,
		Losses:  losses,
	}
}

func publishMetrics(
	ctx context.Context,
	client relaycloudwatch.Client,
	timeout time.Duration,
	summary *relay.RunSummary,
) {
	if client == nil || !summary.BacklogMeasured {
		return
	}
	publishCtx, cancel := TelemetryFlushContext(ctx, timeout)
	defer cancel()
	if err := relaycloudwatch.PublishBacklog(publishCtx, client, *summary); err != nil {
		summary.MetricPublishError = "publish_failed"
		if summary.ExitCode == relay.ExitSuccess {
			summary.ExitCode = relay.ExitPartial
			summary.Result = "partial_failure"
		}
	}
}

// TelemetryFlushContext gives the telemetry flush its own budget: the run's deadline has
// usually passed by then.
func TelemetryFlushContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}
