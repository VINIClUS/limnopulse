package cloudwatch

import (
	"context"
	"fmt"

	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscloudwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
)

const (
	Namespace = "Limnopulse/Workers"
	Role      = "notification-relay"
)

type Client interface {
	PutMetricData(
		context.Context, *awscloudwatch.PutMetricDataInput, ...func(*awscloudwatch.Options),
	) (*awscloudwatch.PutMetricDataOutput, error)
}

type LossReporter struct {
	Client Client
}

func (reporter LossReporter) ReportLoss(ctx context.Context, loss relay.Loss) error {
	data := make([]types.MetricDatum, 0, 3)
	for _, metric := range []struct {
		name  string
		value int
	}{
		{"NotificationDeliveriesFailed", loss.Failed},
		{"NotificationDeliveriesUnknown", loss.Unknown},
		{"NotificationChannelFailures", loss.ChannelFailures},
	} {
		if metric.value > 0 {
			data = append(data, datum(metric.name, types.StandardUnitCount, float64(metric.value)))
		}
	}
	if len(data) == 0 {
		return nil
	}
	return publish(ctx, reporter.Client, data)
}

func PublishBacklog(ctx context.Context, client Client, summary relay.RunSummary) error {
	return publish(ctx, client, []types.MetricDatum{
		datum("NotificationBacklogAgeSeconds", types.StandardUnitSeconds, float64(summary.OldestBacklogAgeSeconds)),
	})
}

func datum(name string, unit types.StandardUnit, value float64) types.MetricDatum {
	return types.MetricDatum{
		MetricName: aws.String(name), Unit: unit, Value: aws.Float64(value),
		Dimensions: []types.Dimension{{Name: aws.String("Role"), Value: aws.String(Role)}},
	}
}

func publish(ctx context.Context, client Client, data []types.MetricDatum) error {
	if _, err := client.PutMetricData(ctx, &awscloudwatch.PutMetricDataInput{
		Namespace: aws.String(Namespace), MetricData: data,
	}); err != nil {
		return fmt.Errorf("publish relay metrics: %w", err)
	}
	return nil
}
