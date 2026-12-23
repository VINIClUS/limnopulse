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

func Publish(ctx context.Context, client Client, summary relay.RunSummary) error {
	dimensions := []types.Dimension{{Name: aws.String("Role"), Value: aws.String(Role)}}
	data := make([]types.MetricDatum, 0, 4)
	for _, metric := range []struct {
		name  string
		unit  types.StandardUnit
		value float64
	}{
		{"NotificationDeliveriesFailed", types.StandardUnitCount, float64(summary.Failed)},
		{"NotificationDeliveriesUnknown", types.StandardUnitCount, float64(summary.Unknown)},
		{"NotificationChannelFailures", types.StandardUnitCount, float64(summary.ChannelFailures)},
		{"NotificationBacklogAgeSeconds", types.StandardUnitSeconds, float64(summary.OldestBacklogAgeSeconds)},
	} {
		data = append(data, types.MetricDatum{
			MetricName: aws.String(metric.name), Unit: metric.unit, Value: aws.Float64(metric.value),
			Dimensions: dimensions,
		})
	}
	if _, err := client.PutMetricData(ctx, &awscloudwatch.PutMetricDataInput{
		Namespace: aws.String(Namespace), MetricData: data,
	}); err != nil {
		return fmt.Errorf("publish relay metrics: %w", err)
	}
	return nil
}
