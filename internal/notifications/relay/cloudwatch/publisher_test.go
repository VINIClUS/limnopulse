package cloudwatch

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscloudwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
)

type recordingClient struct {
	inputs []*awscloudwatch.PutMetricDataInput
	err    error
}

func (client *recordingClient) PutMetricData(
	_ context.Context, input *awscloudwatch.PutMetricDataInput, _ ...func(*awscloudwatch.Options),
) (*awscloudwatch.PutMetricDataOutput, error) {
	client.inputs = append(client.inputs, input)
	return &awscloudwatch.PutMetricDataOutput{}, client.err
}

func TestEachSignalPublishesOnlyItsOwnMetrics(t *testing.T) {
	type sample struct {
		unit  types.StandardUnit
		value float64
	}
	for name, scenario := range map[string]struct {
		publish func(Client) error
		want    map[string]sample
	}{
		"idle backlog": {
			func(client Client) error { return PublishBacklog(context.Background(), client, relay.RunSummary{}) },
			map[string]sample{"NotificationBacklogAgeSeconds": {types.StandardUnitSeconds, 0}},
		},
		"backlog": {
			func(client Client) error {
				return PublishBacklog(context.Background(), client, relay.RunSummary{OldestBacklogAgeSeconds: 90, Failed: 1})
			},
			map[string]sample{"NotificationBacklogAgeSeconds": {types.StandardUnitSeconds, 90}},
		},
		"losses": {
			func(client Client) error {
				return LossReporter{client}.ReportLoss(
					context.Background(), relay.Loss{Failed: 1, Unknown: 2, ChannelFailures: 3},
				)
			},
			map[string]sample{
				"NotificationDeliveriesFailed":  {types.StandardUnitCount, 1},
				"NotificationDeliveriesUnknown": {types.StandardUnitCount, 2},
				"NotificationChannelFailures":   {types.StandardUnitCount, 3},
			},
		},
		"no loss": {
			func(client Client) error { return LossReporter{client}.ReportLoss(context.Background(), relay.Loss{}) }, nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := &recordingClient{}
			if err := scenario.publish(client); err != nil {
				t.Fatal(err)
			}
			got := map[string]sample{}
			for _, input := range client.inputs {
				if aws.ToString(input.Namespace) != "Limnopulse/Workers" {
					t.Errorf("namespace = %s", aws.ToString(input.Namespace))
				}
				for _, datum := range input.MetricData {
					got[aws.ToString(datum.MetricName)] = sample{datum.Unit, aws.ToFloat64(datum.Value)}
					if len(datum.Dimensions) != 1 || aws.ToString(datum.Dimensions[0].Name) != "Role" ||
						aws.ToString(datum.Dimensions[0].Value) != "notification-relay" {
						t.Errorf("dimensions = %+v", datum.Dimensions)
					}
				}
			}
			if !maps.Equal(got, scenario.want) {
				t.Fatalf("metrics = %+v", got)
			}
		})
	}
}

func TestPublishReportsTheFailure(t *testing.T) {
	denied := errors.New("denied")
	client := &recordingClient{err: denied}
	if err := PublishBacklog(context.Background(), client, relay.RunSummary{}); !errors.Is(err, denied) {
		t.Fatalf("backlog error = %v", err)
	}
	if err := (LossReporter{client}).ReportLoss(context.Background(), relay.Loss{Failed: 1}); !errors.Is(err, denied) {
		t.Fatalf("loss error = %v", err)
	}
}
