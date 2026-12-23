package cloudwatch

import (
	"context"
	"errors"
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

func TestPublishSendsTheFourAgreedMetricsEvenAtZero(t *testing.T) {
	type sample struct {
		unit  types.StandardUnit
		value float64
	}
	for name, scenario := range map[string]struct {
		summary relay.RunSummary
		want    map[string]sample
	}{
		"idle run": {want: map[string]sample{
			"NotificationDeliveriesFailed":  {types.StandardUnitCount, 0},
			"NotificationDeliveriesUnknown": {types.StandardUnitCount, 0},
			"NotificationChannelFailures":   {types.StandardUnitCount, 0},
			"NotificationBacklogAgeSeconds": {types.StandardUnitSeconds, 0},
		}},
		"busy run": {
			summary: relay.RunSummary{Failed: 1, Unknown: 2, ChannelFailures: 3, OldestBacklogAgeSeconds: 90},
			want: map[string]sample{
				"NotificationDeliveriesFailed":  {types.StandardUnitCount, 1},
				"NotificationDeliveriesUnknown": {types.StandardUnitCount, 2},
				"NotificationChannelFailures":   {types.StandardUnitCount, 3},
				"NotificationBacklogAgeSeconds": {types.StandardUnitSeconds, 90},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := &recordingClient{}
			if err := Publish(context.Background(), client, scenario.summary); err != nil {
				t.Fatal(err)
			}
			if len(client.inputs) != 1 || aws.ToString(client.inputs[0].Namespace) != "Limnopulse/Workers" ||
				len(client.inputs[0].MetricData) != len(scenario.want) {
				t.Fatalf("inputs = %+v", client.inputs)
			}
			for _, datum := range client.inputs[0].MetricData {
				if got := (sample{datum.Unit, aws.ToFloat64(datum.Value)}); got != scenario.want[aws.ToString(datum.MetricName)] {
					t.Errorf("%s = %+v", aws.ToString(datum.MetricName), got)
				}
				if len(datum.Dimensions) != 1 || aws.ToString(datum.Dimensions[0].Name) != "Role" ||
					aws.ToString(datum.Dimensions[0].Value) != "notification-relay" {
					t.Errorf("dimensions = %+v", datum.Dimensions)
				}
			}
		})
	}
}

func TestPublishReportsTheFailure(t *testing.T) {
	denied := errors.New("denied")
	if err := Publish(context.Background(), &recordingClient{err: denied}, relay.RunSummary{}); !errors.Is(err, denied) {
		t.Fatalf("error = %v", err)
	}
}
