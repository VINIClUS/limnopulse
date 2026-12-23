package dynamo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func marshalValue(value any) (types.AttributeValue, error) { return attributevalue.Marshal(value) }

func save(t *testing.T, work relay.Work, update relay.DeliveryUpdate) (relay.Work, *awssdk.UpdateItemInput, map[string]any) {
	t.Helper()
	client := &fakeClient{}
	saved, err := Store{Table: "domain", Client: client}.SaveDelivery(context.Background(), work, update)
	if err != nil {
		t.Fatal(err)
	}
	input := client.updateInputs[0]
	var values map[string]any
	if err := attributevalue.UnmarshalMap(input.ExpressionAttributeValues, &values); err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{
		"#state = :state", "#delivery_revision = :revision", "#relay_lease_owner = :lease_owner",
		"#relay_lease_epoch = :lease_epoch", "#relay_gsi_pk = :relay_pk", "#relay_gsi_sk = :relay_sk",
	} {
		if !strings.Contains(aws.ToString(input.ConditionExpression), fragment) {
			t.Fatalf("condition misses %q: %s", fragment, aws.ToString(input.ConditionExpression))
		}
	}
	return saved, input, values
}

func TestAnAttemptIsRecordedUnderALiveLeaseThatItKeeps(t *testing.T) {
	work := deliveryWork(t, handoffTime)
	next := handoffTime.Add(time.Minute)

	saved, input, values := save(t, work, relay.DeliveryUpdate{
		State: notifications.DeliveryStatePending, At: handoffTime, NextAt: next, StartsAttempt: true,
	})

	if !strings.Contains(aws.ToString(input.ConditionExpression), "#relay_lease_expires_at > :now") ||
		strings.Contains(aws.ToString(input.UpdateExpression), "REMOVE") {
		t.Fatalf("condition = %s, update = %s", aws.ToString(input.ConditionExpression), aws.ToString(input.UpdateExpression))
	}
	if fmt.Sprint(values[":next_attempt_count"]) != "1" || values[":next_last_attempt_outcome"] != "started" ||
		values[":next_first_attempt_at"] != handoffTime.Format(fixedUTCLayout) ||
		values[":next_available_at"] != next.Format(fixedUTCLayout) {
		t.Fatalf("values = %#v", values)
	}
	if saved.LeaseOwner != work.LeaseOwner || saved.LeaseEpoch != work.LeaseEpoch || saved.Revision != work.Revision+1 ||
		saved.Delivery.Attempts != 1 || !saved.AvailableAt.Equal(next) || saved.RelaySK == work.RelaySK {
		t.Fatalf("saved = %+v", saved)
	}
}

func TestSettlingADeliveryLeavesTheRelayIndexAndKeepsTheLeaseEpoch(t *testing.T) {
	work := deliveryWork(t, handoffTime)
	work.State = "accepted"
	work.Delivery.AcceptedAt = handoffTime.Add(-time.Minute)

	saved, input, values := save(t, work, relay.DeliveryUpdate{
		State: notifications.DeliveryStateFailed, At: handoffTime, Reason: notifications.ReasonRunFailed, FailedSteps: 3,
	})

	_, removed, _ := strings.Cut(aws.ToString(input.UpdateExpression), " REMOVE ")
	for _, attribute := range []string{"#relay_gsi_pk", "#relay_gsi_sk", "#available_at", "#relay_lease_owner"} {
		if !strings.Contains(removed, attribute) {
			t.Errorf("settling keeps %s: %s", attribute, removed)
		}
	}
	if strings.Contains(removed, "epoch") {
		t.Errorf("the lease epoch can go back: %s", removed)
	}
	if values[":next_state"] != "failed" || values[":next_settlement_reason"] != "run_failed" ||
		fmt.Sprint(values[":next_failed_steps"]) != "3" || values[":next_settled_at"] != handoffTime.Format(fixedUTCLayout) {
		t.Fatalf("values = %#v", values)
	}
	if saved.State != "failed" || saved.LeaseOwner != "" {
		t.Fatalf("saved = %+v", saved)
	}
}

func TestAcceptanceIsStampedOnceAndRejectionsMarkTheAttempt(t *testing.T) {
	work := deliveryWork(t, handoffTime)
	work.Delivery.Attempts = 1
	work.Delivery.FirstAttemptAt, work.Delivery.LastAttemptAt = handoffTime, handoffTime
	work.Delivery.LastAttemptOutcome = notifications.AttemptOutcomeStarted

	accepted, _, _ := save(t, work, relay.DeliveryUpdate{
		State: notifications.DeliveryStateAccepted, At: handoffTime, NextAt: handoffTime.Add(time.Minute),
	})
	accepted.LeaseOwner = "run_2"
	later, _, _ := save(t, accepted, relay.DeliveryUpdate{
		State: notifications.DeliveryStateAccepted, At: handoffTime.Add(time.Minute), NextAt: handoffTime.Add(2 * time.Minute),
	})
	if !later.Delivery.AcceptedAt.Equal(handoffTime) {
		t.Fatalf("accepted at %s", later.Delivery.AcceptedAt)
	}
	rejected, _, values := save(t, work, relay.DeliveryUpdate{
		State: notifications.DeliveryStatePending, At: handoffTime, NextAt: handoffTime.Add(time.Minute), Rejected: true,
	})
	if rejected.Delivery.LastAttemptOutcome != notifications.AttemptOutcomeRejected || values[":next_last_attempt_outcome"] != "rejected" {
		t.Fatalf("rejected = %+v", rejected.Delivery)
	}
}

func TestSaveDeliveryRefusesImpossibleUpdatesBeforeWriting(t *testing.T) {
	next := handoffTime.Add(time.Minute)
	for name, scenario := range map[string]struct {
		change func(*relay.Work)
		update relay.DeliveryUpdate
	}{
		"skips acceptance":      {nil, relay.DeliveryUpdate{State: notifications.DeliveryStateConfirmed, At: handoffTime}},
		"terminal is scheduled": {nil, relay.DeliveryUpdate{State: notifications.DeliveryStateFailed, At: handoffTime, NextAt: next}},
		"pending unscheduled":   {nil, relay.DeliveryUpdate{State: notifications.DeliveryStatePending, At: handoffTime}},
		"no time":               {nil, relay.DeliveryUpdate{State: notifications.DeliveryStatePending, NextAt: next}},
		"no lease": {
			func(work *relay.Work) { work.LeaseOwner = "" },
			relay.DeliveryUpdate{State: notifications.DeliveryStatePending, At: handoffTime, NextAt: next},
		},
		"already settled": {
			func(work *relay.Work) { work.State = "unknown" },
			relay.DeliveryUpdate{State: notifications.DeliveryStatePending, At: handoffTime, NextAt: next},
		},
		"attempt after acceptance": {
			func(work *relay.Work) { work.State = "accepted" },
			relay.DeliveryUpdate{State: notifications.DeliveryStateAccepted, At: handoffTime, NextAt: next, StartsAttempt: true},
		},
		"starts and rejects": {
			nil,
			relay.DeliveryUpdate{
				State: notifications.DeliveryStatePending, At: handoffTime, NextAt: next, StartsAttempt: true, Rejected: true,
			},
		},
	} {
		work := deliveryWork(t, handoffTime)
		if scenario.change != nil {
			scenario.change(&work)
		}
		client := &fakeClient{}
		if _, err := (Store{Table: "domain", Client: client}).SaveDelivery(context.Background(), work, scenario.update); err == nil ||
			len(client.updateInputs) != 0 {
			t.Errorf("%s: %v with %d writes", name, err, len(client.updateInputs))
		}
	}
}

func TestSaveDeliveryReportsAFailedWrite(t *testing.T) {
	client := &fakeClient{updateErrors: []error{&types.ConditionalCheckFailedException{}}}
	_, err := Store{Table: "domain", Client: client}.SaveDelivery(context.Background(), deliveryWork(t, handoffTime), relay.DeliveryUpdate{
		State: notifications.DeliveryStatePending, At: handoffTime, NextAt: handoffTime.Add(time.Minute),
	})
	var conflict *types.ConditionalCheckFailedException
	if !errors.As(err, &conflict) {
		t.Fatalf("error = %v", err)
	}
}
