package dynamo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	"github.com/VINIClUS/limnopulse/internal/notifications/relay"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	awssdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type deliveryExpression struct {
	names  map[string]string
	values map[string]any
	set    []string
	remove []string
}

func (expression *deliveryExpression) assign(attribute string, value any) {
	expression.names["#"+attribute] = attribute
	expression.values[":next_"+attribute] = value
	expression.set = append(expression.set, fmt.Sprintf("#%s = :next_%s", attribute, attribute))
}

func (expression *deliveryExpression) drop(attributes ...string) {
	for _, attribute := range attributes {
		expression.names["#"+attribute] = attribute
		expression.remove = append(expression.remove, "#"+attribute)
	}
}

func (store Store) SaveDelivery(
	ctx context.Context,
	work relay.Work,
	update relay.DeliveryUpdate,
) (relay.Work, error) {
	if err := validateDeliveryUpdate(work, update); err != nil {
		return relay.Work{}, err
	}
	saved := advancedDelivery(work, update)
	expression := deliveryExpression{
		names: map[string]string{
			"#state": "state", "#delivery_revision": "delivery_revision",
			"#relay_work_kind": "relay_work_kind", "#relay_gsi_pk": "relay_gsi_pk",
			"#relay_gsi_sk": "relay_gsi_sk", "#relay_lease_owner": "relay_lease_owner",
			"#relay_lease_epoch": "relay_lease_epoch",
		},
		values: map[string]any{
			":state": work.State, ":revision": work.Revision, ":relay_work_kind": string(work.Kind),
			":relay_pk": work.RelayPK, ":relay_sk": work.RelaySK,
			":lease_owner": work.LeaseOwner, ":lease_epoch": work.LeaseEpoch,
		},
	}
	expression.assign("state", saved.State)
	expression.assign("delivery_revision", saved.Revision)
	expression.assign("updated_at", update.At.UTC().Format(fixedUTCLayout))
	if update.State.IsTerminal() {
		expression.assign("settled_at", update.At.UTC().Format(fixedUTCLayout))
		expression.assign("failed_steps", update.FailedSteps)
		if update.Reason != "" {
			expression.assign("settlement_reason", string(update.Reason))
		}
		expression.drop("relay_gsi_pk", "relay_gsi_sk", "available_at")
	} else {
		index, err := notifications.BuildRelayIndexKey(work.Kind, work.TenantID, work.ItemID, update.NextAt)
		if err != nil {
			return relay.Work{}, err
		}
		saved.RelayPK, saved.RelaySK, saved.AvailableAt = index.PartitionKey, index.SortKey, update.NextAt.UTC()
		expression.assign("relay_gsi_pk", index.PartitionKey)
		expression.assign("relay_gsi_sk", index.SortKey)
		expression.assign("available_at", update.NextAt.UTC().Format(fixedUTCLayout))
	}
	progress := saved.Delivery
	if progress.Attempts > 0 {
		expression.assign("attempt_count", progress.Attempts)
		expression.assign("first_attempt_at", progress.FirstAttemptAt.Format(fixedUTCLayout))
		expression.assign("last_attempt_at", progress.LastAttemptAt.Format(fixedUTCLayout))
		expression.assign("last_attempt_outcome", string(progress.LastAttemptOutcome))
	}
	if !progress.AcceptedAt.IsZero() {
		expression.assign("accepted_at", progress.AcceptedAt.Format(fixedUTCLayout))
	}
	condition := "#state = :state AND #delivery_revision = :revision AND " +
		"#relay_lease_owner = :lease_owner AND #relay_lease_epoch = :lease_epoch AND " +
		"#relay_work_kind = :relay_work_kind AND #relay_gsi_pk = :relay_pk AND #relay_gsi_sk = :relay_sk"
	if update.StartsAttempt {
		expression.names["#relay_lease_expires_at"] = "relay_lease_expires_at"
		expression.values[":now"] = update.At.UTC().Format(fixedUTCLayout)
		condition += " AND #relay_lease_expires_at > :now"
	} else {
		expression.drop("relay_lease_owner", "relay_lease_expires_at")
		saved.LeaseOwner, saved.LeaseExpiresAt = "", time.Time{}
	}
	if err := store.writeDelivery(ctx, work, expression, condition); err != nil {
		return relay.Work{}, err
	}
	return saved, nil
}

func (store Store) writeDelivery(
	ctx context.Context,
	work relay.Work,
	expression deliveryExpression,
	condition string,
) error {
	key, err := attributevalue.MarshalMap(map[string]string{"PK": work.PK, "SK": work.SK})
	if err != nil {
		return err
	}
	values, err := attributevalue.MarshalMap(expression.values)
	if err != nil {
		return err
	}
	update := "SET " + strings.Join(expression.set, ", ")
	if len(expression.remove) > 0 {
		update += " REMOVE " + strings.Join(expression.remove, ", ")
	}
	_, err = store.Client.UpdateItem(ctx, &awssdk.UpdateItemInput{
		TableName: aws.String(store.Table), Key: key, UpdateExpression: aws.String(update),
		ConditionExpression: aws.String(condition), ExpressionAttributeNames: expression.names,
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("save notification delivery: %w", err)
	}
	return nil
}

func validateDeliveryUpdate(work relay.Work, update relay.DeliveryUpdate) error {
	if work.Kind != notifications.WorkKindDelivery || work.LeaseOwner == "" || work.LeaseEpoch < 1 ||
		work.Revision < 1 || update.At.IsZero() {
		return errors.New("invalid delivery mutation")
	}
	state := notifications.DeliveryState(work.State)
	if !state.CanBecome(update.State) {
		return fmt.Errorf("delivery state transition %q -> %q is not allowed", state, update.State)
	}
	if update.State.IsTerminal() != update.NextAt.IsZero() {
		return errors.New("only an unfinished delivery is scheduled again")
	}
	if (update.StartsAttempt || update.Rejected) &&
		(update.State != notifications.DeliveryStatePending || update.StartsAttempt == update.Rejected) {
		return errors.New("only a pending delivery records an attempt")
	}
	return nil
}

func advancedDelivery(work relay.Work, update relay.DeliveryUpdate) relay.Work {
	work.State = string(update.State)
	work.Revision++
	if update.StartsAttempt {
		work.Delivery.Attempts++
		work.Delivery.LastAttemptAt = update.At.UTC()
		work.Delivery.LastAttemptOutcome = notifications.AttemptOutcomeStarted
		if work.Delivery.FirstAttemptAt.IsZero() {
			work.Delivery.FirstAttemptAt = update.At.UTC()
		}
	}
	if update.Rejected {
		work.Delivery.LastAttemptOutcome = notifications.AttemptOutcomeRejected
	}
	if update.State == notifications.DeliveryStateAccepted && work.Delivery.AcceptedAt.IsZero() {
		work.Delivery.AcceptedAt = update.At.UTC()
	}
	return work
}
