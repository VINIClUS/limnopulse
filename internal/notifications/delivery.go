package notifications

import (
	"fmt"
	"time"
)

type SettlementReason string

const (
	ReasonMembershipInactive SettlementReason = "recipient_membership_inactive"
	ReasonIncidentResolved   SettlementReason = "incident_resolved"
	ReasonOpeningNotAccepted SettlementReason = "opening_not_accepted"
	ReasonNoticeCancelled    SettlementReason = "billing_notice_cancelled"
	ReasonNoticeExpired      SettlementReason = "billing_notice_expired"
	ReasonInvalidSource      SettlementReason = "invalid_source"
	ReasonRejected           SettlementReason = "handoff_rejected"
	ReasonAttemptsExhausted  SettlementReason = "handoff_attempts_exhausted"
	ReasonAmbiguous          SettlementReason = "handoff_ambiguous"
	ReasonRunFailed          SettlementReason = "run_failed"
	ReasonRunUnresolved      SettlementReason = "run_unresolved"
)

type Delivery struct {
	TenantID            string
	OutboxID            string
	DeliveryID          string
	EventID             string
	RuleID              string
	Kind                NotificationKind
	DependsOnOutboxID   string
	DependsOnDeliveryID string
	RecipientID         string
	CreatedAt           time.Time
}

func (delivery Delivery) Validate() error {
	fields := []struct{ name, value string }{
		{"tenant ID", delivery.TenantID}, {"outbox ID", delivery.OutboxID},
	}
	sourceID := delivery.OutboxID
	if delivery.Kind == NotificationKindBilling {
		if delivery.EventID != "" || delivery.RuleID != "" {
			return fmt.Errorf("a billing notification has no alert event and no rule")
		}
	} else {
		sourceID = delivery.EventID
		fields = append(fields, []struct{ name, value string }{
			{"event ID", delivery.EventID}, {"rule ID", delivery.RuleID},
		}...)
	}
	for _, field := range fields {
		if err := validateIdentityField(field.name, field.value); err != nil {
			return err
		}
	}
	wantID, err := NewDeliveryID(sourceID, delivery.Kind, delivery.RecipientID)
	if err != nil {
		return err
	}
	if delivery.DeliveryID != wantID {
		return fmt.Errorf("delivery ID does not match its identity inputs")
	}
	for _, field := range []struct{ name, value string }{
		{"opening outbox ID", delivery.DependsOnOutboxID},
		{"opening delivery ID", delivery.DependsOnDeliveryID},
	} {
		if delivery.Kind != NotificationKindRecovery && field.value != "" {
			return fmt.Errorf("%s must be empty for a notification without an opening", field.name)
		}
		if delivery.Kind == NotificationKindRecovery {
			if err := validateIdentityField(field.name, field.value); err != nil {
				return err
			}
		}
	}
	if delivery.CreatedAt.IsZero() {
		return fmt.Errorf("delivery created time must not be zero")
	}
	return nil
}

type DeliveryProgress struct {
	RecipientID         string
	DependsOnOutboxID   string
	DependsOnDeliveryID string
	Attempts            int
	FirstAttemptAt      time.Time
	LastAttemptAt       time.Time
	LastAttemptOutcome  AttemptOutcome
	AcceptedAt          time.Time
}

func (progress DeliveryProgress) Validate(state DeliveryState) error {
	if err := validateIdentityField("recipient ID", progress.RecipientID); err != nil {
		return err
	}
	if progress.Attempts < 0 {
		return fmt.Errorf("attempt count must not be negative")
	}
	attempted := progress.Attempts > 0
	if attempted == progress.FirstAttemptAt.IsZero() || attempted == progress.LastAttemptAt.IsZero() ||
		progress.LastAttemptAt.Before(progress.FirstAttemptAt) {
		return fmt.Errorf("attempt times do not match the attempt count")
	}
	if attempted {
		if err := progress.LastAttemptOutcome.Validate(); err != nil {
			return err
		}
	}
	if (state == DeliveryStateAccepted) == progress.AcceptedAt.IsZero() {
		return fmt.Errorf("accepted time does not match the delivery state")
	}
	return nil
}
