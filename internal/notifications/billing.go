package notifications

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

const (
	billingNoticePath = "/settings/billing"
	billingDateLayout = "02/01/2006 15:04 UTC"
)

type BillingStep string

const (
	BillingStepTrialEnding      BillingStep = "trial_ending"
	BillingStepPaidPeriodEnding BillingStep = "paid_period_ending"
	BillingStepPaymentFailed    BillingStep = "payment_failed"
	BillingStepRestricted       BillingStep = "restricted"
	BillingStepStopDue          BillingStep = "stop_due"
	BillingStepStopped          BillingStep = "stopped"
)

func (step BillingStep) Validate() error {
	switch step {
	case BillingStepTrialEnding, BillingStepPaidPeriodEnding, BillingStepPaymentFailed,
		BillingStepRestricted, BillingStepStopDue, BillingStepStopped:
		return nil
	default:
		return fmt.Errorf("unknown billing step %q", step)
	}
}

type BillingNotice struct {
	TenantID    string
	OutboxID    string
	Step        BillingStep
	CausedAt    time.Time
	Round       int64
	EffectiveAt time.Time
	SendUntil   time.Time
	CancelledAt time.Time
}

func (notice BillingNotice) Validate() error {
	if err := validateIdentityField("tenant ID", notice.TenantID); err != nil {
		return err
	}
	if err := notice.Step.Validate(); err != nil {
		return err
	}
	if notice.Round < 1 || notice.CausedAt.IsZero() || notice.EffectiveAt.IsZero() || notice.SendUntil.IsZero() {
		return errors.New("billing notice is incomplete")
	}
	if notice.OutboxID != billingOutboxID(notice.TenantID, notice.Step, notice.CausedAt, notice.Round) {
		return errors.New("billing notice does not match its identity")
	}
	return nil
}

func (notice BillingNotice) SilencedBy(now time.Time) SettlementReason {
	switch {
	case !notice.CancelledAt.IsZero():
		return ReasonNoticeCancelled
	case !now.Before(notice.SendUntil):
		return ReasonNoticeExpired
	default:
		return ""
	}
}

func billingOutboxID(tenantID string, step BillingStep, causedAt time.Time, round int64) string {
	return "outbox_billing_" + identityDigest(
		"limnopulse:billing-outbox:v1", tenantID, string(step), fixedUTCTimestamp(causedAt),
		strconv.FormatInt(round, 10),
	)
}

type BillingContent struct {
	Step     BillingStep
	Date     string
	TenantID string
}

func NewBillingHandoff(notice BillingNotice, recipientID string, links WebLinks) (Handoff, error) {
	if err := notice.Validate(); err != nil {
		return Handoff{}, err
	}
	deliveryID, err := NewDeliveryID(notice.OutboxID, NotificationKindBilling, recipientID)
	if err != nil {
		return Handoff{}, err
	}
	subscriberID, err := NewSubscriberID(notice.TenantID, recipientID)
	if err != nil {
		return Handoff{}, err
	}
	base, err := webBase(links)
	if err != nil {
		return Handoff{}, err
	}
	return Handoff{
		DeliveryID: deliveryID, SubscriberID: subscriberID, Kind: NotificationKindBilling,
		URL: base + billingNoticePath,
		Billing: BillingContent{
			Step: notice.Step, Date: notice.EffectiveAt.UTC().Format(billingDateLayout),
			TenantID: notice.TenantID,
		},
	}, nil
}
