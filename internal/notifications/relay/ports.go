package relay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
)

var (
	ErrInvalidSource  = errors.New("notification source is invalid")
	ErrLossUnreported = errors.New("notification loss was not reported")
)

type EvaluationSnapshot struct {
	WindowStart time.Time
	WindowEnd   time.Time
	EvaluatedAt time.Time
	Value       *float64
}

func (snapshot EvaluationSnapshot) Validate() error {
	if snapshot.WindowStart.IsZero() || snapshot.WindowEnd.IsZero() || snapshot.EvaluatedAt.IsZero() ||
		!snapshot.WindowEnd.After(snapshot.WindowStart) {
		return fmt.Errorf("evaluation snapshot timestamps are invalid")
	}
	if snapshot.Value != nil && (math.IsNaN(*snapshot.Value) || math.IsInf(*snapshot.Value, 0)) {
		return fmt.Errorf("evaluation snapshot value is invalid")
	}
	return nil
}

type Candidate struct {
	PK          string
	SK          string
	RelayPK     string
	RelaySK     string
	Kind        notifications.WorkKind
	AvailableAt time.Time
}

type DueRequest struct {
	Bucket     int
	Kind       notifications.WorkKind
	DueThrough time.Time
	PageSize   int
	NextToken  string
}

type DuePage struct {
	Candidates []Candidate
	Malformed  int
	NextToken  string
}

type Work struct {
	Candidate
	TenantID           string
	ItemID             string
	OutboxID           string
	DeliveryID         string
	EventID            string
	RuleID             string
	DependsOnOutboxID  string
	NotificationKind   notifications.NotificationKind
	State              string
	Revision           int64
	Cursor             string
	CreatedAt          time.Time
	IntentCreatedAt    time.Time
	ExpansionStartedAt time.Time
	RecipientsExamined int
	DeliveriesCreated  int
	RecipientsFiltered int
	LeaseOwner         string
	LeaseEpoch         int64
	LeaseExpiresAt     time.Time
	Evaluation         EvaluationSnapshot
	Billing            notifications.BillingNotice
	Delivery           notifications.DeliveryProgress
}

type LeaseRequest struct {
	Owner      string
	Now        time.Time
	ExpiresAt  time.Time
	DueThrough time.Time
}

type ExpandRequest struct {
	RelayTime       time.Time
	PageSize        int
	ReportMalformed func(context.Context, int) error
}

type WorkResult struct {
	DeliveriesCreated   int
	RecipientsExamined  int
	RecipientsFiltered  int
	RecipientsMalformed int
}

type HandoffPlan struct {
	Handoff           notifications.Handoff
	WaitForOpening    bool
	CancellationCause notifications.SettlementReason
}

type DeliveryUpdate struct {
	State         notifications.DeliveryState
	At            time.Time
	NextAt        time.Time
	StartsAttempt bool
	Rejected      bool
	Reason        notifications.SettlementReason
	FailedSteps   int
}

type WorkStore interface {
	QueryDue(context.Context, DueRequest) (DuePage, error)
	Reload(context.Context, Candidate, time.Time) (Work, bool, error)
	Claim(context.Context, Work, LeaseRequest) (Work, bool, error)
	ExpandIntent(context.Context, Work, ExpandRequest) (WorkResult, error)
	ExpandDependency(context.Context, Work, ExpandRequest) (WorkResult, error)
	PlanHandoff(context.Context, Work, time.Time) (HandoffPlan, error)
	SaveDelivery(context.Context, Work, DeliveryUpdate) (Work, error)
	Reschedule(context.Context, Work, time.Time) error
}

type Loss struct {
	Failed          int
	Unknown         int
	ChannelFailures int
}

type LossReporter interface {
	ReportLoss(context.Context, Loss) error
}

type Courier interface {
	Trigger(context.Context, notifications.Handoff) error
	LookupRun(context.Context, string) (notifications.Run, bool, error)
}
