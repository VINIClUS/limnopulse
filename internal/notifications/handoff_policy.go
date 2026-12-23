package notifications

import "time"

const (
	MaxHandoffAttempts = 8
	AttemptSpacing     = time.Minute
	AttemptBackoffMax  = time.Hour
	HandoffHorizon     = 6 * time.Hour
	RecheckMax         = 30 * time.Minute
	ResolvedAlertGrace = time.Hour
)

func AttemptBackoff(attempts int) time.Duration {
	delay := AttemptSpacing
	for attempt := 1; attempt < attempts && delay < AttemptBackoffMax; attempt++ {
		delay *= 2
	}
	return min(delay, AttemptBackoffMax)
}

func StaleAfterResolution(intentCreatedAt, now time.Time) bool {
	return now.Sub(intentCreatedAt) > ResolvedAlertGrace
}

func RecheckAt(since, now time.Time) time.Time {
	delay := min(max(now.Sub(since), AttemptSpacing), RecheckMax)
	next := now.Add(delay)
	if deadline := since.Add(HandoffHorizon); deadline.After(now) && next.After(deadline) {
		return deadline
	}
	return next
}

func HorizonPassed(since, now time.Time) bool {
	return !now.Before(since.Add(HandoffHorizon))
}

func (progress DeliveryProgress) ResendAt() time.Time {
	return progress.LastAttemptAt.Add(AttemptBackoff(progress.Attempts))
}

func (progress DeliveryProgress) MayResend(at time.Time) bool {
	return progress.Attempts < MaxHandoffAttempts && !HorizonPassed(progress.FirstAttemptAt, at)
}
