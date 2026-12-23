package relay

import (
	"context"
	"errors"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
)

type deliveryRun struct {
	runner Runner
	config relayconfig.RunConfig
	clock  func() time.Time
	work   Work
	result candidateResult
}

func (runner Runner) processDelivery(
	runCtx context.Context,
	itemCtx context.Context,
	work Work,
	config relayconfig.RunConfig,
	clock func() time.Time,
) candidateResult {
	run := deliveryRun{runner: runner, config: config, clock: clock, work: work}
	if notifications.DeliveryState(work.State) == notifications.DeliveryStateAccepted {
		run.confirm(runCtx, itemCtx)
		return run.result
	}
	if work.Delivery.Attempts > 0 && !run.mayResendAfterLookup(runCtx, itemCtx) {
		return run.result
	}
	run.handOff(runCtx, itemCtx)
	return run.result
}

func (run *deliveryRun) mayResendAfterLookup(runCtx, itemCtx context.Context) bool {
	progress := run.work.Delivery
	now := run.clock().UTC()
	if earliest := progress.LastAttemptAt.Add(notifications.AttemptSpacing); now.Before(earliest) {
		run.save(runCtx, DeliveryUpdate{State: notifications.DeliveryStatePending, NextAt: earliest})
		return false
	}
	_, found, err := run.runner.Courier.LookupRun(itemCtx, run.work.DeliveryID)
	now = run.clock().UTC()
	if err != nil {
		run.recheckLater(runCtx, notifications.DeliveryStatePending, progress.FirstAttemptAt, now, err)
		return false
	}
	if found {
		run.accept(runCtx, now)
		return false
	}
	if !progress.MayResend(now) {
		if progress.LastAttemptOutcome == notifications.AttemptOutcomeRejected {
			run.settle(runCtx, notifications.DeliveryStateFailed, notifications.ReasonAttemptsExhausted, 0)
		} else {
			run.settle(runCtx, notifications.DeliveryStateUnknown, notifications.ReasonAmbiguous, 0)
		}
		return false
	}
	if resendAt := progress.ResendAt(); now.Before(resendAt) {
		run.save(runCtx, DeliveryUpdate{State: notifications.DeliveryStatePending, NextAt: resendAt})
		return false
	}
	return true
}

func (run *deliveryRun) handOff(runCtx, itemCtx context.Context) {
	plan, err := run.runner.Store.PlanHandoff(itemCtx, run.work, run.clock().UTC())
	now := run.clock().UTC()
	switch {
	case errors.Is(err, ErrInvalidSource):
		run.fail("handoff_source")
		run.settle(runCtx, notifications.DeliveryStateFailed, notifications.ReasonInvalidSource, 0)
		return
	case err != nil:
		run.fail("handoff_source")
		run.save(runCtx, DeliveryUpdate{
			State: notifications.DeliveryStatePending, NextAt: now.Add(notifications.AttemptSpacing),
		})
		return
	case plan.CancellationCause != "":
		run.settle(runCtx, notifications.DeliveryStateCancelled, plan.CancellationCause, 0)
		return
	case plan.WaitForOpening:
		run.save(runCtx, DeliveryUpdate{
			State: notifications.DeliveryStatePending, NextAt: now.Add(notifications.AttemptSpacing),
		})
		return
	}
	if deadline, bounded := itemCtx.Deadline(); !bounded || time.Until(deadline) < run.config.RequestTimeout ||
		!now.Add(run.config.RequestTimeout+2*run.config.RecordTimeout).Before(run.work.LeaseExpiresAt) {
		run.result.remaining++
		run.result.deadline = true
		return
	}
	begun, err := run.runner.Store.SaveDelivery(itemCtx, run.work, DeliveryUpdate{
		State: notifications.DeliveryStatePending, At: now,
		NextAt: now.Add(notifications.AttemptSpacing), StartsAttempt: true,
	})
	if err != nil {
		run.fail("attempt_start")
		return
	}
	run.work = begun
	run.result.attempts++
	callCtx, cancel := context.WithTimeout(itemCtx, run.config.RequestTimeout)
	err = run.runner.Courier.Trigger(callCtx, plan.Handoff)
	cancel()
	run.recordAttempt(runCtx, err)
}

func (run *deliveryRun) recordAttempt(runCtx context.Context, err error) {
	now := run.clock().UTC()
	if err == nil {
		run.accept(runCtx, now)
		return
	}
	progress := run.work.Delivery
	class, retryAfter := notifications.ClassifyHandoffError(err)
	switch class {
	case notifications.HandoffErrorPermanent:
		run.fail("handoff_permanent")
		run.settleRejected(runCtx, now, notifications.ReasonRejected)
	case notifications.HandoffErrorRetryable:
		run.fail("handoff_retryable")
		next := progress.ResendAt()
		if hinted := now.Add(retryAfter); hinted.After(next) {
			next = hinted
		}
		if !progress.MayResend(next) {
			run.settleRejected(runCtx, now, notifications.ReasonAttemptsExhausted)
			return
		}
		run.save(runCtx, DeliveryUpdate{
			State: notifications.DeliveryStatePending, At: now, NextAt: next, Rejected: true,
		})
	default:
		run.fail("handoff_ambiguous")
		run.save(runCtx, DeliveryUpdate{
			State: notifications.DeliveryStatePending, At: now,
			NextAt: progress.LastAttemptAt.Add(notifications.AttemptSpacing),
		})
	}
}

func (run *deliveryRun) settleRejected(
	runCtx context.Context,
	now time.Time,
	reason notifications.SettlementReason,
) {
	if !run.settle(runCtx, notifications.DeliveryStateFailed, reason, 0) {
		run.save(runCtx, DeliveryUpdate{
			State: notifications.DeliveryStatePending, At: now,
			NextAt: now.Add(notifications.AttemptSpacing), Rejected: true,
		})
	}
}

func (run *deliveryRun) confirm(runCtx, itemCtx context.Context) {
	acceptedAt := run.work.Delivery.AcceptedAt
	observed, found, err := run.runner.Courier.LookupRun(itemCtx, run.work.DeliveryID)
	now := run.clock().UTC()
	switch {
	case err != nil:
		run.recheckLater(runCtx, notifications.DeliveryStateAccepted, acceptedAt, now, err)
	case found && observed.Outcome == notifications.RunOutcomeConfirmed:
		run.settle(runCtx, notifications.DeliveryStateConfirmed, "", observed.FailedSteps)
	case found && observed.Outcome == notifications.RunOutcomeFailed:
		run.settle(runCtx, notifications.DeliveryStateFailed, notifications.ReasonRunFailed, observed.FailedSteps)
	default:
		run.recheckLater(runCtx, notifications.DeliveryStateAccepted, acceptedAt, now, nil)
	}
}

func (run *deliveryRun) recheckLater(
	runCtx context.Context,
	state notifications.DeliveryState,
	since time.Time,
	now time.Time,
	cause error,
) {
	if cause != nil {
		run.fail("run_lookup")
	}
	if notifications.HorizonPassed(since, now) {
		run.settle(runCtx, notifications.DeliveryStateUnknown, notifications.ReasonRunUnresolved, 0)
		return
	}
	next := notifications.RecheckAt(since, now)
	if _, retryAfter := notifications.ClassifyHandoffError(cause); now.Add(retryAfter).After(next) {
		next = now.Add(retryAfter)
	}
	run.save(runCtx, DeliveryUpdate{State: state, At: now, NextAt: next})
}

func (run *deliveryRun) accept(runCtx context.Context, now time.Time) {
	if run.save(runCtx, DeliveryUpdate{
		State: notifications.DeliveryStateAccepted, At: now, NextAt: now.Add(notifications.AttemptSpacing),
	}) {
		run.result.accepted++
	}
}

func (run *deliveryRun) settle(
	runCtx context.Context,
	state notifications.DeliveryState,
	reason notifications.SettlementReason,
	failedSteps int,
) bool {
	loss := Loss{}
	switch state {
	case notifications.DeliveryStateConfirmed:
		loss.ChannelFailures = failedSteps
	case notifications.DeliveryStateFailed:
		loss.Failed = 1
	case notifications.DeliveryStateUnknown:
		loss.Unknown = 1
	}
	if err := run.runner.reportLoss(runCtx, run.config, loss); err != nil {
		run.fail("loss_report")
		return false
	}
	if !run.save(runCtx, DeliveryUpdate{
		State: state, At: run.clock().UTC(), Reason: reason, FailedSteps: failedSteps,
	}) {
		return true
	}
	run.result.settled = true
	switch state {
	case notifications.DeliveryStateConfirmed:
		run.result.confirmed++
		run.result.channelFailures += failedSteps
	case notifications.DeliveryStateFailed:
		run.result.failed++
	case notifications.DeliveryStateUnknown:
		run.result.unknown++
	case notifications.DeliveryStateCancelled:
		run.result.cancelled++
	}
	return true
}

func (run *deliveryRun) save(runCtx context.Context, update DeliveryUpdate) bool {
	if update.At.IsZero() {
		update.At = run.clock().UTC()
	}
	recordCtx, cancel := context.WithTimeout(context.WithoutCancel(runCtx), run.config.RecordTimeout)
	defer cancel()
	saved, err := run.runner.Store.SaveDelivery(recordCtx, run.work, update)
	if err != nil {
		run.fail("delivery_commit")
		return false
	}
	run.work = saved
	run.result.processed = 1
	run.result.deliveries = 1
	return true
}

func (run *deliveryRun) fail(category string) {
	run.result.withError = 1
	run.result.categories = append(run.result.categories, category)
}
