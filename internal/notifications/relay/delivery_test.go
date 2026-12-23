package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
)

var (
	errCrashed   = errors.New("the process died")
	errStale     = errors.New("conditional write failed")
	deliveryBase = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
)

type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (clock *manualClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.now
}

func (clock *manualClock) advance(by time.Duration) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	clock.now = clock.now.Add(by)
}

type deliveryStore struct {
	mu         sync.Mutex
	clock      *manualClock
	work       Work
	nextAt     time.Time
	plan       HandoffPlan
	planErr    error
	saved      []DeliveryUpdate
	failSave   func(DeliveryUpdate) bool
	settlement DeliveryUpdate
}

func newDeliveryStore(clock *manualClock) *deliveryStore {
	deliveryID, err := notifications.NewDeliveryID("alert_1", notifications.NotificationKindOpening, "user_1")
	if err != nil {
		panic(err)
	}
	store := &deliveryStore{
		clock: clock, nextAt: clock.Now(),
		plan: HandoffPlan{Handoff: notifications.Handoff{DeliveryID: deliveryID}},
		work: Work{
			Candidate: Candidate{PK: "NOTIFICATION_OUTBOX#outbox_1", SK: "DELIVERY#" + deliveryID, Kind: notifications.WorkKindDelivery},
			TenantID:  "tnt_1", ItemID: deliveryID, DeliveryID: deliveryID, OutboxID: "outbox_1",
			EventID: "alert_1", RuleID: "rule_1", NotificationKind: notifications.NotificationKindOpening,
			State: "pending", CreatedAt: clock.Now(),
			Delivery: notifications.DeliveryProgress{RecipientID: "user_1"},
		},
	}
	return store
}

func (store *deliveryStore) state() notifications.DeliveryState {
	store.mu.Lock()
	defer store.mu.Unlock()
	return notifications.DeliveryState(store.work.State)
}

func (store *deliveryStore) shard() int {
	bucket, err := notifications.RelayBucket(notifications.WorkKindDelivery, "tnt_1", store.work.ItemID)
	if err != nil {
		panic(err)
	}
	return bucket
}

func (store *deliveryStore) QueryDue(_ context.Context, request DueRequest) (DuePage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	due := !store.nextAt.After(request.DueThrough) && !notifications.DeliveryState(store.work.State).IsTerminal()
	if request.Kind != notifications.WorkKindDelivery || !due {
		return DuePage{}, nil
	}
	candidate := store.work.Candidate
	candidate.AvailableAt = store.nextAt
	return DuePage{Candidates: []Candidate{candidate}}, nil
}

func (store *deliveryStore) Reload(context.Context, Candidate, time.Time) (Work, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.work, !notifications.DeliveryState(store.work.State).IsTerminal(), nil
}

func (store *deliveryStore) Claim(_ context.Context, work Work, lease LeaseRequest) (Work, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if work.Revision != store.work.Revision || work.LeaseEpoch != store.work.LeaseEpoch ||
		store.work.LeaseExpiresAt.After(lease.Now) {
		return Work{}, false, nil
	}
	store.work.LeaseOwner = lease.Owner
	store.work.LeaseEpoch++
	store.work.LeaseExpiresAt = lease.ExpiresAt
	return store.work, true, nil
}

func (*deliveryStore) ExpandIntent(context.Context, Work, ExpandRequest) (WorkResult, error) {
	return WorkResult{}, errors.New("unexpected intent")
}

func (*deliveryStore) ExpandDependency(context.Context, Work, ExpandRequest) (WorkResult, error) {
	return WorkResult{}, errors.New("unexpected dependency")
}

func (*deliveryStore) Reschedule(context.Context, Work, time.Time) error {
	return errors.New("unexpected reschedule")
}

func (store *deliveryStore) PlanHandoff(context.Context, Work, time.Time) (HandoffPlan, error) {
	return store.plan, store.planErr
}

func (store *deliveryStore) SaveDelivery(ctx context.Context, work Work, update DeliveryUpdate) (Work, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Work{}, err
	}
	if store.failSave != nil && store.failSave(update) {
		return Work{}, errCrashed
	}
	current := notifications.DeliveryState(store.work.State)
	if work.LeaseEpoch != store.work.LeaseEpoch || work.LeaseOwner != store.work.LeaseOwner ||
		work.Revision != store.work.Revision || !current.CanBecome(update.State) {
		return Work{}, errStale
	}
	store.saved = append(store.saved, update)
	next := store.work
	next.Revision++
	next.State = string(update.State)
	if update.StartsAttempt {
		next.Delivery.Attempts++
		next.Delivery.LastAttemptAt = update.At
		next.Delivery.LastAttemptOutcome = notifications.AttemptOutcomeStarted
		if next.Delivery.Attempts == 1 {
			next.Delivery.FirstAttemptAt = update.At
		}
	} else {
		next.LeaseOwner, next.LeaseExpiresAt = "", time.Time{}
	}
	if update.Rejected {
		next.Delivery.LastAttemptOutcome = notifications.AttemptOutcomeRejected
	}
	if update.State == notifications.DeliveryStateAccepted && current != update.State {
		next.Delivery.AcceptedAt = update.At
	}
	if update.State.IsTerminal() {
		store.settlement = update
	}
	store.nextAt = update.NextAt
	store.work = next
	return next, nil
}

type scriptedProvider struct {
	mu         sync.Mutex
	clock      *manualClock
	triggers   []time.Time
	lookups    int
	lookedUp   bool
	violations []string
	runs       int
	run        notifications.Run
	triggerErr error
	accepts    bool
	lookupErr  error
	onTrigger  func()
}

func (provider *scriptedProvider) Trigger(ctx context.Context, _ notifications.Handoff) error {
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if _, bounded := ctx.Deadline(); !bounded {
		provider.violations = append(provider.violations, "trigger without a deadline")
	}
	if len(provider.triggers) > 0 {
		if !provider.lookedUp {
			provider.violations = append(provider.violations, "resend without a lookup")
		}
		if provider.runs > 0 {
			provider.violations = append(provider.violations, "resend with a visible run")
		}
		if gap := provider.clock.Now().Sub(provider.triggers[len(provider.triggers)-1]); gap < notifications.AttemptSpacing {
			provider.violations = append(provider.violations, fmt.Sprintf("resend after %s", gap))
		}
	}
	provider.lookedUp = false
	provider.triggers = append(provider.triggers, provider.clock.Now())
	if provider.accepts {
		provider.runs++
	}
	if provider.onTrigger != nil {
		provider.onTrigger()
	}
	return provider.triggerErr
}

func (provider *scriptedProvider) LookupRun(context.Context, string) (notifications.Run, bool, error) {
	provider.mu.Lock()
	defer provider.mu.Unlock()
	provider.lookups++
	if provider.lookupErr != nil {
		return notifications.Run{}, false, provider.lookupErr
	}
	provider.lookedUp = true
	return provider.run, provider.runs > 0, nil
}

func deliveryConfig(shard int) relayconfig.RunConfig {
	return relayconfig.RunConfig{
		Shard: shard, ShardCount: notifications.RelayBucketCount, QueryParallelism: 1, WorkParallelism: 1,
		MaxWork: 1, FanoutPageSize: 1, GlobalDeadline: relayconfig.GlobalDeadline, SoftDeadline: relayconfig.SoftDeadline,
		ItemTimeout: relayconfig.ItemTimeout, RequestTimeout: relayconfig.RequestTimeout,
		RecordTimeout: relayconfig.RecordTimeout, LeaseTTL: relayconfig.LeaseTTL, HandoffEnabled: true,
	}
}

type recordingLosses struct {
	total  Loss
	err    error
	before func()
}

func (losses *recordingLosses) ReportLoss(_ context.Context, loss Loss) error {
	if losses.before != nil {
		losses.before()
	}
	if losses.err != nil {
		return losses.err
	}
	losses.total.Failed += loss.Failed
	losses.total.Unknown += loss.Unknown
	losses.total.ChannelFailures += loss.ChannelFailures
	return nil
}

type deliveryHarness struct {
	clock    *manualClock
	store    *deliveryStore
	provider *scriptedProvider
	losses   *recordingLosses
	config   relayconfig.RunConfig
	runs     int
}

func newDeliveryHarness() *deliveryHarness {
	clock := &manualClock{now: deliveryBase}
	store := newDeliveryStore(clock)
	return &deliveryHarness{
		clock: clock, store: store, config: deliveryConfig(store.shard()), losses: &recordingLosses{},
		provider: &scriptedProvider{
			clock: clock, accepts: true, run: notifications.Run{Outcome: notifications.RunOutcomeConfirmed},
		},
	}
}

func (harness *deliveryHarness) relay() RunSummary {
	harness.runs++
	return Runner{
		Store: harness.store, Courier: harness.provider, Losses: harness.losses, Clock: harness.clock.Now,
		IDFactory: func() string { return fmt.Sprintf("run_%d", harness.runs) },
	}.Run(context.Background(), harness.config)
}

func (harness *deliveryHarness) relayUntilSettled(t *testing.T) (RunSummary, time.Duration) {
	t.Helper()
	started := harness.clock.Now()
	for range 24 * 60 {
		summary := harness.relay()
		if harness.store.state().IsTerminal() {
			return summary, harness.clock.Now().Sub(started)
		}
		harness.clock.advance(time.Minute)
	}
	t.Fatalf("still %s after a day", harness.store.state())
	return RunSummary{}, 0
}

func (harness *deliveryHarness) check(t *testing.T, state notifications.DeliveryState, triggers int) {
	t.Helper()
	if harness.store.state() != state || len(harness.provider.triggers) != triggers || len(harness.provider.violations) != 0 {
		t.Fatalf("state = %s, triggers = %d, violations = %v; want %s after %d",
			harness.store.state(), len(harness.provider.triggers), harness.provider.violations, state, triggers)
	}
}

func TestADeliveryIsAcceptedThenConfirmedAMinuteLater(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.run.FailedSteps = 1

	summary := harness.relay()

	harness.check(t, notifications.DeliveryStateAccepted, 1)
	if summary.ExitCode != ExitSuccess || summary.Accepted != 1 || summary.Attempts != 1 || summary.Confirmed != 0 ||
		summary.DeliveriesProcessed != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	if !harness.store.saved[0].StartsAttempt || harness.store.saved[1].StartsAttempt {
		t.Fatalf("writes = %+v", harness.store.saved)
	}
	if early := harness.relay(); early.Backlog != 0 || harness.provider.lookups != 0 {
		t.Fatalf("confirmed too early: %+v", early)
	}
	harness.clock.advance(time.Minute)

	summary = harness.relay()

	harness.check(t, notifications.DeliveryStateConfirmed, 1)
	if summary.ExitCode != ExitSuccess || summary.Confirmed != 1 || summary.ChannelFailures != 1 || summary.Attempts != 0 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestARunThatReachedNobodyFailsTheDelivery(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.run = notifications.Run{Outcome: notifications.RunOutcomeFailed, FailedSteps: 3}
	summary, _ := harness.relayUntilSettled(t)
	harness.check(t, notifications.DeliveryStateFailed, 1)
	if summary.Failed != 1 || summary.ChannelFailures != 0 || harness.store.settlement.Reason != notifications.ReasonRunFailed ||
		harness.store.settlement.FailedSteps != 3 {
		t.Fatalf("summary = %+v, settlement = %+v", summary, harness.store.settlement)
	}
}

func TestAnAcceptedDeliveryWithoutAFinishedRunEndsUnknownAtTheHorizon(t *testing.T) {
	for name, change := range map[string]func(*scriptedProvider){
		"no run found":     func(provider *scriptedProvider) { provider.accepts = false },
		"still processing": func(provider *scriptedProvider) { provider.run.Outcome = notifications.RunOutcomeProcessing },
		"lookup down":      func(provider *scriptedProvider) { provider.lookupErr = errors.New("HTTP 503") },
	} {
		t.Run(name, func(t *testing.T) {
			harness := newDeliveryHarness()
			change(harness.provider)
			summary, elapsed := harness.relayUntilSettled(t)
			harness.check(t, notifications.DeliveryStateUnknown, 1)
			if summary.Unknown != 1 || elapsed != notifications.HandoffHorizon ||
				harness.store.settlement.Reason != notifications.ReasonRunUnresolved {
				t.Fatalf("after %s: %+v", elapsed, harness.store.settlement)
			}
			if harness.provider.lookups > 32 {
				t.Fatalf("%d lookups for one delivery", harness.provider.lookups)
			}
		})
	}
}

func TestAPermanentRejectionFailsWithoutAResend(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.accepts = false
	harness.provider.triggerErr = &notifications.HandoffError{Class: notifications.HandoffErrorPermanent}
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStateFailed, 1)
	if summary.Failed != 1 || summary.ExitCode != ExitPartial || summary.ErrorCategories["handoff_permanent"] != 1 ||
		harness.store.settlement.Reason != notifications.ReasonRejected {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestARetryableRejectionWaitsForTheProviderHint(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.accepts = false
	harness.provider.triggerErr = &notifications.HandoffError{
		Class: notifications.HandoffErrorRetryable, RetryAfter: 10 * time.Minute,
	}
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 1)
	if summary.ErrorCategories["handoff_retryable"] != 1 || !harness.store.nextAt.Equal(deliveryBase.Add(10*time.Minute)) {
		t.Fatalf("next = %s, summary = %+v", harness.store.nextAt, summary)
	}
	harness.provider.accepts, harness.provider.triggerErr = true, nil
	harness.clock.advance(10 * time.Minute)
	harness.relay()
	harness.check(t, notifications.DeliveryStateAccepted, 2)
}

func TestExhaustedAttemptsFailWhenRejectedAndStayUnknownWhenAmbiguous(t *testing.T) {
	for name, scenario := range map[string]struct {
		class  notifications.HandoffErrorClass
		state  notifications.DeliveryState
		reason notifications.SettlementReason
	}{
		"rejected":  {notifications.HandoffErrorRetryable, notifications.DeliveryStateFailed, notifications.ReasonAttemptsExhausted},
		"ambiguous": {notifications.HandoffErrorAmbiguous, notifications.DeliveryStateUnknown, notifications.ReasonAmbiguous},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newDeliveryHarness()
			harness.provider.accepts = false
			harness.provider.triggerErr = &notifications.HandoffError{Class: scenario.class}
			_, elapsed := harness.relayUntilSettled(t)
			harness.check(t, scenario.state, notifications.MaxHandoffAttempts)
			if harness.store.settlement.Reason != scenario.reason || elapsed > notifications.HandoffHorizon {
				t.Fatalf("after %s: %+v", elapsed, harness.store.settlement)
			}
		})
	}
}

func TestAnAmbiguousTriggerThatStartedARunIsNeverResent(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.triggerErr = context.DeadlineExceeded
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 1)
	if summary.ErrorCategories["handoff_ambiguous"] != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	harness.clock.advance(time.Minute)
	if summary = harness.relay(); summary.Accepted != 1 || summary.Attempts != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	harness.relayUntilSettled(t)
	harness.check(t, notifications.DeliveryStateConfirmed, 1)
}

func TestACrashBetweenAcceptAndRecordIsRepairedByTheLookup(t *testing.T) {
	harness := newDeliveryHarness()
	harness.store.failSave = func(update DeliveryUpdate) bool { return !update.StartsAttempt }
	summary := harness.relay()
	if summary.ErrorCategories["delivery_commit"] != 1 || summary.Accepted != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	harness.store.failSave = nil
	harness.clock.advance(time.Minute)
	harness.relay()
	harness.check(t, notifications.DeliveryStateAccepted, 1)
}

func TestNothingIsSentWhenTheAttemptCannotBeRecorded(t *testing.T) {
	harness := newDeliveryHarness()
	harness.store.failSave = func(update DeliveryUpdate) bool { return update.StartsAttempt }
	if summary := harness.relay(); summary.ErrorCategories["attempt_start"] != 1 || summary.Attempts != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	harness.check(t, notifications.DeliveryStatePending, 0)
}

func TestAFailedLookupBlocksTheResend(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.accepts = false
	harness.provider.triggerErr = context.DeadlineExceeded
	harness.relay()
	harness.provider.lookupErr = &notifications.HandoffError{
		Class: notifications.HandoffErrorRetryable, RetryAfter: 5 * time.Minute,
	}
	harness.clock.advance(time.Minute)
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 1)
	if summary.ErrorCategories["run_lookup"] != 1 || !harness.store.nextAt.Equal(deliveryBase.Add(6*time.Minute)) {
		t.Fatalf("next = %s, summary = %+v", harness.store.nextAt, summary)
	}
}

func TestPlansDecideWithoutCallingTheProvider(t *testing.T) {
	for name, scenario := range map[string]struct {
		plan  HandoffPlan
		err   error
		state notifications.DeliveryState
		exit  int
	}{
		"inactive member": {
			plan:  HandoffPlan{CancellationCause: notifications.ReasonMembershipInactive},
			state: notifications.DeliveryStateCancelled, exit: ExitSuccess,
		},
		"resolved long ago": {
			plan:  HandoffPlan{CancellationCause: notifications.ReasonIncidentResolved},
			state: notifications.DeliveryStateCancelled, exit: ExitSuccess,
		},
		"opening not accepted": {
			plan:  HandoffPlan{CancellationCause: notifications.ReasonOpeningNotAccepted},
			state: notifications.DeliveryStateCancelled, exit: ExitSuccess,
		},
		"opening pending": {plan: HandoffPlan{WaitForOpening: true}, state: notifications.DeliveryStatePending, exit: ExitSuccess},
		"invalid source": {
			err: fmt.Errorf("%w: metric", ErrInvalidSource), state: notifications.DeliveryStateFailed, exit: ExitPartial,
		},
		"source unavailable": {err: errors.New("throttled"), state: notifications.DeliveryStatePending, exit: ExitPartial},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newDeliveryHarness()
			harness.store.plan, harness.store.planErr = scenario.plan, scenario.err
			summary := harness.relay()
			harness.check(t, scenario.state, 0)
			if summary.ExitCode != scenario.exit || harness.provider.lookups != 0 {
				t.Fatalf("summary = %+v", summary)
			}
			if scenario.state == notifications.DeliveryStateCancelled &&
				(summary.DeliveriesCancelled != 1 || harness.store.settlement.Reason != scenario.plan.CancellationCause) {
				t.Fatalf("summary = %+v", summary)
			}
			if scenario.state == notifications.DeliveryStatePending && !harness.store.nextAt.Equal(deliveryBase.Add(time.Minute)) {
				t.Fatalf("next = %s", harness.store.nextAt)
			}
		})
	}
}

func TestTheKillSwitchReportsTheBacklogAndTouchesNothing(t *testing.T) {
	harness := newDeliveryHarness()
	harness.config.HandoffEnabled = false
	harness.clock.advance(10 * time.Minute)
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 0)
	if !summary.HandoffDisabled || summary.Backlog != 1 || summary.OldestBacklogAgeSeconds != 600 ||
		summary.ExitCode != ExitSuccess || harness.store.work.LeaseEpoch != 0 || len(harness.store.saved) != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	harness.config.HandoffEnabled = true
	harness.clock.advance(12 * time.Hour)
	harness.relay()
	harness.check(t, notifications.DeliveryStateAccepted, 1)
}

func TestARetriedDeliveryReportsItsWholeAgeAsBacklog(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.accepts = false
	harness.provider.triggerErr = context.DeadlineExceeded
	harness.relay()
	harness.clock.advance(4 * time.Minute)
	if summary := harness.relay(); summary.OldestBacklogAgeSeconds != 240 {
		t.Fatalf("backlog age = %d", summary.OldestBacklogAgeSeconds)
	}
	harness.provider.accepts, harness.provider.triggerErr = true, nil
	harness.relayUntilSettled(t)
	if summary := harness.relay(); summary.OldestBacklogAgeSeconds != 0 {
		t.Fatalf("backlog age without backlog = %d", summary.OldestBacklogAgeSeconds)
	}
}

func TestALossIsReportedBeforeTheDeliverySettles(t *testing.T) {
	for name, scenario := range map[string]struct {
		run   notifications.Run
		state notifications.DeliveryState
		want  Loss
	}{
		"failed run": {
			notifications.Run{Outcome: notifications.RunOutcomeFailed, FailedSteps: 3},
			notifications.DeliveryStateFailed, Loss{Failed: 1},
		},
		"failed channel": {
			notifications.Run{Outcome: notifications.RunOutcomeConfirmed, FailedSteps: 1},
			notifications.DeliveryStateConfirmed, Loss{ChannelFailures: 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newDeliveryHarness()
			harness.provider.run = scenario.run
			harness.relay()
			harness.losses.err = errors.New("cloudwatch is down")
			for range 3 {
				harness.clock.advance(notifications.AttemptSpacing)
				if summary := harness.relay(); summary.ExitCode != ExitPartial || summary.ErrorCategories["loss_report"] != 1 {
					t.Fatalf("summary = %+v", summary)
				}
				harness.check(t, notifications.DeliveryStateAccepted, 1)
			}
			harness.losses.err = nil
			harness.losses.before = func() { harness.check(t, notifications.DeliveryStateAccepted, 1) }
			harness.clock.advance(notifications.AttemptSpacing)
			harness.relay()
			harness.check(t, scenario.state, 1)
			if harness.losses.total != scenario.want {
				t.Fatalf("losses = %+v", harness.losses.total)
			}
		})
	}
}

func TestARejectionKeepsItsCauseWhileTheLossCannotBeReported(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.accepts = false
	harness.provider.triggerErr = &notifications.HandoffError{Class: notifications.HandoffErrorPermanent}
	harness.losses.err = errors.New("cloudwatch is down")
	harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 1)
	progress := harness.store.work.Delivery
	if progress.LastAttemptOutcome != notifications.AttemptOutcomeRejected ||
		!harness.store.nextAt.Equal(harness.clock.Now().Add(notifications.AttemptSpacing)) {
		t.Fatalf("available at %s, progress = %+v", harness.store.nextAt, progress)
	}
	harness.losses.err = nil
	harness.relayUntilSettled(t)
	if harness.losses.total != (Loss{Failed: 1}) || harness.store.settlement.Reason != notifications.ReasonRejected {
		t.Fatalf("losses = %+v, settlement = %+v", harness.losses.total, harness.store.settlement)
	}
}

func TestALeaseTooShortForTheCallLeavesTheDeliveryForLater(t *testing.T) {
	harness := newDeliveryHarness()
	harness.config.LeaseTTL = harness.config.RequestTimeout + 2*harness.config.RecordTimeout
	summary := harness.relay()
	harness.check(t, notifications.DeliveryStatePending, 0)
	if summary.WorkRemaining != 1 || !summary.DeadlineReached || summary.ExitCode != ExitPartial {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestOverlappingRelaysNeverCallTheProviderTogether(t *testing.T) {
	harness := newDeliveryHarness()
	harness.provider.onTrigger = func() {
		work, _, _ := harness.store.Reload(context.Background(), Candidate{}, deliveryBase)
		_, acquired, err := harness.store.Claim(context.Background(), work, LeaseRequest{
			Owner: "other", Now: harness.clock.Now().Add(harness.config.RequestTimeout),
			ExpiresAt: harness.clock.Now().Add(time.Hour),
		})
		if acquired || err != nil {
			t.Errorf("a second relay claimed the delivery during the call: %v", err)
		}
	}
	harness.relay()
	harness.check(t, notifications.DeliveryStateAccepted, 1)
}

func TestNoHistoryResendsWithoutALookupOrTwiceWithinTheSpacing(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		harness := newDeliveryHarness()
		faults := rapid.SampledFrom([]string{
			"none", "lost request", "lost answer", "rate limited", "crash before call", "crash after call", "lookup down",
		})
		for step := range rapid.IntRange(1, 40).Draw(t, "steps") {
			fault := faults.Draw(t, fmt.Sprintf("fault_%d", step))
			provider := harness.provider
			provider.accepts, provider.triggerErr, provider.lookupErr, harness.store.failSave = true, nil, nil, nil
			switch fault {
			case "lost request":
				provider.accepts, provider.triggerErr = false, context.DeadlineExceeded
			case "lost answer":
				provider.triggerErr = context.DeadlineExceeded
			case "rate limited":
				provider.accepts = false
				provider.triggerErr = &notifications.HandoffError{Class: notifications.HandoffErrorRetryable}
			case "crash before call":
				provider.accepts, provider.triggerErr = false, errCrashed
				harness.store.failSave = func(update DeliveryUpdate) bool { return !update.StartsAttempt }
			case "crash after call":
				harness.store.failSave = func(update DeliveryUpdate) bool { return !update.StartsAttempt }
			case "lookup down":
				provider.lookupErr = errors.New("HTTP 503")
			}
			harness.relay()
			harness.clock.advance(time.Duration(rapid.IntRange(1, 1800).Draw(t, fmt.Sprintf("wait_%d", step))) * time.Second)
		}
		if len(harness.provider.violations) != 0 || harness.provider.runs > 1 {
			t.Fatalf("runs = %d, violations = %v", harness.provider.runs, harness.provider.violations)
		}
		if len(harness.provider.triggers) > notifications.MaxHandoffAttempts {
			t.Fatalf("%d triggers", len(harness.provider.triggers))
		}
		if state := harness.store.state(); state.ReachedTheProvider() && harness.provider.runs == 0 {
			t.Fatalf("%s without a run", state)
		}
	})
}
