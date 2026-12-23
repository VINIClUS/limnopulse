package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
)

type fakeStore struct {
	mu      sync.Mutex
	queries []DueRequest
	pages   map[lanePageKey][]DuePage
}

func (store *fakeStore) QueryDue(_ context.Context, request DueRequest) (DuePage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.queries = append(store.queries, request)
	key := lanePageKey{kind: request.Kind, bucket: request.Bucket}
	pages := store.pages[key]
	if len(pages) == 0 {
		return DuePage{}, nil
	}
	page := pages[0]
	store.pages[key] = pages[1:]
	return page, nil
}

func (*fakeStore) Reload(context.Context, Candidate, time.Time) (Work, bool, error) {
	return Work{}, false, nil
}

func (*fakeStore) Claim(context.Context, Work, LeaseRequest) (Work, bool, error) {
	return Work{}, false, nil
}

func (*fakeStore) ExpandIntent(context.Context, Work, ExpandRequest) (WorkResult, error) {
	return WorkResult{}, nil
}

func (*fakeStore) ExpandDependency(context.Context, Work, ExpandRequest) (WorkResult, error) {
	return WorkResult{}, nil
}

func (*fakeStore) PlanHandoff(context.Context, Work, time.Time) (HandoffPlan, error) {
	return HandoffPlan{}, nil
}

func (*fakeStore) SaveDelivery(_ context.Context, work Work, _ DeliveryUpdate) (Work, error) {
	return work, nil
}

func (*fakeStore) Reschedule(context.Context, Work, time.Time) error { return nil }

type fakeCourier struct{}

func (fakeCourier) Trigger(context.Context, notifications.Handoff) error { return nil }

func (fakeCourier) LookupRun(context.Context, string) (notifications.Run, bool, error) {
	return notifications.Run{}, false, nil
}

type lanePageKey struct {
	kind   notifications.WorkKind
	bucket int
}

type laneStore struct {
	mu             sync.Mutex
	pages          map[lanePageKey][]DuePage
	queries        []DueRequest
	onQuery        func(DueRequest)
	processedKinds []notifications.WorkKind
	claimedIDs     []string
}

func TestRunRejectsFutureRelayTimeBeforeDiscovery(t *testing.T) {
	now := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	future := now.Add(time.Second)
	store := &fakeStore{}
	runner := Runner{Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return now }}
	config := relayconfig.RunConfig{
		RelayTime: &future, Shard: 0, ShardCount: 1,
		QueryParallelism: 1, WorkParallelism: 1, MaxWork: 1, FanoutPageSize: 1,
		GlobalDeadline: 45 * time.Second, SoftDeadline: 40 * time.Second,
		ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)

	if summary.ExitCode != ExitFatal || summary.ErrorCategories["configuration"] != 1 || len(store.queries) != 0 {
		t.Fatalf("summary=%#v queries=%#v", summary, store.queries)
	}
}

func (store *laneStore) QueryDue(_ context.Context, request DueRequest) (DuePage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.queries = append(store.queries, request)
	if store.onQuery != nil {
		store.onQuery(request)
	}
	key := lanePageKey{kind: request.Kind, bucket: request.Bucket}
	pages := store.pages[key]
	if len(pages) == 0 {
		return DuePage{}, nil
	}
	page := pages[0]
	store.pages[key] = pages[1:]
	return page, nil
}

func TestRunInterleavesLaneCursorsBeforeDiscoveryCutoff(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	for (start.Unix()/60)%3 != 0 {
		start = start.Add(time.Minute)
	}
	const bucket = 0
	intent := laneCandidateInBucket(
		t, notifications.WorkKindIntent, "intent", bucket, start.Add(-time.Minute),
	)
	dependency := laneCandidateInBucket(
		t, notifications.WorkKindDependency, "dependency", bucket, start.Add(-time.Minute),
	)
	deliveryPages := make([]DuePage, 12)
	for index := range deliveryPages {
		deliveryPages[index].NextToken = fmt.Sprintf("delivery_page_%d", index+2)
	}
	store := &laneStore{pages: map[lanePageKey][]DuePage{
		{kind: notifications.WorkKindDelivery, bucket: bucket}:   deliveryPages,
		{kind: notifications.WorkKindIntent, bucket: bucket}:     {{Candidates: []Candidate{intent}}},
		{kind: notifications.WorkKindDependency, bucket: bucket}: {{Candidates: []Candidate{dependency}}},
	}}
	var elapsedNanos atomic.Int64
	store.onQuery = func(DueRequest) {
		elapsedNanos.Add(int64(4 * time.Second))
	}
	clock := func() time.Time {
		return start.Add(time.Duration(elapsedNanos.Load()))
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: clock,
		IDFactory: func() string { return "run_cutoff" },
	}
	config := relayconfig.RunConfig{
		Shard: bucket, ShardCount: notifications.RelayBucketCount,
		QueryParallelism: 1, WorkParallelism: 1, MaxWork: 2, FanoutPageSize: 20,
		GlobalDeadline: 45 * time.Second, SoftDeadline: 40 * time.Second,
		ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	firstQuery := map[notifications.WorkKind]int{}
	for index, request := range store.queries {
		if _, exists := firstQuery[request.Kind]; !exists {
			firstQuery[request.Kind] = index
		}
	}
	if _, ok := firstQuery[notifications.WorkKindIntent]; !ok {
		t.Fatalf("INTENT lane not queried before cutoff: %#v", store.queries)
	}
	if _, ok := firstQuery[notifications.WorkKindDependency]; !ok {
		t.Fatalf("DEPENDENCY lane not queried before cutoff: %#v", store.queries)
	}
	if firstQuery[notifications.WorkKindIntent] > 2 || firstQuery[notifications.WorkKindDependency] > 2 {
		t.Fatalf("first discovery round did not advance every lane: %#v", store.queries)
	}
	if summary.WorkProcessed != 2 || summary.IntentsProcessed != 1 ||
		summary.DependenciesProcessed != 1 {
		t.Fatalf("discovered work was not processed: %#v", summary)
	}
	if !summary.DeadlineReached || summary.ScopeCompleted {
		t.Fatalf("discovery cutoff was not reported: %#v", summary)
	}
}

func (store *laneStore) Reload(_ context.Context, candidate Candidate, _ time.Time) (Work, bool, error) {
	work := Work{
		Candidate: candidate, TenantID: "tnt_1", ItemID: candidate.SK,
		OutboxID: "outbox_1", EventID: "event_1", RuleID: "rule_1",
		NotificationKind: notifications.NotificationKindOpening,
		State:            "pending", Revision: 1,
	}
	switch candidate.Kind {
	case notifications.WorkKindIntent:
		work.OutboxID = candidate.SK
	case notifications.WorkKindDependency:
		work.OutboxID = candidate.SK
		work.DependsOnOutboxID = "opening_outbox"
		work.NotificationKind = notifications.NotificationKindRecovery
	case notifications.WorkKindDelivery:
		work.DeliveryID = candidate.SK
	}
	return work, true, nil
}

func (store *laneStore) Claim(_ context.Context, work Work, lease LeaseRequest) (Work, bool, error) {
	store.mu.Lock()
	store.claimedIDs = append(store.claimedIDs, work.ItemID)
	store.mu.Unlock()
	work.LeaseOwner = lease.Owner
	work.LeaseEpoch++
	return work, true, nil
}

func (store *laneStore) ExpandIntent(_ context.Context, work Work, _ ExpandRequest) (WorkResult, error) {
	store.recordProcessed(work.Kind)
	return WorkResult{}, nil
}

func (store *laneStore) ExpandDependency(_ context.Context, work Work, _ ExpandRequest) (WorkResult, error) {
	store.recordProcessed(work.Kind)
	return WorkResult{}, nil
}

func (*laneStore) PlanHandoff(context.Context, Work, time.Time) (HandoffPlan, error) {
	return HandoffPlan{CancellationCause: notifications.ReasonMembershipInactive}, nil
}

func (store *laneStore) SaveDelivery(_ context.Context, work Work, _ DeliveryUpdate) (Work, error) {
	store.recordProcessed(work.Kind)
	return work, nil
}

func (*laneStore) Reschedule(context.Context, Work, time.Time) error { return nil }

func (store *laneStore) recordProcessed(kind notifications.WorkKind) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.processedKinds = append(store.processedKinds, kind)
}

func laneCandidate(t *testing.T, kind notifications.WorkKind, itemID string, availableAt time.Time) Candidate {
	t.Helper()
	index, err := notifications.BuildRelayIndexKey(kind, "tnt_1", itemID, availableAt)
	if err != nil {
		t.Fatal(err)
	}
	pk := "TENANT#tnt_1"
	sk := itemID
	if kind == notifications.WorkKindDelivery {
		pk = "NOTIFICATION_OUTBOX#outbox_1"
	}
	return Candidate{
		PK: pk, SK: sk, RelayPK: index.PartitionKey, RelaySK: index.SortKey,
		Kind: kind, AvailableAt: availableAt,
	}
}

func laneCandidateInBucket(
	t *testing.T,
	kind notifications.WorkKind,
	prefix string,
	bucket int,
	availableAt time.Time,
) Candidate {
	t.Helper()
	for index := 0; ; index++ {
		candidate := laneCandidate(t, kind, fmt.Sprintf("%s_%d", prefix, index), availableAt)
		if deliveryBucket(candidate) == bucket {
			return candidate
		}
	}
}

func TestRunFindsDeliveryLaneAfterOlderIntentLaneReachesMaxWork(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	delivery := laneCandidate(t, notifications.WorkKindDelivery, "delivery_1", start.Add(-time.Minute))
	intent1 := laneCandidate(t, notifications.WorkKindIntent, "intent_1", start.Add(-3*time.Minute))
	intent2 := laneCandidate(t, notifications.WorkKindIntent, "intent_2", start.Add(-2*time.Minute))
	store := &laneStore{pages: map[lanePageKey][]DuePage{
		{kind: notifications.WorkKindDelivery, bucket: deliveryBucket(delivery)}: {
			{NextToken: "delivery_page_2"},
			{Candidates: []Candidate{delivery}},
		},
		{kind: notifications.WorkKindIntent, bucket: deliveryBucket(intent1)}: {
			{Candidates: []Candidate{intent1, intent2}},
		},
	}}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_test" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 1, MaxWork: 2,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.WorkProcessed != 2 || summary.DeliveriesProcessed != 1 || summary.IntentsProcessed != 1 ||
		!summary.CapReached || summary.ScopeCompleted || summary.WorkRemaining != 1 {
		t.Fatalf("summary = %#v", summary)
	}
	want := []notifications.WorkKind{notifications.WorkKindDelivery, notifications.WorkKindIntent}
	if len(store.processedKinds) != len(want) {
		t.Fatalf("processed kinds = %#v", store.processedKinds)
	}
	for index, kind := range want {
		if store.processedKinds[index] != kind {
			t.Fatalf("processed kinds = %#v, want %#v", store.processedKinds, want)
		}
	}
}

func TestRunAppliesWeightedGlobalCapAcrossLaneBacklogs(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	for (start.Unix()/60)%6 != 0 {
		start = start.Add(time.Minute)
	}
	store := &laneStore{pages: make(map[lanePageKey][]DuePage)}
	for index := range 6 {
		addLaneCandidate(t, store, laneCandidate(
			t, notifications.WorkKindDelivery, "delivery_"+string(rune('a'+index)),
			start.Add(-time.Duration(index+1)*time.Minute),
		))
	}
	for index, kind := range []notifications.WorkKind{
		notifications.WorkKindIntent, notifications.WorkKindIntent,
		notifications.WorkKindDependency, notifications.WorkKindDependency,
	} {
		addLaneCandidate(t, store, laneCandidate(
			t, kind, "outbox_"+string(rune('a'+index)), start.Add(-time.Minute),
		))
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_weighted" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 1, MaxWork: 6,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	want := []notifications.WorkKind{
		notifications.WorkKindDelivery, notifications.WorkKindDelivery,
		notifications.WorkKindIntent, notifications.WorkKindDelivery,
		notifications.WorkKindDelivery, notifications.WorkKindDependency,
	}
	if summary.WorkProcessed != config.MaxWork || summary.DeliveriesProcessed != 4 ||
		summary.IntentsProcessed != 1 || summary.DependenciesProcessed != 1 ||
		!summary.CapReached || summary.ScopeCompleted || summary.WorkRemaining != 1 {
		t.Fatalf("summary = %#v", summary)
	}
	if len(store.processedKinds) != len(want) {
		t.Fatalf("processed kinds = %#v", store.processedKinds)
	}
	for index, kind := range want {
		if store.processedKinds[index] != kind {
			t.Fatalf("processed kinds = %#v, want %#v", store.processedKinds, want)
		}
	}
}

func TestRunRotatesWeightedSelectionAcrossSmallCapsWithoutStarvation(t *testing.T) {
	start := time.Date(2026, 7, 16, 14, 0, 0, 0, time.UTC)
	for maxWork := 1; maxWork <= 5; maxWork++ {
		t.Run(fmt.Sprintf("max_work_%d", maxWork), func(t *testing.T) {
			totals := map[notifications.WorkKind]int{}
			for minute := range 6 {
				relayTime := start.Add(time.Duration(minute) * time.Minute)
				summary, processed := runContinuousLaneBacklog(t, relayTime, maxWork)
				if summary.WorkProcessed != maxWork || len(processed) != maxWork ||
					summary.WorkProcessed > maxWork || summary.Backlog > 3*maxWork {
					t.Fatalf("minute %d summary = %#v, processed = %#v", minute, summary, processed)
				}
				for _, kind := range processed {
					totals[kind]++
				}
			}
			if totals[notifications.WorkKindDelivery] != 4*maxWork ||
				totals[notifications.WorkKindIntent] != maxWork ||
				totals[notifications.WorkKindDependency] != maxWork {
				t.Fatalf("six-run selection = %#v", totals)
			}

			_, first := runContinuousLaneBacklog(t, start, maxWork)
			_, replay := runContinuousLaneBacklog(t, start, maxWork)
			if fmt.Sprint(first) != fmt.Sprint(replay) {
				t.Fatalf("same relay-time changed selection: first=%#v replay=%#v", first, replay)
			}
		})
	}
}

func runContinuousLaneBacklog(
	t *testing.T,
	relayTime time.Time,
	maxWork int,
) (RunSummary, []notifications.WorkKind) {
	t.Helper()
	store := &laneStore{pages: make(map[lanePageKey][]DuePage)}
	for _, kind := range []notifications.WorkKind{
		notifications.WorkKindDelivery,
		notifications.WorkKindIntent,
		notifications.WorkKindDependency,
	} {
		for index := range 5 {
			addLaneCandidate(t, store, laneCandidate(
				t, kind, fmt.Sprintf("%s_%d", kind, index), relayTime.Add(-time.Hour),
			))
		}
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return relayTime },
		IDFactory: func() string { return "run_rotating_cap" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 3, WorkParallelism: 1, MaxWork: maxWork,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}
	summary := runner.Run(context.Background(), config)
	return summary, append([]notifications.WorkKind(nil), store.processedKinds...)
}

func TestRunUsesGlobalCapacityWhenWeightedLanesAreSparse(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	store := &laneStore{pages: make(map[lanePageKey][]DuePage)}
	addLaneCandidate(t, store, laneCandidate(
		t, notifications.WorkKindDelivery, "delivery_1", start.Add(-time.Minute),
	))
	for index := range 5 {
		addLaneCandidate(t, store, laneCandidate(
			t, notifications.WorkKindIntent, "intent_"+string(rune('a'+index)), start.Add(-time.Minute),
		))
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_sparse" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 1, MaxWork: 6,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.ExitCode != ExitSuccess || summary.WorkProcessed != config.MaxWork ||
		summary.DeliveriesProcessed != 1 || summary.IntentsProcessed != 5 ||
		summary.DependenciesProcessed != 0 || summary.CapReached ||
		!summary.ScopeCompleted || summary.WorkRemaining != 0 {
		t.Fatalf("summary = %#v", summary)
	}
}

func addLaneCandidate(t *testing.T, store *laneStore, candidate Candidate) {
	t.Helper()
	key := lanePageKey{kind: candidate.Kind, bucket: deliveryBucket(candidate)}
	pages := store.pages[key]
	if len(pages) == 0 {
		pages = []DuePage{{}}
	}
	pages[0].Candidates = append(pages[0].Candidates, candidate)
	store.pages[key] = pages
}

func deliveryBucket(candidate Candidate) int {
	return int(candidate.RelayPK[len(candidate.RelayPK)-2]-'0')*10 +
		int(candidate.RelayPK[len(candidate.RelayPK)-1]-'0')
}

func TestRunQueriesEachOwnedBucketOnceAndTerminatesWithoutPolling(t *testing.T) {
	store := &fakeStore{pages: make(map[lanePageKey][]DuePage)}
	start := time.Date(2026, 7, 16, 12, 34, 56, 0, time.UTC)
	runner := Runner{
		Store:     store,
		Courier:   fakeCourier{},
		Clock:     func() time.Time { return start },
		IDFactory: func() string { return "run_test" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 8, MaxWork: 250,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second,
		LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)

	if summary.ExitCode != ExitSuccess || summary.Result != "success" || !summary.ScopeCompleted {
		t.Fatalf("summary = %#v", summary)
	}
	if !summary.RelayTime.Equal(start) || summary.RunID != "run_test" {
		t.Fatalf("captured run identity = %#v", summary)
	}
	if len(store.queries) != 3*notifications.RelayBucketCount {
		t.Fatalf("QueryDue calls = %d, want exactly one per owned bucket and lane", len(store.queries))
	}
	seen := make(map[lanePageKey]int)
	for _, request := range store.queries {
		seen[lanePageKey{kind: request.Kind, bucket: request.Bucket}]++
		if !request.DueThrough.Equal(start) || request.PageSize < 1 || request.NextToken != "" {
			t.Fatalf("query request = %#v", request)
		}
	}
	for _, kind := range []notifications.WorkKind{
		notifications.WorkKindDelivery,
		notifications.WorkKindIntent,
		notifications.WorkKindDependency,
	} {
		for bucket := 0; bucket < notifications.RelayBucketCount; bucket++ {
			key := lanePageKey{kind: kind, bucket: bucket}
			if seen[key] != 1 {
				t.Fatalf("lane %s bucket %d query count = %d", kind, bucket, seen[key])
			}
		}
	}
}

func TestRunConsumesSetupTimeFromGlobalAndSoftDeadlineBudgets(t *testing.T) {
	start := time.Date(2026, 7, 16, 12, 34, 56, 0, time.UTC)
	budgetStartedAt := start.Add(-40 * time.Second)
	store := &fakeStore{pages: make(map[lanePageKey][]DuePage)}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_test" },
	}
	config := relayconfig.RunConfig{
		BudgetStartedAt: &budgetStartedAt, ShardCount: 1, QueryParallelism: 4,
		WorkParallelism: 8, MaxWork: 250, FanoutPageSize: 20,
		GlobalDeadline: 45 * time.Second, SoftDeadline: 40 * time.Second,
		ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.ExitCode != ExitPartial || !summary.DeadlineReached || summary.WorkRemaining != 1 ||
		len(store.queries) != 0 || summary.Duration != 40*time.Second {
		t.Fatalf("summary = %#v, queries = %#v", summary, store.queries)
	}
}

type singleStore struct {
	mu               sync.Mutex
	candidate        Candidate
	work             Work
	served           bool
	reloads          int
	claims           int
	claimRequests    []LeaseRequest
	saved            []DeliveryUpdate
	rescheduled      []time.Time
	queryCount       int
	onQuery          func(int)
	malformed        int
	dependencyResult WorkResult
	dependencyErr    error
}

func (store *singleStore) QueryDue(_ context.Context, request DueRequest) (DuePage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.queryCount++
	if store.onQuery != nil {
		store.onQuery(store.queryCount)
	}
	if request.Kind == store.candidate.Kind && request.Bucket == store.candidateBucket() && !store.served {
		store.served = true
		return DuePage{Candidates: []Candidate{store.candidate}, Malformed: store.malformed}, nil
	}
	return DuePage{}, nil
}

func TestRunPaginatesBucketsAndRotatesTheFirstBucketDeterministically(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 7, 0, 0, time.UTC)
	buckets, err := notifications.OwnedRelayBuckets(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	first := rotateBuckets(buckets, start)[0]
	store := &fakeStore{pages: map[lanePageKey][]DuePage{
		{kind: notifications.WorkKindDelivery, bucket: first}: {{NextToken: "page_2"}, {}},
	}}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_1" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 1, WorkParallelism: 1, MaxWork: 250,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.ExitCode != ExitSuccess {
		t.Fatalf("summary = %#v", summary)
	}
	if len(store.queries) != 3*notifications.RelayBucketCount+1 {
		t.Fatalf("paginated query order = %#v", store.queries)
	}
	seen := make(map[lanePageKey][]DueRequest)
	firstByLane := make(map[notifications.WorkKind]DueRequest)
	for _, request := range store.queries {
		key := lanePageKey{kind: request.Kind, bucket: request.Bucket}
		seen[key] = append(seen[key], request)
		if _, exists := firstByLane[request.Kind]; !exists {
			firstByLane[request.Kind] = request
		}
	}
	for _, kind := range []notifications.WorkKind{
		notifications.WorkKindDelivery,
		notifications.WorkKindIntent,
		notifications.WorkKindDependency,
	} {
		if firstByLane[kind].Bucket != first {
			t.Fatalf("lane %s started at bucket %d, want %d", kind, firstByLane[kind].Bucket, first)
		}
	}
	deliveryFirst := seen[lanePageKey{kind: notifications.WorkKindDelivery, bucket: first}]
	if len(deliveryFirst) != 2 || deliveryFirst[0].NextToken != "" ||
		deliveryFirst[1].NextToken != "page_2" {
		t.Fatalf("delivery cursor = %#v", deliveryFirst)
	}
	for key, requests := range seen {
		want := 1
		if key.kind == notifications.WorkKindDelivery && key.bucket == first {
			want = 2
		}
		if len(requests) != want {
			t.Fatalf("cursor %#v queried %d times, want %d", key, len(requests), want)
		}
	}
}

func TestRunStopsBeforeReloadOrLeaseAtSoftDeadline(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	deliveryID, err := notifications.NewDeliveryID(
		"event_1", notifications.NotificationKindOpening, "sub_1",
	)
	if err != nil {
		t.Fatal(err)
	}
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDelivery, "tnt_1", deliveryID, start.Add(-time.Minute),
	)
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate{
		PK: "NOTIFICATION_OUTBOX#outbox_1", SK: "DELIVERY#" + deliveryID,
		RelayPK: index.PartitionKey, RelaySK: index.SortKey,
		Kind: notifications.WorkKindDelivery, AvailableAt: start.Add(-time.Minute),
	}
	var deadline atomic.Bool
	store := &singleStore{candidate: candidate, work: Work{Candidate: candidate}}
	store.onQuery = func(count int) {
		if count == 3*notifications.RelayBucketCount {
			deadline.Store(true)
		}
	}
	clock := func() time.Time {
		if deadline.Load() {
			return start.Add(40 * time.Second)
		}
		return start
	}
	runner := Runner{Store: store, Courier: fakeCourier{}, Clock: clock}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 1, WorkParallelism: 1, MaxWork: 250,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.ExitCode != ExitPartial || !summary.DeadlineReached || summary.WorkRemaining != 1 ||
		store.reloads != 0 || store.claims != 0 {
		t.Fatalf("summary = %#v, reloads = %d, claims = %d", summary, store.reloads, store.claims)
	}
}

func TestRunNeverClaimsWithLeaseTimestampAtOrAfterSoftDeadline(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	deliveryID, err := notifications.NewDeliveryID(
		"event_1", notifications.NotificationKindOpening, "sub_1",
	)
	if err != nil {
		t.Fatal(err)
	}
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDelivery, "tnt_1", deliveryID, start.Add(-time.Minute),
	)
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate{
		PK: "NOTIFICATION_OUTBOX#outbox_1", SK: "DELIVERY#" + deliveryID,
		RelayPK: index.PartitionKey, RelaySK: index.SortKey,
		Kind: notifications.WorkKindDelivery, AvailableAt: start.Add(-time.Minute),
	}
	store := &singleStore{candidate: candidate, work: Work{Candidate: candidate}}
	var clockCalls atomic.Int32
	clock := func() time.Time {
		if clockCalls.Add(1) >= 9 {
			return start.Add(40 * time.Second)
		}
		return start
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: clock,
		IDFactory: func() string { return "run_1" },
	}
	config := relayconfig.RunConfig{
		Shard: index.Bucket, ShardCount: notifications.RelayBucketCount,
		QueryParallelism: 1, WorkParallelism: 1, MaxWork: 250, FanoutPageSize: 20,
		GlobalDeadline: 45 * time.Second, SoftDeadline: 40 * time.Second,
		ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if store.reloads != 1 || store.claims != 1 || len(store.claimRequests) != 1 ||
		!store.claimRequests[0].Now.Equal(start) || !store.claimRequests[0].Now.Before(start.Add(40*time.Second)) {
		t.Fatalf("summary = %#v, reloads = %d, claims = %d", summary, store.reloads, store.claims)
	}
}

func TestCandidatePriorityFavorsDeliveryWithoutStarvingIntentOrDependency(t *testing.T) {
	candidates := make([]Candidate, 0, 12)
	for index := range 10 {
		candidates = append(candidates, Candidate{SK: string(rune('a' + index)), Kind: notifications.WorkKindDelivery})
	}
	candidates = append(candidates,
		Candidate{SK: "intent", Kind: notifications.WorkKindIntent},
		Candidate{SK: "dependency", Kind: notifications.WorkKindDependency},
	)
	ordered := prioritizeCandidates(candidates, time.Unix(0, 0).UTC())
	wantKinds := []notifications.WorkKind{
		notifications.WorkKindDelivery, notifications.WorkKindDelivery,
		notifications.WorkKindIntent, notifications.WorkKindDelivery,
		notifications.WorkKindDelivery, notifications.WorkKindDependency,
	}
	for index, want := range wantKinds {
		if ordered[index].Kind != want {
			t.Fatalf("priority at %d = %s, want %s; order = %#v", index, ordered[index].Kind, want, ordered)
		}
	}
}

func (store *singleStore) candidateBucket() int {
	return int(store.candidate.RelayPK[len(store.candidate.RelayPK)-2]-'0')*10 +
		int(store.candidate.RelayPK[len(store.candidate.RelayPK)-1]-'0')
}

func (store *singleStore) Reload(_ context.Context, candidate Candidate, _ time.Time) (Work, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.reloads++
	if candidate != store.candidate {
		return Work{}, false, errors.New("unexpected candidate")
	}
	return store.work, true, nil
}

func (store *singleStore) Claim(_ context.Context, work Work, lease LeaseRequest) (Work, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.claims++
	store.claimRequests = append(store.claimRequests, lease)
	work.LeaseOwner = lease.Owner
	work.LeaseEpoch = 2
	return work, true, nil
}

func (*singleStore) ExpandIntent(context.Context, Work, ExpandRequest) (WorkResult, error) {
	return WorkResult{}, errors.New("unexpected intent")
}

func (store *singleStore) ExpandDependency(
	ctx context.Context, _ Work, request ExpandRequest,
) (WorkResult, error) {
	if store.dependencyResult.RecipientsMalformed > 0 {
		if err := request.ReportMalformed(ctx, store.dependencyResult.RecipientsMalformed); err != nil {
			return WorkResult{}, err
		}
	}
	return store.dependencyResult, store.dependencyErr
}

func (*singleStore) PlanHandoff(context.Context, Work, time.Time) (HandoffPlan, error) {
	return HandoffPlan{}, errors.New("unexpected handoff")
}

func (store *singleStore) SaveDelivery(_ context.Context, work Work, update DeliveryUpdate) (Work, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.saved = append(store.saved, update)
	return work, nil
}

func (store *singleStore) Reschedule(_ context.Context, _ Work, next time.Time) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.rescheduled = append(store.rescheduled, next)
	return nil
}

func TestRunTreatsExpectedDependencyWaitAsHandledWork(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	next := start.Add(time.Minute)
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDependency, "tnt_1", "recovery_outbox", start.Add(-time.Minute),
	)
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate{
		PK: "TENANT#tnt_1", SK: "NOTIFICATION_OUTBOX#recovery_outbox",
		RelayPK: index.PartitionKey, RelaySK: index.SortKey,
		Kind: notifications.WorkKindDependency, AvailableAt: start.Add(-time.Minute),
	}
	work := Work{
		Candidate: candidate, TenantID: "tnt_1", ItemID: "recovery_outbox",
		OutboxID: "recovery_outbox", EventID: "event_1", RuleID: "rule_1",
		DependsOnOutboxID: "opening_outbox", NotificationKind: notifications.NotificationKindRecovery,
		State: "pending",
	}
	store := &singleStore{
		candidate: candidate, work: work, dependencyErr: &RetryAtError{At: next},
	}
	runner := Runner{
		Store: store, Courier: fakeCourier{}, Clock: func() time.Time { return start },
		IDFactory: func() string { return "run_1" },
	}
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 1, MaxWork: 250,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	summary := runner.Run(context.Background(), config)
	if summary.ExitCode != ExitSuccess || summary.WorkErrors != 0 ||
		summary.WorkProcessed != 1 || summary.DependenciesProcessed != 1 ||
		len(store.rescheduled) != 1 || !store.rescheduled[0].Equal(next) {
		t.Fatalf("summary = %#v, rescheduled = %#v", summary, store.rescheduled)
	}
}

func TestAStuckFanoutReportsItsWholeAgeAndMalformedRowsMakeTheRunPartial(t *testing.T) {
	start := time.Date(2026, 7, 16, 13, 0, 0, 0, time.UTC)
	index, err := notifications.BuildRelayIndexKey(
		notifications.WorkKindDependency, "tnt_1", "recovery_outbox", start.Add(-time.Minute),
	)
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate{
		PK: "TENANT#tnt_1", SK: "NOTIFICATION_OUTBOX#recovery_outbox",
		RelayPK: index.PartitionKey, RelaySK: index.SortKey,
		Kind: notifications.WorkKindDependency, AvailableAt: start.Add(-time.Minute),
	}
	work := Work{
		Candidate: candidate, TenantID: "tnt_1", ItemID: "recovery_outbox",
		OutboxID: "recovery_outbox", EventID: "event_1", RuleID: "rule_1",
		DependsOnOutboxID: "opening_outbox", NotificationKind: notifications.NotificationKindRecovery,
		State: "pending",
	}
	work.CreatedAt = start.Add(-10 * time.Hour)
	config := relayconfig.RunConfig{
		ShardCount: 1, QueryParallelism: 4, WorkParallelism: 1, MaxWork: 250,
		FanoutPageSize: 20, GlobalDeadline: 45 * time.Second,
		SoftDeadline: 40 * time.Second, ItemTimeout: 10 * time.Second, LeaseTTL: 20 * time.Second, HandoffEnabled: true,
		RequestTimeout: 5 * time.Second, RecordTimeout: 3 * time.Second,
	}

	for name, scenario := range map[string]struct {
		store *singleStore
		age   int64
		loss  Loss
		cause string
	}{
		"stuck": {
			&singleStore{candidate: candidate, work: work, dependencyErr: errors.New("malformed")},
			36000, Loss{}, "dependency",
		},
		"malformed row": {
			&singleStore{candidate: candidate, work: work, malformed: 1}, 60, Loss{}, "malformed_candidate",
		},
		"malformed recipient": {
			&singleStore{candidate: candidate, work: work, dependencyResult: WorkResult{RecipientsMalformed: 1}},
			60, Loss{Failed: 1}, "malformed_recipient",
		},
	} {
		losses := &recordingLosses{}
		summary := Runner{
			Store: scenario.store, Courier: fakeCourier{}, Losses: losses, Clock: func() time.Time { return start },
		}.Run(context.Background(), config)
		if summary.ExitCode != ExitPartial || summary.OldestBacklogAgeSeconds != scenario.age || !summary.BacklogMeasured ||
			losses.total != scenario.loss || summary.ErrorCategories[scenario.cause] != 1 || scenario.store.claims != 1 {
			t.Errorf("%s: summary = %+v, losses = %+v", name, summary, losses.total)
		}
	}
}
