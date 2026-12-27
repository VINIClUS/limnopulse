package notifications

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

func testDelivery(t *testing.T, kind NotificationKind) Delivery {
	t.Helper()
	if kind == NotificationKindBilling {
		id, err := NewDeliveryID("outbox_billing_1", kind, "user_1")
		if err != nil {
			t.Fatal(err)
		}
		return Delivery{
			TenantID: "tnt_1", OutboxID: "outbox_billing_1", DeliveryID: id, Kind: kind,
			RecipientID: "user_1", CreatedAt: time.Unix(1, 0),
		}
	}
	id, err := NewDeliveryID("alert_1", kind, "user_1")
	if err != nil {
		t.Fatal(err)
	}
	delivery := Delivery{
		TenantID: "tnt_1", OutboxID: OutboxID("alert_1", kind), DeliveryID: id, EventID: "alert_1",
		RuleID: "rule_1", Kind: kind, RecipientID: "user_1", CreatedAt: time.Unix(1, 0),
	}
	if kind == NotificationKindRecovery {
		delivery.DependsOnOutboxID, delivery.DependsOnDeliveryID = "outbox_opening", "del_opening"
	}
	return delivery
}

func TestDeliveriesAreValidatedAsAWhole(t *testing.T) {
	for _, kind := range NotificationKinds() {
		if err := testDelivery(t, kind).Validate(); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
	}
	for name, change := range map[string]func(*Delivery){
		"tenant":             func(delivery *Delivery) { delivery.TenantID = "" },
		"outbox":             func(delivery *Delivery) { delivery.OutboxID = "" },
		"rule":               func(delivery *Delivery) { delivery.RuleID = "" },
		"recipient":          func(delivery *Delivery) { delivery.RecipientID = "user_2" },
		"identity":           func(delivery *Delivery) { delivery.DeliveryID = "del_other" },
		"created time":       func(delivery *Delivery) { delivery.CreatedAt = time.Time{} },
		"opening dependency": func(delivery *Delivery) { delivery.DependsOnOutboxID = "outbox_opening" },
		"kind":               func(delivery *Delivery) { delivery.Kind = NotificationKindRecovery },
	} {
		delivery := testDelivery(t, NotificationKindOpening)
		change(&delivery)
		if err := delivery.Validate(); err == nil {
			t.Errorf("%s: accepted %+v", name, delivery)
		}
	}
	for name, change := range map[string]func(*Delivery){
		"event":      func(delivery *Delivery) { delivery.EventID = "alert_1" },
		"rule":       func(delivery *Delivery) { delivery.RuleID = "rule_1" },
		"outbox":     func(delivery *Delivery) { delivery.OutboxID = "outbox_billing_2" },
		"dependency": func(delivery *Delivery) { delivery.DependsOnOutboxID = "outbox_opening" },
	} {
		delivery := testDelivery(t, NotificationKindBilling)
		change(&delivery)
		if err := delivery.Validate(); err == nil {
			t.Errorf("billing %s: accepted %+v", name, delivery)
		}
	}
	recovery := testDelivery(t, NotificationKindRecovery)
	recovery.DependsOnDeliveryID = ""
	if err := recovery.Validate(); err == nil {
		t.Error("a recovery without its opening delivery was accepted")
	}
}

func TestDeliveryProgressRejectsContradictoryHistories(t *testing.T) {
	now := time.Unix(1_000, 0)
	attempted := DeliveryProgress{
		RecipientID: "user_1", Attempts: 1, FirstAttemptAt: now, LastAttemptAt: now,
		LastAttemptOutcome: AttemptOutcomeStarted,
	}
	accepted := attempted
	accepted.AcceptedAt = now
	for name, history := range map[string]struct {
		progress DeliveryProgress
		state    DeliveryState
		valid    bool
	}{
		"fresh":                     {DeliveryProgress{RecipientID: "user_1"}, DeliveryStatePending, true},
		"started":                   {attempted, DeliveryStatePending, true},
		"accepted":                  {accepted, DeliveryStateAccepted, true},
		"no recipient":              {DeliveryProgress{}, DeliveryStatePending, false},
		"accepted without time":     {attempted, DeliveryStateAccepted, false},
		"pending with accept time":  {accepted, DeliveryStatePending, false},
		"negative attempts":         {DeliveryProgress{RecipientID: "user_1", Attempts: -1}, DeliveryStatePending, false},
		"attempt without its times": {DeliveryProgress{RecipientID: "user_1", Attempts: 1}, DeliveryStatePending, false},
		"times without an attempt": {
			DeliveryProgress{RecipientID: "user_1", FirstAttemptAt: now, LastAttemptAt: now}, DeliveryStatePending, false,
		},
		"attempt without outcome": {
			DeliveryProgress{RecipientID: "user_1", Attempts: 1, FirstAttemptAt: now, LastAttemptAt: now},
			DeliveryStatePending, false,
		},
		"last before first": {
			DeliveryProgress{
				RecipientID: "user_1", Attempts: 2, FirstAttemptAt: now, LastAttemptAt: now.Add(-time.Second),
				LastAttemptOutcome: AttemptOutcomeStarted,
			}, DeliveryStatePending, false,
		},
	} {
		if err := history.progress.Validate(history.state); (err == nil) != history.valid {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestAttemptBackoffGrowsWithinItsBounds(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		attempts := rapid.IntRange(1, 1_000).Draw(t, "attempts")
		delay := AttemptBackoff(attempts)
		if delay < AttemptSpacing || delay > AttemptBackoffMax || AttemptBackoff(attempts+1) < delay {
			t.Fatalf("backoff after %d attempts = %s", attempts, delay)
		}
	})
}

func TestResendsRespectSpacingLimitAndHorizon(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		first := time.Unix(rapid.Int64Range(0, 1_000_000).Draw(t, "first"), 0)
		last := first.Add(time.Duration(rapid.Int64Range(0, int64(HandoffHorizon)).Draw(t, "gap")))
		progress := DeliveryProgress{
			RecipientID: "user_1", Attempts: rapid.IntRange(1, 2*MaxHandoffAttempts).Draw(t, "attempts"),
			FirstAttemptAt: first, LastAttemptAt: last, LastAttemptOutcome: AttemptOutcomeStarted,
		}
		at := first.Add(time.Duration(rapid.Int64Range(0, 2*int64(HandoffHorizon)).Draw(t, "elapsed")))

		if progress.ResendAt().Sub(last) < AttemptSpacing {
			t.Fatalf("resend %s after the last attempt", progress.ResendAt().Sub(last))
		}
		want := progress.Attempts < MaxHandoffAttempts && at.Sub(first) < HandoffHorizon
		if progress.MayResend(at) != want {
			t.Fatalf("may resend after %d attempts and %s = %t", progress.Attempts, at.Sub(first), !want)
		}
	})
}

func TestAResolvedAlertGoesStaleOnlyPastTheGrace(t *testing.T) {
	created := time.Unix(1_000, 0)
	for age, stale := range map[time.Duration]bool{
		0: false, ResolvedAlertGrace: false, ResolvedAlertGrace + 1: true, 24 * time.Hour: true,
	} {
		if StaleAfterResolution(created, created.Add(age)) != stale {
			t.Errorf("stale after %s = %t", age, !stale)
		}
	}
}

func TestRechecksAdvanceAndLandOnTheHorizon(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		since := time.Unix(rapid.Int64Range(0, 1_000_000).Draw(t, "since"), 0)
		now := since.Add(time.Duration(rapid.Int64Range(0, int64(HandoffHorizon)-1).Draw(t, "elapsed")))

		next := RecheckAt(since, now)

		if !next.After(now) || next.Sub(now) > RecheckMax || next.After(since.Add(HandoffHorizon)) {
			t.Fatalf("recheck at %s for %s elapsed", next.Sub(since), now.Sub(since))
		}
	})
}

func TestEveryRecheckScheduleReachesTheHorizonInBoundedSteps(t *testing.T) {
	since := time.Unix(0, 0)
	now, steps := since.Add(AttemptSpacing), 0
	for !HorizonPassed(since, now) {
		now = RecheckAt(since, now)
		if steps++; steps > 32 {
			t.Fatalf("still rechecking after %d steps at %s", steps, now.Sub(since))
		}
	}
	if now.Sub(since) != HandoffHorizon {
		t.Fatalf("schedule ended at %s", now.Sub(since))
	}
}
