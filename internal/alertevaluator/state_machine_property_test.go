package alertevaluator

import (
	"math"
	"reflect"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"
)

const decideCadence = time.Minute

var evaluationQualities = []Quality{QualitySufficient, QualitySufficient, QualitySufficient, QualityInsufficientData, QualityStaleData, QualityQueryError}

func ruleGenerator() *rapid.Generator[Rule] {
	return rapid.Custom(func(t *rapid.T) Rule {
		channels := rapid.SampledFrom([][]Channel{
			nil,
			{ChannelEmail},
			{ChannelTelegram},
			{ChannelEmail, ChannelTelegram},
			{ChannelTelegram, ChannelEmail},
		}).Draw(t, "channels")
		return Rule{
			TenantID:           rapid.SampledFrom([]string{"tnt_a", "tnt_b"}).Draw(t, "tenant"),
			RuleID:             rapid.SampledFrom([]string{"rule_a", "rule_b"}).Draw(t, "rule"),
			Version:            rapid.Int64Range(1, 5).Draw(t, "version"),
			EvaluationRevision: rapid.Int64Range(1, 3).Draw(t, "revision"),
			Duration:           time.Duration(rapid.IntRange(0, 5).Draw(t, "duration_minutes")) * time.Minute,
			Cooldown:           time.Duration(rapid.IntRange(0, 30).Draw(t, "cooldown_minutes")) * time.Minute,
			Channels:           channels,
		}
	})
}

func evaluationAt(t *rapid.T, slot time.Time, missed int) Evaluation {
	value := Measurement{}
	if rapid.IntRange(0, 9).Draw(t, "present") > 0 {
		value = Measured(float64(rapid.IntRange(-10, 10).Draw(t, "value")))
	}
	return Evaluation{
		Slot:        slot,
		Quality:     rapid.SampledFrom(evaluationQualities).Draw(t, "quality"),
		Breached:    rapid.IntRange(0, 2).Draw(t, "breached") > 0,
		Value:       value,
		MissedSlots: missed,
	}
}

func copyState(state State) State {
	copied := state
	if state.OpeningOutboxes != nil {
		copied.OpeningOutboxes = make(map[Channel]string, len(state.OpeningOutboxes))
		for channel, outboxID := range state.OpeningOutboxes {
			copied.OpeningOutboxes[channel] = outboxID
		}
	}
	return copied
}

func checkOpening(t *rapid.T, rule Rule, previous State, evaluation Evaluation, decision Decision) {
	next := decision.Next
	if previous.Mode == ModeActive || next.Mode != ModeActive || decision.EventID != EventID(rule, evaluation.Slot) ||
		next.ActiveEventID != decision.EventID || !next.ActiveOpenedAt.Equal(evaluation.Slot) {
		t.Fatalf("bad opening from %+v: %+v", previous, decision)
	}
	if decision.Transition == TransitionSuppressed {
		if !previous.CooldownUntil.After(evaluation.Slot) || next.ActiveStatus != StatusSuppressed || len(decision.Outboxes) != 0 {
			t.Fatalf("bad suppression from %+v: %+v", previous, decision)
		}
		return
	}
	if previous.CooldownUntil.After(evaluation.Slot) || next.ActiveStatus != StatusOpen ||
		!next.CooldownUntil.Equal(evaluation.Slot.Add(rule.Cooldown)) || len(decision.Outboxes) != len(rule.Channels) {
		t.Fatalf("bad open from %+v: %+v", previous, decision)
	}
	for index, outbox := range decision.Outboxes {
		want := OutboxID(decision.EventID, rule.Channels[index], OutboxOpening)
		if outbox.Channel != rule.Channels[index] || outbox.OutboxID != want || outbox.Kind != OutboxOpening ||
			outbox.Status != OutboxReady || next.OpeningOutboxes[outbox.Channel] != want {
			t.Fatalf("bad opening outbox %+v", outbox)
		}
	}
}

func checkRecovery(t *rapid.T, previous State, decision Decision) {
	next := decision.Next
	if previous.Mode != ModeActive || next.Mode != ModeHealthy || next.ActiveEventID != "" ||
		decision.ResolvedEventID != previous.ActiveEventID || next.OpeningOutboxes != nil {
		t.Fatalf("bad recovery from %+v: %+v", previous, decision)
	}
	if previous.ActiveStatus == StatusSuppressed {
		if len(decision.Outboxes) != 0 {
			t.Fatalf("suppressed episode recovered with outboxes %+v", decision.Outboxes)
		}
		return
	}
	if len(decision.Outboxes) != len(previous.OpeningOutboxes) {
		t.Fatalf("recovery outboxes %+v for openings %+v", decision.Outboxes, previous.OpeningOutboxes)
	}
	channels := make([]string, 0, len(decision.Outboxes))
	for _, outbox := range decision.Outboxes {
		channels = append(channels, string(outbox.Channel))
		if outbox.Kind != OutboxRecovery || outbox.Status != OutboxBlocked ||
			outbox.DependsOnOutboxID != previous.OpeningOutboxes[outbox.Channel] ||
			outbox.OutboxID != OutboxID(previous.ActiveEventID, outbox.Channel, OutboxRecovery) {
			t.Fatalf("bad recovery outbox %+v", outbox)
		}
	}
	if !sort.StringsAreSorted(channels) {
		t.Fatalf("recovery outboxes out of channel order: %v", channels)
	}
}

func TestDecideKeepsTheIncidentLifecycleConsistent(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rule := ruleGenerator().Draw(t, "rule")
		state := State{}
		slot := time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)
		open := 0
		steps := rapid.IntRange(1, 40).Draw(t, "steps")
		for step := 0; step < steps; step++ {
			missed := rapid.SampledFrom([]int{0, 0, 0, 0, 1, 3}).Draw(t, "missed")
			slot = slot.Add(decideCadence * time.Duration(missed+1))
			evaluation := evaluationAt(t, slot, missed)
			previous := copyState(state)

			decision := Decide(rule, state, evaluation, decideCadence)
			next := decision.Next

			if !reflect.DeepEqual(state, previous) {
				t.Fatalf("Decide mutated its input state")
			}
			if next.Mode != ModeHealthy && next.Mode != ModePending && next.Mode != ModeActive {
				t.Fatalf("unknown mode %q", next.Mode)
			}
			if (next.Mode == ModeActive) != (next.ActiveEventID != "") || !next.LastEvaluatedSlot.Equal(slot) {
				t.Fatalf("inconsistent state %+v", next)
			}
			if !evaluation.Normalized().IsDeterminate() &&
				(decision.Transition != TransitionNone || next.ActiveEventID != previous.ActiveEventID || next.LastValue != previous.LastValue) {
				t.Fatalf("indeterminate %+v moved %+v to %+v", evaluation, previous, decision)
			}
			switch decision.Transition {
			case TransitionOpened, TransitionSuppressed:
				checkOpening(t, rule, previous, evaluation, decision)
				open++
			case TransitionRecovered:
				checkRecovery(t, previous, decision)
				open--
			case TransitionNone:
				if next.ActiveEventID != previous.ActiveEventID || len(decision.Outboxes) != 0 {
					t.Fatalf("no transition changed the incident: %+v -> %+v", previous, decision)
				}
			default:
				t.Fatalf("unknown transition %q", decision.Transition)
			}
			if open != 0 && open != 1 {
				t.Fatalf("%d incidents open at once", open)
			}
			state = next
		}
	})
}

func TestConsecutiveBreachesOpenAfterTheRequiredSlots(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rule := ruleGenerator().Draw(t, "rule")
		rule.Cooldown = 0
		required := int(math.Max(1, math.Ceil(float64(rule.Duration)/float64(decideCadence))))
		state := State{}
		slot := time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)
		for step := 1; step <= required; step++ {
			slot = slot.Add(decideCadence)
			decision := Decide(rule, state, Evaluation{Slot: slot, Quality: QualitySufficient, Breached: true, Value: Measured(1)}, decideCadence)
			if opened := decision.Transition == TransitionOpened; opened != (step == required) {
				t.Fatalf("step %d of %d: transition %q", step, required, decision.Transition)
			}
			state = decision.Next
		}
	})
}

func TestEventIdentityFollowsTheInstantNotTheZone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rule := ruleGenerator().Draw(t, "rule")
		at := time.Unix(rapid.Int64Range(0, 4_000_000_000).Draw(t, "seconds"), rapid.Int64Range(0, 999_999_999).Draw(t, "nanos"))
		zone := time.FixedZone("offset", rapid.IntRange(-14*3600, 14*3600).Draw(t, "offset_seconds"))
		later := at.Add(time.Duration(rapid.Int64Range(1, int64(time.Hour)).Draw(t, "nudge_ns")))

		if EventID(rule, at) != EventID(rule, at.In(zone)) {
			t.Fatalf("EventID depends on the zone of %v", at)
		}
		if EventID(rule, at) == EventID(rule, later) {
			t.Fatalf("EventID(%v) == EventID(%v)", at, later)
		}
		if FixedUTCTimestamp(at.In(zone)) != FixedUTCTimestamp(at) || (FixedUTCTimestamp(at) < FixedUTCTimestamp(later)) != at.Before(later) {
			t.Fatalf("FixedUTCTimestamp is not zone-free and ordered for %v", at)
		}
	})
}
