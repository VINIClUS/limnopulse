package alertevaluator

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var comparisonOperators = []string{"<", "<=", ">", ">="}

func anyFloat64() *rapid.Generator[float64] {
	return rapid.OneOf(
		rapid.Float64(),
		rapid.Float64Range(-1e30, 1e30),
		rapid.Float64Range(-1e-90, 1e-90),
		rapid.SampledFrom([]float64{
			0,
			math.Copysign(0, -1),
			math.NaN(),
			math.Inf(1),
			math.Inf(-1),
			1e-100,
			-1e-100,
			1e25,
			-1e25,
			math.Nextafter(1e-100, 0),
			math.Nextafter(1e25, math.Inf(1)),
			math.SmallestNonzeroFloat64,
			math.MaxFloat64,
		}),
	)
}

func finiteFloat64() *rapid.Generator[float64] {
	return rapid.OneOf(rapid.Float64(), rapid.Float64Range(-100, 100), rapid.Map(rapid.IntRange(-5, 5), func(value int) float64 {
		return float64(value)
	}))
}

func TestMeasuredIsPresentExactlyForPersistableValues(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		value := anyFloat64().Draw(t, "value")

		got, present := Measured(value).Get()

		magnitude := math.Abs(value)
		persistable := value == 0 || (!math.IsNaN(value) && magnitude >= 1e-100 && magnitude <= 1e25)
		if present != persistable {
			t.Fatalf("Measured(%v) present = %v, want %v", value, present, persistable)
		}
		if !present && got != 0 {
			t.Fatalf("absent Measured(%v) carries %v", value, got)
		}
		if present && value == 0 && (got != 0 || math.Signbit(got)) {
			t.Fatalf("Measured(%v) = %v, want positive zero", value, got)
		}
		if present && value != 0 && got != value {
			t.Fatalf("Measured(%v) = %v", value, got)
		}
		if present && (math.IsNaN(got) || math.IsInf(got, 0)) {
			t.Fatalf("Measured(%v) is not finite", value)
		}
	})
}

func TestMeasurementJSONRoundTripsValueAndPresence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		original := Measured(anyFloat64().Draw(t, "value"))

		encoded, err := json.Marshal(original)
		if err != nil {
			t.Fatalf("Marshal(%v) error = %v", original, err)
		}
		var decoded Measurement
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("Unmarshal(%s) error = %v", encoded, err)
		}

		if decoded != original {
			t.Fatalf("round trip %v -> %s -> %v", original, encoded, decoded)
		}
		if original.IsPresent() == (string(encoded) == "null") {
			t.Fatalf("presence %v encoded as %s", original.IsPresent(), encoded)
		}
	})
}

func TestCompareFollowsItsOperatorAndMirrorsAcrossOperands(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		value := finiteFloat64().Draw(t, "value")
		threshold := rapid.OneOf(rapid.Just(value), finiteFloat64()).Draw(t, "threshold")

		want := map[string]bool{
			"<":  value < threshold,
			"<=": value <= threshold,
			">":  value > threshold,
			">=": value >= threshold,
		}
		for operator, expected := range want {
			if got := compare(operator, value, threshold); got != expected {
				t.Fatalf("compare(%q, %v, %v) = %v", operator, value, threshold, got)
			}
		}
		if compare("<", value, threshold) != compare(">", threshold, value) ||
			compare("<=", value, threshold) != compare(">=", threshold, value) {
			t.Fatalf("operators are not mirrors for %v and %v", value, threshold)
		}
		if compare("<", value, threshold) == compare(">=", value, threshold) ||
			compare(">", value, threshold) == compare("<=", value, threshold) {
			t.Fatalf("operators are not complements for %v and %v", value, threshold)
		}
		unknown := rapid.String().Filter(func(operator string) bool {
			for _, known := range comparisonOperators {
				if operator == known {
					return false
				}
			}
			return true
		}).Draw(t, "unknown")
		if compare(unknown, value, threshold) {
			t.Fatalf("unknown operator %q breached", unknown)
		}
	})
}

func TestMissedSlotsCountsWholeCadencesSinceTheDueSlot(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		nextDue := time.Unix(rapid.Int64Range(1_600_000_000, 2_000_000_000).Draw(t, "next_due"), 0).UTC()
		slot := nextDue.Add(time.Duration(rapid.Int64Range(-int64(EvaluationCadence)*5, int64(EvaluationCadence)*500).Draw(t, "offset_ns")))

		missed := missedSlots(nextDue, slot)

		if !slot.After(nextDue) {
			if missed != 0 {
				t.Fatalf("missedSlots(%v, %v) = %d before the due slot", nextDue, slot, missed)
			}
			return
		}
		low := nextDue.Add(EvaluationCadence * time.Duration(missed))
		high := low.Add(EvaluationCadence)
		if missed < 0 || low.After(slot) || !slot.Before(high) {
			t.Fatalf("missedSlots(%v, %v) = %d", nextDue, slot, missed)
		}
		if missedSlots(time.Time{}, slot) != 0 {
			t.Fatalf("a zero due slot counted missed slots")
		}
	})
}
