package notifications

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
)

type validatable interface {
	Validate() error
}

func TestNotificationEnumsExposeOnlyContractValues(t *testing.T) {
	tests := []struct {
		name string
		got  []string
		want []string
	}{
		{
			name: "work kinds",
			got:  stringsOf(WorkKinds()),
			want: []string{"INTENT", "DEPENDENCY", "DELIVERY"},
		},
		{
			name: "notification kinds",
			got:  stringsOf(NotificationKinds()),
			want: []string{"opening", "recovery", "billing"},
		},
		{
			name: "severities",
			got:  stringsOf(Severities()),
			want: []string{"warning", "critical"},
		},
		{
			name: "delivery states",
			got:  stringsOf(DeliveryStates()),
			want: []string{"pending", "accepted", "confirmed", "failed", "cancelled", "unknown"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !reflect.DeepEqual(tt.got, tt.want) {
				t.Fatalf("values = %v, want %v", tt.got, tt.want)
			}
		})
	}
}

func TestNotificationEnumsRejectUnknownAndNULValues(t *testing.T) {
	tests := []struct {
		name  string
		value validatable
	}{
		{name: "work kind", value: WorkKind("OTHER")},
		{name: "notification kind", value: NotificationKind("opening\x00")},
		{name: "severity", value: Severity("info")},
		{name: "delivery state", value: DeliveryState("finished")},
		{name: "attempt outcome", value: AttemptOutcome("failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.value.Validate(); err == nil {
				t.Fatal("Validate() succeeded")
			}
		})
	}
}

func TestNotificationEnumsRejectUnknownJSON(t *testing.T) {
	tests := []struct {
		name   string
		target any
	}{
		{name: "work kind", target: new(WorkKind)},
		{name: "notification kind", target: new(NotificationKind)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, input := range []string{`"not-a-contract-value"`, `null`, `123`} {
				if err := json.Unmarshal([]byte(input), tt.target); err == nil {
					t.Fatalf("json.Unmarshal(%s) succeeded", input)
				}
			}
		})
	}
}

func TestDeliveryStateTransitionsMatchTheHandoffContract(t *testing.T) {
	want := map[DeliveryState][]DeliveryState{
		DeliveryStatePending: {
			DeliveryStatePending, DeliveryStateAccepted, DeliveryStateFailed,
			DeliveryStateCancelled, DeliveryStateUnknown,
		},
		DeliveryStateAccepted: {
			DeliveryStateAccepted, DeliveryStateConfirmed, DeliveryStateFailed, DeliveryStateUnknown,
		},
	}
	for _, from := range DeliveryStates() {
		for _, next := range DeliveryStates() {
			if got := from.CanBecome(next); got != slices.Contains(want[from], next) {
				t.Errorf("%s can become %s = %t", from, next, got)
			}
		}
		if from.IsTerminal() != (len(want[from]) == 0) {
			t.Errorf("%s terminal = %t", from, from.IsTerminal())
		}
		reached := from == DeliveryStateAccepted || from == DeliveryStateConfirmed
		if from.ReachedTheProvider() != reached {
			t.Errorf("%s reached the provider = %t", from, from.ReachedTheProvider())
		}
	}
	if DeliveryState("finished").IsTerminal() || DeliveryState("finished").CanBecome(DeliveryStatePending) {
		t.Error("an unknown state takes part in the state machine")
	}
}

func stringsOf[T ~string](values []T) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = string(value)
	}
	return result
}
