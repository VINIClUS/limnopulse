package notifications

import (
	"encoding/json"
	"fmt"
	"slices"
)

type WorkKind string

const (
	WorkKindIntent     WorkKind = "INTENT"
	WorkKindDependency WorkKind = "DEPENDENCY"
	WorkKindDelivery   WorkKind = "DELIVERY"
)

func (kind WorkKind) Validate() error {
	switch kind {
	case WorkKindIntent, WorkKindDependency, WorkKindDelivery:
		return nil
	default:
		return fmt.Errorf("unknown work kind %q", kind)
	}
}

func (kind *WorkKind) UnmarshalText(text []byte) error {
	return assignEnum(kind, text, WorkKind.Validate)
}

func (kind *WorkKind) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(kind, data, WorkKind.Validate)
}

func WorkKinds() []WorkKind {
	return []WorkKind{WorkKindIntent, WorkKindDependency, WorkKindDelivery}
}

type NotificationKind string

const (
	NotificationKindOpening  NotificationKind = "opening"
	NotificationKindRecovery NotificationKind = "recovery"
	NotificationKindBilling  NotificationKind = "billing"
)

func (kind NotificationKind) Validate() error {
	switch kind {
	case NotificationKindOpening, NotificationKindRecovery, NotificationKindBilling:
		return nil
	default:
		return fmt.Errorf("unknown notification kind %q", kind)
	}
}

func (kind *NotificationKind) UnmarshalText(text []byte) error {
	return assignEnum(kind, text, NotificationKind.Validate)
}

func (kind *NotificationKind) UnmarshalJSON(data []byte) error {
	return unmarshalEnumJSON(kind, data, NotificationKind.Validate)
}

func NotificationKinds() []NotificationKind {
	return []NotificationKind{NotificationKindOpening, NotificationKindRecovery, NotificationKindBilling}
}

type Severity string

const (
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

func (severity Severity) Validate() error {
	switch severity {
	case SeverityWarning, SeverityCritical:
		return nil
	default:
		return fmt.Errorf("unknown severity %q", severity)
	}
}

func Severities() []Severity {
	return []Severity{SeverityWarning, SeverityCritical}
}

type DeliveryState string

const (
	DeliveryStatePending   DeliveryState = "pending"
	DeliveryStateAccepted  DeliveryState = "accepted"
	DeliveryStateConfirmed DeliveryState = "confirmed"
	DeliveryStateFailed    DeliveryState = "failed"
	DeliveryStateCancelled DeliveryState = "cancelled"
	DeliveryStateUnknown   DeliveryState = "unknown"
)

var deliveryTransitions = map[DeliveryState][]DeliveryState{
	DeliveryStatePending: {
		DeliveryStatePending, DeliveryStateAccepted, DeliveryStateFailed,
		DeliveryStateCancelled, DeliveryStateUnknown,
	},
	DeliveryStateAccepted: {
		DeliveryStateAccepted, DeliveryStateConfirmed, DeliveryStateFailed, DeliveryStateUnknown,
	},
	DeliveryStateConfirmed: {},
	DeliveryStateFailed:    {},
	DeliveryStateCancelled: {},
	DeliveryStateUnknown:   {},
}

func (state DeliveryState) Validate() error {
	if _, known := deliveryTransitions[state]; !known {
		return fmt.Errorf("unknown delivery state %q", state)
	}
	return nil
}

func (state DeliveryState) CanBecome(next DeliveryState) bool {
	return slices.Contains(deliveryTransitions[state], next)
}

func (state DeliveryState) IsTerminal() bool {
	return state.Validate() == nil && len(deliveryTransitions[state]) == 0
}

func (state DeliveryState) ReachedTheProvider() bool {
	return state == DeliveryStateAccepted || state == DeliveryStateConfirmed
}

func DeliveryStates() []DeliveryState {
	return []DeliveryState{
		DeliveryStatePending, DeliveryStateAccepted, DeliveryStateConfirmed,
		DeliveryStateFailed, DeliveryStateCancelled, DeliveryStateUnknown,
	}
}

type AttemptOutcome string

const (
	AttemptOutcomeStarted  AttemptOutcome = "started"
	AttemptOutcomeRejected AttemptOutcome = "rejected"
)

func (outcome AttemptOutcome) Validate() error {
	switch outcome {
	case AttemptOutcomeStarted, AttemptOutcomeRejected:
		return nil
	default:
		return fmt.Errorf("unknown attempt outcome %q", outcome)
	}
}

func assignEnum[T ~string](target *T, text []byte, validate func(T) error) error {
	candidate := T(text)
	if err := validate(candidate); err != nil {
		return err
	}
	*target = candidate
	return nil
}

func unmarshalEnumJSON[T ~string](target *T, data []byte, validate func(T) error) error {
	var decoded *string
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded == nil {
		return fmt.Errorf("enum value must be a non-null string")
	}
	return assignEnum(target, []byte(*decoded), validate)
}
