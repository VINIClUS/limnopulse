package notifications

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/metriccatalog"
)

type AlertSource struct {
	TenantID      string
	RecipientID   string
	EventID       string
	Kind          NotificationKind
	Severity      Severity
	RuleName      string
	AssetID       string
	ComponentID   string
	MetricKey     string
	Operator      string
	Threshold     float64
	ObservedValue *float64
	WindowStart   time.Time
	WindowEnd     time.Time
}

type WebLinks struct {
	BaseURL       string
	AllowInsecure bool
}

type Handoff struct {
	DeliveryID    string
	SubscriberID  string
	EventID       string
	Kind          NotificationKind
	Severity      Severity
	RuleName      string
	AssetID       string
	ComponentID   string
	MetricLabel   string
	Condition     string
	ObservedValue string
	WindowStart   time.Time
	WindowEnd     time.Time
	URL           string
	Billing       BillingContent
}

func NewHandoff(source AlertSource, links WebLinks) (Handoff, error) {
	if source.Kind == NotificationKindBilling {
		return Handoff{}, errors.New("a billing notification is not an alert")
	}
	deliveryID, err := NewDeliveryID(source.EventID, source.Kind, source.RecipientID)
	if err != nil {
		return Handoff{}, err
	}
	subscriberID, err := NewSubscriberID(source.TenantID, source.RecipientID)
	if err != nil {
		return Handoff{}, err
	}
	if err := source.Severity.Validate(); err != nil {
		return Handoff{}, err
	}
	for _, field := range []struct{ name, value string }{
		{"rule name", source.RuleName}, {"asset ID", source.AssetID}, {"operator", source.Operator},
	} {
		if err := validateIdentityField(field.name, field.value); err != nil {
			return Handoff{}, err
		}
	}
	if source.WindowStart.IsZero() || !source.WindowEnd.After(source.WindowStart) {
		return Handoff{}, errors.New("evaluation window is invalid")
	}
	metric, known := metriccatalog.Lookup(source.MetricKey)
	if !known {
		return Handoff{}, errors.New("alert event metric key is unsupported")
	}
	threshold, err := formatQuantityPTBR(source.Threshold, metric.DisplayUnit)
	if err != nil {
		return Handoff{}, err
	}
	observed := ""
	if source.ObservedValue != nil {
		if observed, err = formatQuantityPTBR(roundObservedValue(*source.ObservedValue, source.Threshold), metric.DisplayUnit); err != nil {
			return Handoff{}, err
		}
	}
	link, err := BuildAlertEventURL(links, source.TenantID, source.EventID)
	if err != nil {
		return Handoff{}, err
	}
	return Handoff{
		DeliveryID: deliveryID, SubscriberID: subscriberID, EventID: source.EventID,
		Kind: source.Kind, Severity: source.Severity, RuleName: source.RuleName,
		AssetID: source.AssetID, ComponentID: source.ComponentID, MetricLabel: metric.LabelPTBR,
		Condition: source.Operator + " " + threshold, ObservedValue: observed,
		WindowStart: source.WindowStart.UTC(), WindowEnd: source.WindowEnd.UTC(), URL: link,
	}, nil
}

const (
	observedValuePlaces        = 2
	maximumObservedValuePlaces = 17
)

func BuildAlertEventURL(links WebLinks, tenantID, eventID string) (string, error) {
	base, err := webBase(links)
	if err != nil {
		return "", err
	}
	if err := validateIdentityField("tenant ID", tenantID); err != nil {
		return "", err
	}
	if err := validateIdentityField("event ID", eventID); err != nil {
		return "", err
	}
	return base + "/tenants/" + url.PathEscape(tenantID) + "/alert-events/" + url.PathEscape(eventID), nil
}

func webBase(links WebLinks) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(links.BaseURL))
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" || parsed.RawQuery != "" {
		return "", errors.New("invalid Limnopulse web URL")
	}
	if parsed.Scheme != "https" && (!links.AllowInsecure || parsed.Scheme != "http") {
		return "", errors.New("limnopulse web URL must use HTTPS")
	}
	return parsed.Scheme + "://" + parsed.Host + strings.TrimSuffix(parsed.EscapedPath(), "/"), nil
}

func roundObservedValue(value, threshold float64) float64 {
	for places := observedValuePlaces; places <= maximumObservedValuePlaces; places++ {
		rounded, err := strconv.ParseFloat(strconv.FormatFloat(value, 'f', places, 64), 64)
		if err == nil && cmp.Compare(rounded, threshold) == cmp.Compare(value, threshold) {
			return rounded
		}
	}
	return value
}

func formatQuantityPTBR(value float64, unit string) (string, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "", errors.New("number must be finite")
	}
	if value == 0 {
		value = 0
	}
	digits, negative := strings.CutPrefix(strconv.FormatFloat(value, 'f', -1, 64), "-")
	integer, fraction, fractional := strings.Cut(digits, ".")
	for index := len(integer) - 3; index > 0; index -= 3 {
		integer = integer[:index] + "." + integer[index:]
	}
	if negative {
		integer = "-" + integer
	}
	if fractional {
		integer += "," + fraction
	}
	return integer + " " + unit, nil
}

type RunOutcome string

const (
	RunOutcomeProcessing RunOutcome = "processing"
	RunOutcomeConfirmed  RunOutcome = "confirmed"
	RunOutcomeFailed     RunOutcome = "failed"
)

type Run struct {
	Outcome     RunOutcome
	FailedSteps int
}

type HandoffErrorClass string

const (
	HandoffErrorPermanent HandoffErrorClass = "permanent"
	HandoffErrorRetryable HandoffErrorClass = "retryable"
	HandoffErrorAmbiguous HandoffErrorClass = "ambiguous"
)

type HandoffError struct {
	Class      HandoffErrorClass
	Detail     string
	RetryAfter time.Duration
}

func (err *HandoffError) Error() string {
	return fmt.Sprintf("notification handoff is %s: %s", err.Class, err.Detail)
}

func ClassifyHandoffError(err error) (HandoffErrorClass, time.Duration) {
	var handoff *HandoffError
	if !errors.As(err, &handoff) {
		return HandoffErrorAmbiguous, 0
	}
	return handoff.Class, handoff.RetryAfter
}
