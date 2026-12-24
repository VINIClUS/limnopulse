package notifications

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/VINIClUS/limnopulse/internal/metriccatalog"
)

type handoffVector struct {
	Name  string `json:"name"`
	Input struct {
		TenantID      string           `json:"tenant_id"`
		RecipientID   string           `json:"recipient_id"`
		EventID       string           `json:"event_id"`
		Kind          NotificationKind `json:"kind"`
		Severity      Severity         `json:"severity"`
		RuleName      string           `json:"rule_name"`
		AssetID       string           `json:"asset_id"`
		ComponentID   *string          `json:"component_id"`
		MetricKey     string           `json:"metric_key"`
		Operator      string           `json:"operator"`
		Threshold     float64          `json:"threshold"`
		ObservedValue *float64         `json:"observed_value"`
		WindowStart   time.Time        `json:"window_start"`
		WindowEnd     time.Time        `json:"window_end"`
		WebURL        string           `json:"web_url"`
	} `json:"input"`
	OutboxID   string `json:"outbox_id"`
	DeliveryID string `json:"delivery_id"`
	Trigger    struct {
		To struct {
			SubscriberID string `json:"subscriberId"`
		} `json:"to"`
		Payload struct {
			MetricLabel   string `json:"metricLabel"`
			Condition     string `json:"condition"`
			ObservedValue string `json:"observedValue"`
			URL           string `json:"url"`
		} `json:"payload"`
	} `json:"trigger"`
}

func (vector handoffVector) source() AlertSource {
	input := vector.Input
	component := ""
	if input.ComponentID != nil {
		component = *input.ComponentID
	}
	return AlertSource{
		TenantID: input.TenantID, RecipientID: input.RecipientID, EventID: input.EventID,
		Kind: input.Kind, Severity: input.Severity, RuleName: input.RuleName,
		AssetID: input.AssetID, ComponentID: component, MetricKey: input.MetricKey,
		Operator: input.Operator, Threshold: input.Threshold, ObservedValue: input.ObservedValue,
		WindowStart: input.WindowStart, WindowEnd: input.WindowEnd,
	}
}

func handoffVectors(t *testing.T) []handoffVector {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "notification_handoff_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		SchemaVersion int             `json:"schema_version"`
		Vectors       []handoffVector `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.SchemaVersion != 1 || len(fixture.Vectors) == 0 {
		t.Fatalf("fixture version %d with %d vectors", fixture.SchemaVersion, len(fixture.Vectors))
	}
	return fixture.Vectors
}

func TestHandoffMatchesTheSharedVectors(t *testing.T) {
	for _, vector := range handoffVectors(t) {
		t.Run(vector.Name, func(t *testing.T) {
			handoff, err := NewHandoff(vector.source(), WebLinks{BaseURL: vector.Input.WebURL})
			if err != nil {
				t.Fatal(err)
			}
			if got := OutboxID(vector.Input.EventID, vector.Input.Kind); got != vector.OutboxID {
				t.Errorf("outbox ID = %q, want %q", got, vector.OutboxID)
			}
			if handoff.DeliveryID != vector.DeliveryID || handoff.SubscriberID != vector.Trigger.To.SubscriberID {
				t.Errorf("identities = %q and %q", handoff.DeliveryID, handoff.SubscriberID)
			}
			want := vector.Trigger.Payload
			got := [4]string{handoff.MetricLabel, handoff.Condition, handoff.ObservedValue, handoff.URL}
			if got != [4]string{want.MetricLabel, want.Condition, want.ObservedValue, want.URL} {
				t.Errorf("content = %q, want %+v", got, want)
			}
		})
	}
}

func TestHandoffRefusesAnUnusableSource(t *testing.T) {
	infinite := math.Inf(1)
	for name, change := range map[string]func(*AlertSource){
		"tenant":             func(source *AlertSource) { source.TenantID = "" },
		"recipient":          func(source *AlertSource) { source.RecipientID = "a\x00b" },
		"event":              func(source *AlertSource) { source.EventID = "" },
		"kind":               func(source *AlertSource) { source.Kind = "other" },
		"severity":           func(source *AlertSource) { source.Severity = "info" },
		"rule name":          func(source *AlertSource) { source.RuleName = "" },
		"asset":              func(source *AlertSource) { source.AssetID = "" },
		"operator":           func(source *AlertSource) { source.Operator = "" },
		"metric":             func(source *AlertSource) { source.MetricKey = "water.unknown" },
		"threshold":          func(source *AlertSource) { source.Threshold = math.NaN() },
		"observed value":     func(source *AlertSource) { source.ObservedValue = &infinite },
		"empty window":       func(source *AlertSource) { source.WindowEnd = source.WindowStart },
		"missing window":     func(source *AlertSource) { source.WindowStart = time.Time{} },
		"identifier control": func(source *AlertSource) { source.AssetID = "\x00" },
	} {
		t.Run(name, func(t *testing.T) {
			source := handoffVectors(t)[0].source()
			change(&source)
			if handoff, err := NewHandoff(source, WebLinks{BaseURL: "https://limnopulse.com"}); err == nil {
				t.Fatalf("handoff = %+v", handoff)
			}
		})
	}
}

func TestAlertEventLinksNeedASecureBaseAndEscapeIdentifiers(t *testing.T) {
	got, err := BuildAlertEventURL(WebLinks{BaseURL: "https://limnopulse.com/app/"}, "tnt/1", "alert 1?x")
	if err != nil || got != "https://limnopulse.com/app/tenants/tnt%2F1/alert-events/alert%201%3Fx" {
		t.Fatalf("url = %q, %v", got, err)
	}
	if _, err := BuildAlertEventURL(WebLinks{BaseURL: "http://127.0.0.1:5173", AllowInsecure: true}, "t", "e"); err != nil {
		t.Fatalf("local link: %v", err)
	}
	for _, base := range []string{
		"", "limnopulse.com", "http://limnopulse.com", "ftp://limnopulse.com",
		"https://user@limnopulse.com", "https://limnopulse.com?x=1", "https://limnopulse.com#x",
	} {
		if link, err := BuildAlertEventURL(WebLinks{BaseURL: base}, "t", "e"); err == nil {
			t.Errorf("base %q gave %q", base, link)
		}
	}
}

func TestQuantitiesKeepEveryDigitInBrazilianNotation(t *testing.T) {
	for value, want := range map[float64]string{
		0: "0 mg/L", math.Copysign(0, -1): "0 mg/L", 3.25: "3,25 mg/L", 1234567.5: "1.234.567,5 mg/L",
		-1234: "-1.234 mg/L", 999: "999 mg/L",
	} {
		if got, err := formatQuantityPTBR(value, "mg/L"); err != nil || got != want {
			t.Errorf("formatQuantityPTBR(%v) = %q, %v", value, got, err)
		}
	}
	rapid.Check(t, func(t *rapid.T) {
		value := rapid.Float64Range(-1e12, 1e12).Draw(t, "value")
		got, err := formatQuantityPTBR(value, "u")
		if err != nil {
			t.Fatal(err)
		}
		plain := strings.ReplaceAll(strings.ReplaceAll(strings.TrimSuffix(got, " u"), ".", ""), ",", ".")
		var back float64
		if _, err := fmt.Sscan(plain, &back); err != nil || back != value {
			t.Fatalf("%q reads back as %v, want %v (%v)", got, back, value, err)
		}
	})
}

func TestObservedValuesAreShortUnlessThatContradictsTheThreshold(t *testing.T) {
	for _, example := range []struct {
		value, threshold float64
		want             string
	}{
		{27.900000000000002, 27, "27,9 °C"},
		{5.926666666666667, 6, "5,93 °C"},
		{27.001, 27, "27,001 °C"},
		{26.9996, 27, "26,9996 °C"},
		{27.000012345, 27, "27,00001 °C"},
		{27, 27, "27 °C"},
	} {
		source := handoffVectors(t)[0].source()
		source.MetricKey, source.Threshold, source.ObservedValue = "water.temperature", example.threshold, &example.value
		handoff, err := NewHandoff(source, WebLinks{BaseURL: "https://limnopulse.com"})
		if err != nil || handoff.ObservedValue != example.want {
			t.Errorf("observed %v against %v = %q, %v", example.value, example.threshold, handoff.ObservedValue, err)
		}
	}
	rapid.Check(t, func(t *rapid.T) {
		threshold := rapid.Float64Range(-1e6, 1e6).Draw(t, "threshold")
		value := threshold + rapid.Float64Range(-2, 2).Draw(t, "distance")
		rounded := roundObservedValue(value, threshold)
		if cmp.Compare(rounded, threshold) != cmp.Compare(value, threshold) || math.Abs(rounded-value) > 0.0051 {
			t.Fatalf("observed %v against %v rounds to %v", value, threshold, rounded)
		}
	})
}

func TestHandoffsKeepTheirIdentityWhateverTheEvaluationSays(t *testing.T) {
	base := handoffVectors(t)[0].source()
	want, err := NewHandoff(base, WebLinks{BaseURL: "https://limnopulse.com"})
	if err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		source := base
		source.RuleName = rapid.StringMatching(`[A-Za-z ]{1,20}`).Draw(t, "rule")
		source.Severity = rapid.SampledFrom(Severities()).Draw(t, "severity")
		source.Threshold = rapid.Float64Range(-100, 100).Draw(t, "threshold")
		source.MetricKey = rapid.SampledFrom([]string{"water.dissolved_oxygen", "water.temperature"}).Draw(t, "metric")
		if _, known := metriccatalog.Lookup(source.MetricKey); !known {
			t.Skip("metric left the catalog")
		}
		got, err := NewHandoff(source, WebLinks{BaseURL: "https://limnopulse.com"})
		if err != nil || got.DeliveryID != want.DeliveryID || got.SubscriberID != want.SubscriberID || got.URL != want.URL {
			t.Fatalf("handoff = %+v, %v", got, err)
		}
	})
}

func TestAnUnclassifiedFailureIsAmbiguous(t *testing.T) {
	if class, _ := ClassifyHandoffError(errors.New("socket closed")); class != HandoffErrorAmbiguous {
		t.Fatalf("class = %q", class)
	}
	wrapped := fmt.Errorf("trigger: %w", &HandoffError{Class: HandoffErrorRetryable, RetryAfter: time.Minute})
	if class, wait := ClassifyHandoffError(wrapped); class != HandoffErrorRetryable || wait != time.Minute {
		t.Fatalf("class = %q, wait = %s", class, wait)
	}
}
