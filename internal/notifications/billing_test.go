package notifications

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"pgregory.net/rapid"
)

type billingVector struct {
	Name  string `json:"name"`
	Input struct {
		TenantID    string      `json:"tenant_id"`
		RecipientID string      `json:"recipient_id"`
		Step        BillingStep `json:"step"`
		CausedAt    time.Time   `json:"caused_at"`
		Round       int64       `json:"round"`
		EffectiveAt time.Time   `json:"effective_at"`
		SendUntil   time.Time   `json:"send_until"`
		CreatedAt   time.Time   `json:"created_at"`
		WebURL      string      `json:"web_url"`
	} `json:"input"`
	OutboxID string `json:"outbox_id"`
	Record   struct {
		PartitionKey string `json:"relay_gsi_pk"`
		SortKey      string `json:"relay_gsi_sk"`
	} `json:"record"`
	DeliveryID string `json:"delivery_id"`
	Trigger    struct {
		To struct {
			SubscriberID string `json:"subscriberId"`
		} `json:"to"`
		Payload struct {
			Step     BillingStep `json:"step"`
			Date     string      `json:"date"`
			TenantID string      `json:"tenantId"`
			URL      string      `json:"url"`
		} `json:"payload"`
	} `json:"trigger"`
}

func billingVectors(t *testing.T) []billingVector {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "billing_notice_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		SchemaVersion int             `json:"schema_version"`
		Vectors       []billingVector `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.SchemaVersion != 1 || len(fixture.Vectors) == 0 {
		t.Fatalf("fixture version %d with %d vectors", fixture.SchemaVersion, len(fixture.Vectors))
	}
	return fixture.Vectors
}

func (vector billingVector) notice() BillingNotice {
	return BillingNotice{
		TenantID: vector.Input.TenantID, OutboxID: vector.OutboxID, Step: vector.Input.Step,
		CausedAt: vector.Input.CausedAt, Round: vector.Input.Round,
		EffectiveAt: vector.Input.EffectiveAt, SendUntil: vector.Input.SendUntil,
	}
}

func TestBillingHandoffMatchesTheSharedVectors(t *testing.T) {
	for _, vector := range billingVectors(t) {
		t.Run(vector.Name, func(t *testing.T) {
			handoff, err := NewBillingHandoff(vector.notice(), vector.Input.RecipientID, WebLinks{BaseURL: vector.Input.WebURL})
			if err != nil {
				t.Fatal(err)
			}
			payload := vector.Trigger.Payload
			want := Handoff{
				DeliveryID: vector.DeliveryID, SubscriberID: vector.Trigger.To.SubscriberID,
				Kind: NotificationKindBilling, URL: payload.URL,
				Billing: BillingContent{Step: payload.Step, Date: payload.Date, TenantID: payload.TenantID},
			}
			if handoff != want {
				t.Errorf("handoff = %+v, want %+v", handoff, want)
			}
			index, err := BuildRelayIndexKey(
				WorkKindIntent, vector.Input.TenantID, vector.OutboxID, vector.Input.CreatedAt,
			)
			if err != nil || index.PartitionKey != vector.Record.PartitionKey || index.SortKey != vector.Record.SortKey {
				t.Errorf("relay key = %+v, %v", index, err)
			}
		})
	}
}

func TestABillingNoticeMustMatchItsIdentity(t *testing.T) {
	for name, change := range map[string]func(*BillingNotice){
		"tenant":    func(notice *BillingNotice) { notice.TenantID = "tnt_2" },
		"no tenant": func(notice *BillingNotice) { notice.TenantID = "" },
		"step":      func(notice *BillingNotice) { notice.Step = BillingStepStopped },
		"no step":   func(notice *BillingNotice) { notice.Step = "reminder" },
		"cause":     func(notice *BillingNotice) { notice.CausedAt = notice.CausedAt.Add(time.Microsecond) },
		"no cause":  func(notice *BillingNotice) { notice.CausedAt = time.Time{} },
		"round":     func(notice *BillingNotice) { notice.Round++ },
		"no round":  func(notice *BillingNotice) { notice.Round = 0 },
		"no date":   func(notice *BillingNotice) { notice.EffectiveAt = time.Time{} },
		"no limit":  func(notice *BillingNotice) { notice.SendUntil = time.Time{} },
		"alert ID":  func(notice *BillingNotice) { notice.OutboxID = OutboxID("event", NotificationKindOpening) },
	} {
		notice := billingVectors(t)[0].notice()
		change(&notice)
		if _, err := NewBillingHandoff(notice, "user_1", WebLinks{BaseURL: "https://limnopulse.com"}); err == nil {
			t.Errorf("%s: accepted %+v", name, notice)
		}
	}
}

func TestABillingHandoffNeedsARecipientAndASafeLink(t *testing.T) {
	notice := billingVectors(t)[0].notice()
	if _, err := NewBillingHandoff(notice, "", WebLinks{BaseURL: "https://limnopulse.com"}); err == nil {
		t.Error("a notice without a recipient was accepted")
	}
	if _, err := NewBillingHandoff(notice, "user_1", WebLinks{BaseURL: "http://limnopulse.com"}); err == nil {
		t.Error("a link without TLS was accepted")
	}
}

func TestABillingKindIsNeverAnAlertSource(t *testing.T) {
	source := handoffVectors(t)[0].source()
	source.Kind = NotificationKindBilling
	if _, err := NewHandoff(source, WebLinks{BaseURL: "https://limnopulse.com"}); err == nil {
		t.Error("an alert was built for the billing kind")
	}
	for _, status := range []OutboxStatus{OutboxStatusReady, OutboxStatusBlocked} {
		if _, err := ClassifyOutboxRelayWork(NotificationKindBilling, status); err == nil {
			t.Errorf("an evaluator can write a billing notice with the status %s", status)
		}
	}
}

func TestANoticeIsSilencedExactlyByItsCancellationOrItsLimit(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		limit := time.Unix(rapid.Int64Range(0, 1_000_000).Draw(t, "limit"), 0)
		now := limit.Add(time.Duration(rapid.Int64Range(-5, 5).Draw(t, "offset")))
		notice := BillingNotice{SendUntil: limit}
		if rapid.Bool().Draw(t, "cancelled") {
			notice.CancelledAt = limit.Add(-time.Hour)
		}
		want := SettlementReason("")
		if !now.Before(limit) {
			want = ReasonNoticeExpired
		}
		if !notice.CancelledAt.IsZero() {
			want = ReasonNoticeCancelled
		}
		if got := notice.SilencedBy(now); got != want {
			t.Fatalf("silenced by %q, want %q", got, want)
		}
	})
}
