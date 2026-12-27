package novu

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
)

func TestABillingTriggerSendsExactlyTheSharedVectors(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "billing_notice_vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Name  string `json:"name"`
			Input struct {
				TenantID    string    `json:"tenant_id"`
				RecipientID string    `json:"recipient_id"`
				Step        string    `json:"step"`
				CausedAt    time.Time `json:"caused_at"`
				Round       int64     `json:"round"`
				EffectiveAt time.Time `json:"effective_at"`
				SendUntil   time.Time `json:"send_until"`
				WebURL      string    `json:"web_url"`
			} `json:"input"`
			OutboxID string `json:"outbox_id"`
			Trigger  any    `json:"trigger"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Vectors) == 0 {
		t.Fatalf("%d vectors, %v", len(fixture.Vectors), err)
	}
	for _, vector := range fixture.Vectors {
		input := vector.Input
		handoff, err := notifications.NewBillingHandoff(notifications.BillingNotice{
			TenantID: input.TenantID, OutboxID: vector.OutboxID, Step: notifications.BillingStep(input.Step),
			CausedAt: input.CausedAt, Round: input.Round, EffectiveAt: input.EffectiveAt, SendUntil: input.SendUntil,
		}, input.RecipientID, notifications.WebLinks{BaseURL: input.WebURL})
		if err != nil {
			t.Fatal(err)
		}
		var sent any
		client := serve(t, 5*time.Second, func(response http.ResponseWriter, request *http.Request) {
			if err := json.NewDecoder(request.Body).Decode(&sent); err != nil {
				t.Error(err)
			}
			response.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(response, `{"data":{"acknowledged":true,"status":"processed"}}`)
		})
		if err := client.Trigger(context.Background(), handoff); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(sent, vector.Trigger) {
			t.Errorf("%s: sent %v, want %v", vector.Name, sent, vector.Trigger)
		}
	}
}

func TestAKindWithoutAWorkflowIsNeverSent(t *testing.T) {
	calls := 0
	client := serve(t, 5*time.Second, func(http.ResponseWriter, *http.Request) { calls++ })
	err := client.Trigger(context.Background(), notifications.Handoff{Kind: "invoice", Severity: "critical"})
	if class, _ := notifications.ClassifyHandoffError(err); class != notifications.HandoffErrorPermanent || calls != 0 {
		t.Fatalf("class = %s after %d calls: %v", class, calls, err)
	}
}

func TestAMissingBillingWorkflowIsADefiniteRejection(t *testing.T) {
	client := answer(t, http.StatusUnprocessableEntity, `{"message":"workflow_not_found"}`)
	err := client.Trigger(context.Background(), notifications.Handoff{Kind: notifications.NotificationKindBilling})
	if class, _ := notifications.ClassifyHandoffError(err); class != notifications.HandoffErrorPermanent {
		t.Fatalf("class = %s: %v", class, err)
	}
}
