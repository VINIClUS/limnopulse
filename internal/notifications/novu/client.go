package novu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
)

const maxResponseBytes = 4 << 20

type Client struct {
	baseURL   string
	secretKey string
	timeout   time.Duration
	http      *http.Client
	now       func() time.Time
}

func NewClient(baseURL, secretKey string, timeout time.Duration) (*Client, error) {
	if baseURL == "" || secretKey == "" || timeout <= 0 {
		return nil, errors.New("novu client is not configured")
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"), secretKey: secretKey, timeout: timeout,
		http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
		now: time.Now,
	}, nil
}

type triggerRecipient struct {
	SubscriberID string `json:"subscriberId"`
}

type triggerPayload struct {
	Kind          string `json:"kind"`
	EventID       string `json:"eventId"`
	RuleName      string `json:"ruleName"`
	AssetID       string `json:"assetId"`
	MetricLabel   string `json:"metricLabel"`
	Condition     string `json:"condition"`
	WindowStart   string `json:"windowStart"`
	WindowEnd     string `json:"windowEnd"`
	URL           string `json:"url"`
	ComponentID   string `json:"componentId,omitempty"`
	ObservedValue string `json:"observedValue,omitempty"`
}

type billingPayload struct {
	Kind     string `json:"kind"`
	Step     string `json:"step"`
	Date     string `json:"date"`
	TenantID string `json:"tenantId"`
	URL      string `json:"url"`
}

type triggerRequest struct {
	Name          string           `json:"name"`
	To            triggerRecipient `json:"to"`
	Payload       any              `json:"payload"`
	TransactionID string           `json:"transactionId"`
}

func newTriggerRequest(handoff notifications.Handoff) (triggerRequest, error) {
	request := triggerRequest{
		To: triggerRecipient{SubscriberID: handoff.SubscriberID}, TransactionID: handoff.DeliveryID,
	}
	switch handoff.Kind {
	case notifications.NotificationKindOpening, notifications.NotificationKindRecovery:
		request.Name = "alert-" + string(handoff.Severity)
		request.Payload = triggerPayload{
			Kind: string(handoff.Kind), EventID: handoff.EventID, RuleName: handoff.RuleName,
			AssetID: handoff.AssetID, MetricLabel: handoff.MetricLabel, Condition: handoff.Condition,
			WindowStart: handoff.WindowStart.UTC().Format(time.RFC3339),
			WindowEnd:   handoff.WindowEnd.UTC().Format(time.RFC3339),
			URL:         handoff.URL, ComponentID: handoff.ComponentID, ObservedValue: handoff.ObservedValue,
		}
	case notifications.NotificationKindBilling:
		request.Name = "billing-notice"
		request.Payload = billingPayload{
			Kind: string(handoff.Kind), Step: string(handoff.Billing.Step), Date: handoff.Billing.Date,
			TenantID: handoff.Billing.TenantID, URL: handoff.URL,
		}
	default:
		return triggerRequest{}, handoff.Kind.Validate()
	}
	return request, nil
}

func (client *Client) Trigger(ctx context.Context, handoff notifications.Handoff) error {
	request, err := newTriggerRequest(handoff)
	if err != nil {
		return failure(notifications.HandoffErrorPermanent, "notification kind has no workflow")
	}
	body, err := json.Marshal(request)
	if err != nil {
		return failure(notifications.HandoffErrorPermanent, "request cannot be encoded")
	}
	content, err := client.call(ctx, http.MethodPost, "/v1/events/trigger", body)
	if err != nil {
		return err
	}
	var response struct {
		Data struct {
			Status string `json:"status"`
		} `json:"data"`
	}
	if json.Unmarshal(content, &response) != nil {
		return failure(notifications.HandoffErrorAmbiguous, "trigger response is malformed")
	}
	switch response.Data.Status {
	case "processed":
		return nil
	case "trigger_not_active", "no_workflow_steps_defined", "no_workflow_active_steps_defined",
		"subscriber_id_missing", "no_tenant_found", "invalid_recipients":
		return failure(notifications.HandoffErrorPermanent, "trigger was not processed")
	default:
		return failure(notifications.HandoffErrorAmbiguous, "trigger status is not recognized")
	}
}

func (client *Client) LookupRun(ctx context.Context, deliveryID string) (notifications.Run, bool, error) {
	content, err := client.call(
		ctx, http.MethodGet, "/v1/notifications?transactionId="+url.QueryEscape(deliveryID), nil,
	)
	if err != nil {
		return notifications.Run{}, false, err
	}
	var response struct {
		Data *[]struct {
			TransactionID string `json:"transactionId"`
			Jobs          []job  `json:"jobs"`
		} `json:"data"`
	}
	if json.Unmarshal(content, &response) != nil || response.Data == nil {
		return notifications.Run{}, false, failure(notifications.HandoffErrorAmbiguous, "run list is malformed")
	}
	var runs []notifications.Run
	for _, item := range *response.Data {
		if item.TransactionID == "" || item.TransactionID == deliveryID {
			runs = append(runs, summarizeRun(channelStatuses(item.Jobs)))
		}
	}
	if len(runs) == 0 {
		return notifications.Run{}, false, nil
	}
	return combineRuns(runs), true, nil
}

func (client *Client) call(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, client.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, client.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, failure(notifications.HandoffErrorPermanent, "request cannot be built")
	}
	request.Header.Set("Authorization", "ApiKey "+client.secretKey)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "limnopulse-relay")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.http.Do(request)
	if err != nil {
		return nil, failure(notifications.HandoffErrorAmbiguous, "request did not complete")
	}
	defer func() { _ = response.Body.Close() }()
	content, readErr := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes))
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		if readErr != nil {
			return nil, failure(notifications.HandoffErrorAmbiguous, "response was interrupted")
		}
		return content, nil
	}
	return nil, &notifications.HandoffError{
		Class: classifyStatus(response.StatusCode), Detail: fmt.Sprintf("HTTP %d", response.StatusCode),
		RetryAfter: retryAfter(response.Header.Get("Retry-After"), client.now()),
	}
}

func classifyStatus(status int) notifications.HandoffErrorClass {
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusTooManyRequests:
		return notifications.HandoffErrorRetryable
	case http.StatusRequestTimeout, http.StatusConflict:
		return notifications.HandoffErrorAmbiguous
	}
	if status >= 400 && status < 500 {
		return notifications.HandoffErrorPermanent
	}
	return notifications.HandoffErrorAmbiguous
}

func retryAfter(header string, now time.Time) time.Duration {
	delay := time.Duration(0)
	if seconds, err := strconv.ParseInt(strings.TrimSpace(header), 10, 32); err == nil {
		delay = time.Duration(seconds) * time.Second
	} else if at, err := http.ParseTime(header); err == nil {
		delay = at.Sub(now)
	}
	return min(max(delay, 0), notifications.HandoffHorizon)
}

func failure(class notifications.HandoffErrorClass, detail string) error {
	return &notifications.HandoffError{Class: class, Detail: detail}
}
