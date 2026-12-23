package relay

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/VINIClUS/limnopulse/internal/notifications"
	relayconfig "github.com/VINIClUS/limnopulse/internal/notifications/relay/config"
)

type distantStore struct {
	fakeStore
	latency time.Duration
}

func (store *distantStore) QueryDue(ctx context.Context, request DueRequest) (DuePage, error) {
	select {
	case <-time.After(store.latency):
		return store.fakeStore.QueryDue(ctx, request)
	case <-ctx.Done():
		return DuePage{}, ctx.Err()
	}
}

func TestDiscoveryFinishesInTimeFarFromTheDatabase(t *testing.T) {
	values := map[string]string{
		"AWS_REGION": "us-east-2", "DYNAMODB_DOMAIN_TABLE": "domain",
		"LIMNOPULSE_WEB_URL": "https://app.example.com", "NOVU_SECRET_KEY": "key",
		"APP_ENV": "prod", "NOTIFICATION_HANDOFF_ENABLED": "true",
	}
	config, err := relayconfig.Load(nil, func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		store := &distantStore{
			fakeStore: fakeStore{pages: make(map[lanePageKey][]DuePage)}, latency: 250 * time.Millisecond,
		}
		summary := Runner{Store: store, Courier: fakeCourier{}}.Run(context.Background(), config)
		if summary.ExitCode != ExitSuccess || !summary.BacklogMeasured ||
			len(store.queries) != 3*notifications.RelayBucketCount {
			t.Fatalf("%d queries, summary = %+v", len(store.queries), summary)
		}
	})
}
