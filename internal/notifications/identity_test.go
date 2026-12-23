package notifications

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type identityFixture struct {
	SchemaVersion int           `json:"schema_version"`
	RelayVectors  []relayVector `json:"relay_vectors"`
}

type relayVector struct {
	WorkKind  WorkKind `json:"work_kind"`
	TenantID  string   `json:"tenant_id"`
	ItemID    string   `json:"item_id"`
	Scheduled string   `json:"scheduled_at"`
	Bucket    int      `json:"bucket"`
	GSIPK     string   `json:"gsi_pk"`
	GSISK     string   `json:"gsi_sk"`
}

func TestIdentityGoldenVectors(t *testing.T) {
	fixture := loadIdentityFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("fixture schema version = %d, want 1", fixture.SchemaVersion)
	}

	for _, vector := range fixture.RelayVectors {
		vector := vector
		t.Run("relay/"+string(vector.WorkKind), func(t *testing.T) {
			scheduledAt, err := time.Parse(time.RFC3339Nano, vector.Scheduled)
			if err != nil {
				t.Fatalf("parse fixture timestamp: %v", err)
			}

			bucket, err := RelayBucket(vector.WorkKind, vector.TenantID, vector.ItemID)
			if err != nil {
				t.Fatalf("RelayBucket() error = %v", err)
			}
			if bucket != vector.Bucket {
				t.Fatalf("RelayBucket() = %d, want %d", bucket, vector.Bucket)
			}

			key, err := BuildRelayIndexKey(vector.WorkKind, vector.TenantID, vector.ItemID, scheduledAt)
			if err != nil {
				t.Fatalf("BuildRelayIndexKey() error = %v", err)
			}
			if key.Bucket != vector.Bucket || key.PartitionKey != vector.GSIPK || key.SortKey != vector.GSISK {
				t.Fatalf("BuildRelayIndexKey() = %#v, want bucket=%d pk=%q sk=%q", key, vector.Bucket, vector.GSIPK, vector.GSISK)
			}
		})
	}
}

func TestRelayIdentityRejectsEmptyUnknownAndNULInputs(t *testing.T) {
	tests := []struct {
		name     string
		workKind WorkKind
		tenantID string
		itemID   string
	}{
		{name: "empty work kind", workKind: "", tenantID: "tnt_1", itemID: "item_1"},
		{name: "unknown work kind", workKind: "OTHER", tenantID: "tnt_1", itemID: "item_1"},
		{name: "NUL work kind", workKind: "INTENT\x00", tenantID: "tnt_1", itemID: "item_1"},
		{name: "empty tenant", workKind: WorkKindIntent, tenantID: "", itemID: "item_1"},
		{name: "NUL tenant", workKind: WorkKindIntent, tenantID: "tnt\x00one", itemID: "item_1"},
		{name: "empty item", workKind: WorkKindIntent, tenantID: "tnt_1", itemID: ""},
		{name: "NUL item", workKind: WorkKindIntent, tenantID: "tnt_1", itemID: "item\x00one"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := RelayBucket(tt.workKind, tt.tenantID, tt.itemID); err == nil {
				t.Fatal("RelayBucket() succeeded")
			}
		})
	}
}

func loadIdentityFixture(t *testing.T) identityFixture {
	t.Helper()
	path := filepath.Join("..", "..", "testdata", "notification_identity_vectors.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read identity fixture: %v", err)
	}
	var fixture identityFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode identity fixture: %v", err)
	}
	return fixture
}
