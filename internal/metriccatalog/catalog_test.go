package metriccatalog

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

type generatedCatalog struct {
	CatalogVersion string            `json:"catalog_version"`
	Metrics        []generatedMetric `json:"metrics"`
}

type generatedMetric struct {
	MetricKey   string `json:"metric_key"`
	LabelPTBR   string `json:"label_pt_br"`
	DisplayUnit string `json:"display_unit"`
}

func loadGeneratedCatalog(t *testing.T) generatedCatalog {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "metric_catalog.json"))
	if err != nil {
		t.Fatalf("read generated catalog: %v", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var catalog generatedCatalog
	if err := decoder.Decode(&catalog); err != nil {
		t.Fatalf("decode generated catalog: %v", err)
	}
	return catalog
}

func TestTableEqualsGeneratedCatalogJSON(t *testing.T) {
	generated := loadGeneratedCatalog(t)
	if generated.CatalogVersion != Version {
		t.Fatalf("catalog version = %q, generated %q", Version, generated.CatalogVersion)
	}
	want := make([]Metric, 0, len(generated.Metrics))
	for _, metric := range generated.Metrics {
		want = append(want, Metric{Key: metric.MetricKey, LabelPTBR: metric.LabelPTBR, DisplayUnit: metric.DisplayUnit})
	}
	if got := All(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Go table drifted from testdata/metric_catalog.json:\n got %#v\nwant %#v", got, want)
	}
}

func TestLookupReturnsEveryGeneratedMetric(t *testing.T) {
	for _, metric := range loadGeneratedCatalog(t).Metrics {
		got, ok := Lookup(metric.MetricKey)
		if !ok || got.Key != metric.MetricKey || got.LabelPTBR != metric.LabelPTBR || got.DisplayUnit != metric.DisplayUnit {
			t.Fatalf("Lookup(%q) = %#v, %v", metric.MetricKey, got, ok)
		}
	}
}

func TestLookupRejectsKeysOutsideTheCatalog(t *testing.T) {
	for _, key := range []string{"", "ph", "turbidity_ntu", "water.chlorophyll", "Water.PH", "device."} {
		if metric, ok := Lookup(key); ok {
			t.Fatalf("Lookup(%q) = %#v, want absent", key, metric)
		}
	}
}

func TestAllReturnsACopy(t *testing.T) {
	first := All()
	first[0].LabelPTBR = "changed"
	if All()[0].LabelPTBR == "changed" {
		t.Fatal("All exposes the package table")
	}
}
