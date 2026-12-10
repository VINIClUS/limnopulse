package metriccatalog

import (
	"reflect"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func catalogKeys() []string {
	keys := make([]string, 0, len(metrics))
	for _, metric := range All() {
		keys = append(keys, metric.Key)
	}
	return keys
}

func TestLookupIsTotalOverTheCatalogAndEmptyOutsideIt(t *testing.T) {
	byKey := map[string]Metric{}
	for _, metric := range All() {
		byKey[metric.Key] = metric
	}
	keys := catalogKeys()
	rapid.Check(t, func(t *rapid.T) {
		key := rapid.OneOf(
			rapid.SampledFrom(keys),
			rapid.Map(rapid.SampledFrom(keys), strings.ToUpper),
			rapid.Map(rapid.SampledFrom(keys), func(key string) string { return key + " " }),
			rapid.StringMatching(`(water|device)\.[a-z_]{0,24}`),
			rapid.String(),
		).Draw(t, "key")

		got, found := Lookup(key)
		want, exists := byKey[key]

		if found != exists || got != want {
			t.Fatalf("Lookup(%q) = %#v, %v; want %#v, %v", key, got, found, want, exists)
		}
		if found && (got.Key != key || got.LabelPTBR == "" || got.DisplayUnit == "") {
			t.Fatalf("Lookup(%q) returned an incomplete metric %#v", key, got)
		}
	})
}

func TestAllReturnsAFreshCopyOfDistinctKeys(t *testing.T) {
	pristine := All()
	if len(byDistinctKey(pristine)) != len(pristine) {
		t.Fatalf("catalog keys are not distinct: %#v", pristine)
	}
	rapid.Check(t, func(t *rapid.T) {
		listed := All()
		index := rapid.IntRange(0, len(listed)-1).Draw(t, "index")
		listed[index] = Metric{Key: rapid.String().Draw(t, "key")}

		if !reflect.DeepEqual(All(), pristine) {
			t.Fatalf("mutating the slice from All() changed the catalog")
		}
		if _, found := Lookup(pristine[index].Key); !found {
			t.Fatalf("mutating the slice from All() hid %q", pristine[index].Key)
		}
	})
}

func byDistinctKey(listed []Metric) map[string]Metric {
	distinct := make(map[string]Metric, len(listed))
	for _, metric := range listed {
		distinct[metric.Key] = metric
	}
	return distinct
}
