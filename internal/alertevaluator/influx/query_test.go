package influx

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/VINIClUS/limnopulse/internal/alertevaluator"
	"github.com/VINIClUS/limnopulse/internal/metriccatalog"
)

const (
	vectorTenant     = "tnt_local_001"
	vectorAsset      = "ast_751707aef3455ab2ba60733d238b594f"
	vectorComponent  = "cmp_32c73f5ac8dc596e9446956875639204"
	nativeComponentA = "cmp_a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	nativeComponentB = "cmp_a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2"
)

type fakeQuerier struct {
	calls int
	query string
	rows  []Row
	err   error
}

func (querier *fakeQuerier) Query(_ context.Context, flux string) ([]Row, error) {
	querier.calls++
	querier.query = flux
	return querier.rows, querier.err
}

var _ Querier = (*fakeQuerier)(nil)
var _ alertevaluator.WindowReader = WindowReader{}

func vectorRule(componentID, metricKey string) alertevaluator.EvaluationRule {
	return alertevaluator.EvaluationRule{
		Rule:    alertevaluator.Rule{TenantID: vectorTenant},
		AssetID: vectorAsset, ComponentID: componentID, MetricKey: metricKey,
	}
}

func queryLines(query string) []string {
	var lines []string
	for _, line := range strings.Split(query, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

func assertQueryLines(t *testing.T, query string, want []string) {
	t.Helper()
	got := queryLines(query)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("query lines differ\n got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestBuildQueryAssetWideMatchesContract(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	query, err := BuildQuery("limnopulse_raw", vectorRule("", "water.dissolved_oxygen"), alertevaluator.WindowSpec{Start: start, End: start.Add(5 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	assertQueryLines(t, query, []string{
		`from(bucket: "limnopulse_raw")`,
		`|> range(start: time(v: "2026-07-09T11:55:00Z"), stop: time(v: "2026-07-09T12:00:00Z"))`,
		`|> filter(fn: (r) => r["_measurement"] == "observation_numeric")`,
		`|> filter(fn: (r) => r["tenant_id"] == "tnt_local_001")`,
		`|> filter(fn: (r) => r["asset_id"] == "` + vectorAsset + `")`,
		`|> filter(fn: (r) => r["metric_key"] == "water.dissolved_oxygen")`,
		`|> filter(fn: (r) => r["_field"] == "value" or r["_field"] == "sequence" or r["_field"] == "quality_state")`,
		`|> pivot(rowKey: ["_time", "component_id"], columnKey: ["_field"], valueColumn: "_value")`,
		`|> filter(fn: (r) => r["quality_state"] == "valid")`,
		`|> keep(columns: ["_time", "component_id", "value", "sequence"])`,
		`|> group()`,
		`|> sort(columns: ["_time", "component_id"])`,
	})
}

func TestBuildQueryComponentScopedAddsComponentFilterAfterAsset(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	query, err := BuildQuery("limnopulse_raw", vectorRule(vectorComponent, "device.rssi"), alertevaluator.WindowSpec{Start: start, End: start.Add(5 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	assertQueryLines(t, query, []string{
		`from(bucket: "limnopulse_raw")`,
		`|> range(start: time(v: "2026-07-09T11:55:00Z"), stop: time(v: "2026-07-09T12:00:00Z"))`,
		`|> filter(fn: (r) => r["_measurement"] == "observation_numeric")`,
		`|> filter(fn: (r) => r["tenant_id"] == "tnt_local_001")`,
		`|> filter(fn: (r) => r["asset_id"] == "` + vectorAsset + `")`,
		`|> filter(fn: (r) => r["component_id"] == "` + vectorComponent + `")`,
		`|> filter(fn: (r) => r["metric_key"] == "device.rssi")`,
		`|> filter(fn: (r) => r["_field"] == "value" or r["_field"] == "sequence" or r["_field"] == "quality_state")`,
		`|> pivot(rowKey: ["_time", "component_id"], columnKey: ["_field"], valueColumn: "_value")`,
		`|> filter(fn: (r) => r["quality_state"] == "valid")`,
		`|> keep(columns: ["_time", "component_id", "value", "sequence"])`,
		`|> group()`,
		`|> sort(columns: ["_time", "component_id"])`,
	})
}

func TestBuildQueryFiltersEveryCatalogMetricKeyVerbatim(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	for _, metric := range metriccatalog.All() {
		query, err := BuildQuery("raw", vectorRule("", metric.Key), alertevaluator.WindowSpec{Start: start, End: start.Add(time.Minute)})
		if err != nil {
			t.Fatalf("BuildQuery(%q): %v", metric.Key, err)
		}
		want := `|> filter(fn: (r) => r["metric_key"] == "` + metric.Key + `")`
		if !strings.Contains(query, want) {
			t.Fatalf("query for %q misses %q:\n%s", metric.Key, want, query)
		}
	}
}

func TestBuildQueryFiltersOnlyCanonicalColumns(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	query, err := BuildQuery("raw", vectorRule(vectorComponent, "water.ph"), alertevaluator.WindowSpec{Start: start, End: start.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"_measurement": true, "tenant_id": true, "asset_id": true, "component_id": true,
		"metric_key": true, "_field": true, "quality_state": true,
	}
	columns := strings.Split(query, `r["`)[1:]
	if len(columns) == 0 {
		t.Fatalf("query has no filters:\n%s", query)
	}
	for _, rest := range columns {
		column := rest[:strings.Index(rest, `"`)]
		if !allowed[column] {
			t.Fatalf("query filters on %q:\n%s", column, query)
		}
	}
	if !strings.Contains(query, `r["_measurement"] == "observation_numeric"`) {
		t.Fatalf("query does not read observation_numeric:\n%s", query)
	}
}

func TestBuildQueryNormalizesWindowBoundsToUTC(t *testing.T) {
	zone := time.FixedZone("BRT", -3*60*60)
	start := time.Date(2026, 7, 9, 8, 59, 59, 750_000_000, zone)
	spec := alertevaluator.WindowSpec{Start: start, End: start.Add(90*time.Second + 250*time.Millisecond)}
	query, err := BuildQuery("raw", vectorRule("", "water.ph"), spec)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := queryLines(query)[1], `|> range(start: time(v: "2026-07-09T11:59:59.75Z"), stop: time(v: "2026-07-09T12:01:30Z"))`; got != want {
		t.Fatalf("range = %q, want %q", got, want)
	}
}

func TestBuildQueryEscapesEveryDollarAndKeepsTextRaw(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	spec := alertevaluator.WindowSpec{Start: start, End: start.Add(time.Minute)}
	rule := alertevaluator.EvaluationRule{
		Rule:    alertevaluator.Rule{TenantID: "t${x}\"q${y}"},
		AssetID: "a${w}", ComponentID: "c$b$${c}\né<&>\u2028", MetricKey: "water.ph",
	}
	query, err := BuildQuery("raw$archive", rule, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`from(bucket: "raw\x24archive")`,
		`r["tenant_id"] == "t\x24{x}\"q\x24{y}")`,
		`r["asset_id"] == "a\x24{w}")`,
		`r["component_id"] == "c\x24b\x24\x24{c}\né<&>` + "\u2028" + `")`,
	} {
		if !strings.Contains(query, want) {
			t.Fatalf("query misses %q:\n%s", want, query)
		}
	}
	if strings.Contains(query, "$") || strings.Contains(query, `\u`) {
		t.Fatalf("query keeps a raw $ or a \\u escape:\n%s", query)
	}
}

func TestBuildQueryRejectsUnknownMetricKeyAndInvalidWindow(t *testing.T) {
	start := time.Date(2026, 7, 9, 11, 55, 0, 0, time.UTC)
	for _, test := range []struct {
		name      string
		metricKey string
		end       time.Time
	}{
		{name: "legacy metric", metricKey: "ph", end: start.Add(time.Minute)},
		{name: "legacy turbidity", metricKey: "turbidity_ntu", end: start.Add(time.Minute)},
		{name: "unknown key", metricKey: "water.chlorophyll", end: start.Add(time.Minute)},
		{name: "injection", metricKey: `water.ph") |> yield()`, end: start.Add(time.Minute)},
		{name: "empty", metricKey: "", end: start.Add(time.Minute)},
		{name: "empty window", metricKey: "water.ph", end: start},
		{name: "inverted window", metricKey: "water.ph", end: start.Add(-time.Second)},
	} {
		t.Run(test.name, func(t *testing.T) {
			query, err := BuildQuery("raw", vectorRule("", test.metricKey), alertevaluator.WindowSpec{Start: start, End: test.end})
			if err == nil || query != "" {
				t.Fatalf("BuildQuery = (%q, %v), want an error", query, err)
			}
		})
	}
}

func readerSpec(end time.Time, aggregation alertevaluator.Aggregation) alertevaluator.WindowSpec {
	return alertevaluator.WindowSpec{
		Start: end.Add(-time.Minute), End: end, ExpectedSampleInterval: 10 * time.Second,
		EvaluationCadence: time.Minute, MinimumCoverageRatio: .8, MinimumPoints: 3,
		MaximumSampleAge: 30 * time.Second, Aggregation: aggregation,
	}
}

func TestWindowReaderSendsBuiltQueryAndEvaluatesRows(t *testing.T) {
	end := time.Date(2026, 7, 9, 12, 1, 0, 0, time.UTC)
	spec := readerSpec(end, alertevaluator.AggregationMean)
	rule := vectorRule("", "water.ph")
	querier := &fakeQuerier{}
	for offset := time.Duration(0); offset < time.Minute; offset += 10 * time.Second {
		querier.rows = append(querier.rows, Row{
			Time: spec.Start.Add(offset), ComponentID: vectorComponent,
			Value: 7.25, Sequence: int64(offset / time.Second),
		})
	}
	result, err := WindowReader{Bucket: "raw$archive", Querier: querier}.Evaluate(context.Background(), rule, spec)
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildQuery("raw$archive", rule, spec)
	if err != nil {
		t.Fatal(err)
	}
	if querier.calls != 1 || querier.query != want {
		t.Fatalf("querier got %d calls with query:\n%s\nwant:\n%s", querier.calls, querier.query, want)
	}
	if result.Quality != alertevaluator.QualitySufficient || result.Value != 7.25 || result.ValidPointCount != 6 ||
		result.ContributingComponentCount != 1 || !result.LatestSampleAt.Equal(spec.Start.Add(50*time.Second)) {
		t.Fatalf("result = %#v", result)
	}
}

func TestWindowReaderAssetWideRuleWeightsEveryComponentEqually(t *testing.T) {
	end := time.Date(2026, 7, 9, 12, 1, 0, 0, time.UTC)
	spec := readerSpec(end, alertevaluator.AggregationMean)
	querier := &fakeQuerier{}
	for offset := time.Duration(0); offset < time.Minute; offset += 10 * time.Second {
		querier.rows = append(querier.rows,
			Row{Time: spec.Start.Add(offset), ComponentID: nativeComponentA, Value: 4, Sequence: 1},
			Row{Time: spec.Start.Add(offset + time.Second), ComponentID: nativeComponentB, Value: 8, Sequence: 1},
		)
	}
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), spec)
	if err != nil {
		t.Fatal(err)
	}
	if result.Quality != alertevaluator.QualitySufficient || result.Value != 6 || result.ValidPointCount != 12 ||
		result.ContributingComponentCount != 2 {
		t.Fatalf("result = %#v, want both components averaged", result)
	}
}

func TestWindowReaderComponentScopedRuleIgnoresOtherComponents(t *testing.T) {
	end := time.Date(2026, 7, 9, 12, 1, 0, 0, time.UTC)
	spec := readerSpec(end, alertevaluator.AggregationMax)
	spec.ComponentID = nativeComponentA
	querier := &fakeQuerier{}
	for offset := time.Duration(0); offset < time.Minute; offset += 10 * time.Second {
		querier.rows = append(querier.rows,
			Row{Time: spec.Start.Add(offset), ComponentID: nativeComponentA, Value: 4, Sequence: 1},
			Row{Time: spec.Start.Add(offset + time.Second), ComponentID: nativeComponentB, Value: 100, Sequence: 1000},
		)
	}
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule(nativeComponentA, "water.ph"), spec)
	if err != nil {
		t.Fatal(err)
	}
	if result.Value != 4 || result.ContributingComponentCount != 1 || result.ValidPointCount != 6 {
		t.Fatalf("result = %#v, want only the rule component", result)
	}
}

func TestWindowReaderDropsRowsWithoutComponent(t *testing.T) {
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	querier := &fakeQuerier{rows: []Row{{Time: start.Add(time.Second), ComponentID: "", Value: 3, Sequence: 1}}}
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if err != nil {
		t.Fatal(err)
	}
	if result.ValidPointCount != 0 || result.Quality != alertevaluator.QualityInsufficientData {
		t.Fatalf("a row without component produced a sample: %#v", result)
	}
}

func singleBucketSpec(start time.Time) alertevaluator.WindowSpec {
	return alertevaluator.WindowSpec{
		Start: start, End: start.Add(10 * time.Second), ExpectedSampleInterval: 10 * time.Second,
		EvaluationCadence: 10 * time.Second, MinimumCoverageRatio: 1, MinimumPoints: 1,
		MaximumSampleAge: time.Minute, Aggregation: alertevaluator.AggregationLast,
	}
}

func TestWindowReaderMapsAbsentSequenceSentinelToZero(t *testing.T) {
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	at := start.Add(2 * time.Second)
	for _, test := range []struct {
		name          string
		first, second int64
		want          float64
	}{
		{name: "sentinel ties with zero", first: -1, second: 0, want: 1},
		{name: "higher sequence wins", first: 3, second: 5, want: 2},
		{name: "sentinel loses to a real sequence", first: -1, second: 1, want: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			querier := &fakeQuerier{rows: []Row{
				{Time: at, ComponentID: vectorComponent, Value: 1, Sequence: test.first},
				{Time: at, ComponentID: vectorComponent, Value: 2, Sequence: test.second},
			}}
			result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
			if err != nil {
				t.Fatal(err)
			}
			if result.Quality != alertevaluator.QualitySufficient || result.Value != test.want || result.ValidPointCount != 1 {
				t.Fatalf("result = %#v, want value %v", result, test.want)
			}
		})
	}
}

func TestWindowReaderNormalizesSampleTimesToUTC(t *testing.T) {
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	local := start.Add(3 * time.Second).In(time.FixedZone("BRT", -3*60*60))
	querier := &fakeQuerier{rows: []Row{{Time: local, ComponentID: vectorComponent, Value: 3, Sequence: 1}}}
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if err != nil {
		t.Fatal(err)
	}
	if !result.LatestSampleAt.Equal(local) || result.LatestSampleAt.Location() != time.UTC {
		t.Fatalf("latest sample at %v (%v), want %v in UTC", result.LatestSampleAt, result.LatestSampleAt.Location(), local.UTC())
	}
}

func TestWindowReaderDropsNonFiniteValues(t *testing.T) {
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	querier := &fakeQuerier{rows: []Row{
		{Time: start.Add(time.Second), ComponentID: vectorComponent, Value: 3, Sequence: 1},
		{Time: start.Add(2 * time.Second), ComponentID: vectorComponent, Value: math.NaN(), Sequence: 2},
		{Time: start.Add(3 * time.Second), ComponentID: vectorComponent, Value: math.Inf(1), Sequence: 3},
	}}
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if err != nil {
		t.Fatal(err)
	}
	if result.Quality != alertevaluator.QualitySufficient || result.Value != 3 || !result.LatestSampleAt.Equal(start.Add(time.Second)) {
		t.Fatalf("result = %#v", result)
	}

	querier.rows = []Row{{Time: start.Add(time.Second), ComponentID: vectorComponent, Value: math.NaN()}}
	result, err = WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if err != nil {
		t.Fatal(err)
	}
	if result.ValidPointCount != 0 || result.Quality != alertevaluator.QualityInsufficientData {
		t.Fatalf("NaN produced a sample: %#v", result)
	}
}

func TestWindowReaderPropagatesQueryFailure(t *testing.T) {
	sentinel := errors.New("influx unavailable")
	querier := &fakeQuerier{err: sentinel, rows: []Row{{Time: time.Now(), ComponentID: vectorComponent, Value: 1}}}
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	result, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want it to wrap %v", err, sentinel)
	}
	if result != (alertevaluator.WindowResult{}) {
		t.Fatalf("result = %#v, want the zero result on error", result)
	}
}

func TestWindowReaderRejectsInvalidRuleWithoutQuerying(t *testing.T) {
	querier := &fakeQuerier{}
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	_, err := WindowReader{Bucket: "raw", Querier: querier}.Evaluate(context.Background(), vectorRule("", "ph"), singleBucketSpec(start))
	if err == nil || querier.calls != 0 {
		t.Fatalf("err = %v, calls = %d; want an error before any query", err, querier.calls)
	}
}
