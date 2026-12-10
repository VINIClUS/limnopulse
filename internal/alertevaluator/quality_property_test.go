package alertevaluator

import (
	"math"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"
)

type sampleIdentity struct {
	component string
	at        int64
	seq       int64
}

var (
	windowStart      = time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)
	windowIntervals  = []time.Duration{30 * time.Second, time.Minute, 5 * time.Minute}
	sampleComponents = []string{"cmp-a", "cmp-b", "cmp-c"}
	aggregations     = []Aggregation{AggregationMin, AggregationMax, AggregationMean, AggregationLast}
)

func windowSpecs() *rapid.Generator[WindowSpec] {
	return rapid.Custom(func(t *rapid.T) WindowSpec {
		interval := rapid.SampledFrom(windowIntervals).Draw(t, "interval")
		buckets := rapid.IntRange(1, 12).Draw(t, "buckets")
		window := interval*time.Duration(buckets) - time.Duration(rapid.Int64Range(0, int64(interval)-1).Draw(t, "short_ns"))
		return WindowSpec{
			Start:                  windowStart,
			End:                    windowStart.Add(window),
			ComponentID:            rapid.SampledFrom(append([]string{""}, sampleComponents...)).Draw(t, "component"),
			ExpectedSampleInterval: interval,
			EvaluationCadence:      rapid.SampledFrom([]time.Duration{interval, window}).Draw(t, "cadence"),
			MinimumCoverageRatio:   rapid.Float64Range(0, 1).Draw(t, "coverage"),
			MinimumPoints:          rapid.IntRange(0, buckets).Draw(t, "points"),
			MaximumSampleAge:       time.Duration(rapid.Int64Range(0, int64(window)).Draw(t, "age_ns")),
			Aggregation:            rapid.SampledFrom(aggregations).Draw(t, "aggregation"),
		}
	})
}

func samplesFor(spec WindowSpec) *rapid.Generator[[]Sample] {
	window := int64(spec.End.Sub(spec.Start))
	interval := int64(spec.ExpectedSampleInterval)
	sample := rapid.Custom(func(t *rapid.T) Sample {
		value := rapid.OneOf(
			rapid.Map(rapid.IntRange(-50, 50), func(value int) float64 { return float64(value) }),
			rapid.SampledFrom([]float64{math.NaN(), math.Inf(1), math.Inf(-1)}),
		).Draw(t, "value")
		return Sample{
			Time:        spec.Start.Add(time.Duration(rapid.Int64Range(-interval, window+interval).Draw(t, "at_ns"))),
			ComponentID: rapid.SampledFrom(sampleComponents).Draw(t, "component"),
			Value:       value,
			Seq:         rapid.Int64Range(0, 3).Draw(t, "seq"),
		}
	})
	return rapid.SliceOfNDistinct(sample, 0, 30, func(sample Sample) sampleIdentity {
		return sampleIdentity{component: sample.ComponentID, at: sample.Time.UnixNano(), seq: sample.Seq}
	})
}

func TestWindowResultsStayWithinTheirBounds(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		spec := windowSpecs().Draw(t, "spec")
		samples := samplesFor(spec).Draw(t, "samples")

		result := EvaluateSamples(spec, samples)

		window, interval := spec.End.Sub(spec.Start), spec.ExpectedSampleInterval
		if want := int((window + interval - 1) / interval); result.ExpectedBucketCount != want {
			t.Fatalf("expected buckets = %d, want %d", result.ExpectedBucketCount, want)
		}
		if result.CoverageRatio < 0 || result.CoverageRatio > 1 {
			t.Fatalf("coverage %v outside [0, 1]", result.CoverageRatio)
		}
		if result.OccupiedBucketCount > result.ExpectedBucketCount ||
			result.OccupiedBucketCount > result.ValidPointCount ||
			result.ContributingComponentCount > result.ValidPointCount {
			t.Fatalf("inconsistent counts %+v", result)
		}
		if result.CoverageRatio < spec.MinimumCoverageRatio && result.Quality == QualitySufficient {
			t.Fatalf("coverage %v below %v is sufficient", result.CoverageRatio, spec.MinimumCoverageRatio)
		}
		if (result.Quality == QualitySufficient) != result.Measurement().IsPresent() {
			t.Fatalf("quality %q but measurement %v", result.Quality, result.Measurement())
		}
		if !result.LatestSampleAt.IsZero() && (result.LatestSampleAt.Before(spec.Start) || !result.LatestSampleAt.Before(spec.End)) {
			t.Fatalf("latest sample %v outside [%v, %v)", result.LatestSampleAt, spec.Start, spec.End)
		}
	})
}

func TestWindowResultsIgnoreSampleOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		spec := windowSpecs().Draw(t, "spec")
		samples := samplesFor(spec).Draw(t, "samples")
		shuffled := rapid.Permutation(samples).Draw(t, "shuffled")

		if first, second := EvaluateSamples(spec, samples), EvaluateSamples(spec, shuffled); !reflect.DeepEqual(first, second) {
			t.Fatalf("order changed the result:\n%+v\n%+v", first, second)
		}
	})
}

func TestMeanLiesBetweenMinAndMax(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		spec := windowSpecs().Draw(t, "spec")
		samples := samplesFor(spec).Draw(t, "samples")

		results := map[Aggregation]WindowResult{}
		for _, aggregation := range []Aggregation{AggregationMin, AggregationMean, AggregationMax} {
			spec.Aggregation = aggregation
			results[aggregation] = EvaluateSamples(spec, samples)
		}

		low, mean, high := results[AggregationMin], results[AggregationMean], results[AggregationMax]
		if low.Quality != mean.Quality || mean.Quality != high.Quality {
			t.Fatalf("aggregations disagree on quality: %q %q %q", low.Quality, mean.Quality, high.Quality)
		}
		if mean.Quality == QualitySufficient && (mean.Value < low.Value || mean.Value > high.Value) {
			t.Fatalf("mean %v outside [%v, %v]", mean.Value, low.Value, high.Value)
		}
	})
}
