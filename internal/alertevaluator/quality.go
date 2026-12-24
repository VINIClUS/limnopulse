package alertevaluator

import (
	"math"
	"sort"
	"time"
)

type Aggregation string

const (
	AggregationMin  Aggregation = "min"
	AggregationMax  Aggregation = "max"
	AggregationMean Aggregation = "mean"
	AggregationLast Aggregation = "last"
)

type Sample struct {
	Time        time.Time
	ComponentID string
	Value       float64
	Seq         int64
}

type WindowSpec struct {
	Start                  time.Time
	End                    time.Time
	ComponentID            string
	ExpectedSampleInterval time.Duration
	EvaluationCadence      time.Duration
	MinimumCoverageRatio   float64
	MinimumPoints          int
	MaximumSampleAge       time.Duration
	Aggregation            Aggregation
}

// WindowResult describes one evaluation window. Value is the raw aggregate,
// meaningful only when Quality is sufficient (stale windows fill it too); read
// the evaluation value through Measurement.
type WindowResult struct {
	Quality                    Quality
	Value                      float64
	CoverageRatio              float64
	ExpectedBucketCount        int
	OccupiedBucketCount        int
	ValidPointCount            int
	ContributingComponentCount int
	LatestSampleAt             time.Time
}

type sampleKey struct {
	component string
	bucket    int
}

func EvaluateSamples(spec WindowSpec, samples []Sample) WindowResult {
	expected := bucketCount(spec.End.Sub(spec.Start), spec.ExpectedSampleInterval)
	result := WindowResult{Quality: QualityInsufficientData, ExpectedBucketCount: expected}
	if expected == 0 || spec.ExpectedSampleInterval <= 0 || !spec.End.After(spec.Start) {
		return result
	}

	canonical := make(map[sampleKey]Sample)
	for _, sample := range samples {
		if sample.Time.Before(spec.Start) || !sample.Time.Before(spec.End) {
			continue
		}
		if spec.ComponentID != "" && sample.ComponentID != spec.ComponentID {
			continue
		}
		if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			continue
		}
		bucket := int(sample.Time.Sub(spec.Start) / spec.ExpectedSampleInterval)
		key := sampleKey{component: sample.ComponentID, bucket: bucket}
		previous, exists := canonical[key]
		if !exists || sample.Time.After(previous.Time) ||
			(sample.Time.Equal(previous.Time) && sample.Seq > previous.Seq) {
			canonical[key] = sample
		}
	}

	occupied := make(map[int]struct{})
	components := make(map[string]struct{})
	values := make([]Sample, 0, len(canonical))
	for key, sample := range canonical {
		occupied[key.bucket] = struct{}{}
		components[key.component] = struct{}{}
		values = append(values, sample)
		if result.LatestSampleAt.IsZero() || sample.Time.After(result.LatestSampleAt) {
			result.LatestSampleAt = sample.Time
		}
	}
	result.ValidPointCount = len(canonical)
	result.OccupiedBucketCount = len(occupied)
	result.ContributingComponentCount = len(components)
	result.CoverageRatio = math.Min(1, float64(len(occupied))/float64(expected))

	if result.CoverageRatio < spec.MinimumCoverageRatio {
		return result
	}
	if spec.Aggregation != AggregationLast && len(occupied) < spec.MinimumPoints {
		return result
	}
	value, ok := aggregateSamples(spec, canonical, values)
	if !ok || !Measured(value).IsPresent() {
		return result
	}
	result.Value = value
	if spec.MaximumSampleAge > 0 && spec.End.Sub(result.LatestSampleAt) > spec.MaximumSampleAge {
		result.Quality = QualityStaleData
		return result
	}
	result.Quality = QualitySufficient
	return result
}

// Measurement returns the window value only when the window is sufficient,
// counted at least one valid point, and the value is a valid measurement. A
// bare sufficient result therefore reads as absent rather than as zero.
func (result WindowResult) Measurement() Measurement {
	if result.Quality != QualitySufficient || result.ValidPointCount == 0 {
		return Measurement{}
	}
	return Measured(result.Value)
}

func aggregateSamples(spec WindowSpec, canonical map[sampleKey]Sample, values []Sample) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	switch spec.Aggregation {
	case AggregationMin:
		value := values[0].Value
		for _, sample := range values[1:] {
			value = math.Min(value, sample.Value)
		}
		return value, true
	case AggregationMax:
		value := values[0].Value
		for _, sample := range values[1:] {
			value = math.Max(value, sample.Value)
		}
		return value, true
	case AggregationMean:
		keys := make([]sampleKey, 0, len(canonical))
		for key := range canonical {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(a, b int) bool {
			if keys[a].bucket != keys[b].bucket {
				return keys[a].bucket < keys[b].bucket
			}
			return keys[a].component < keys[b].component
		})
		var temporalSum float64
		buckets := 0
		for start := 0; start < len(keys); {
			end := start
			var sum float64
			for ; end < len(keys) && keys[end].bucket == keys[start].bucket; end++ {
				sum += canonical[keys[end]].Value
			}
			temporalSum += sum / float64(end-start)
			buckets++
			start = end
		}
		return temporalSum / float64(buckets), true
	case AggregationLast:
		latestSlotStart := spec.End.Add(-max(spec.EvaluationCadence, spec.MaximumSampleAge))
		latestByComponent := make(map[string]Sample)
		for _, sample := range values {
			if sample.Time.Before(latestSlotStart) {
				continue
			}
			previous, exists := latestByComponent[sample.ComponentID]
			if !exists || sample.Time.After(previous.Time) ||
				(sample.Time.Equal(previous.Time) && sample.Seq > previous.Seq) {
				latestByComponent[sample.ComponentID] = sample
			}
		}
		if len(latestByComponent) == 0 {
			return 0, false
		}
		components := make([]string, 0, len(latestByComponent))
		for component := range latestByComponent {
			components = append(components, component)
		}
		sort.Strings(components)
		var sum float64
		for _, component := range components {
			sum += latestByComponent[component].Value
		}
		return sum / float64(len(latestByComponent)), true
	default:
		return 0, false
	}
}

func bucketCount(window, interval time.Duration) int {
	if window <= 0 || interval <= 0 {
		return 0
	}
	return int((window + interval - 1) / interval)
}
