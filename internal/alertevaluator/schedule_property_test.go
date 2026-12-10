package alertevaluator

import (
	"testing"
	"time"

	"pgregory.net/rapid"
)

func scheduleInstants() *rapid.Generator[time.Time] {
	return rapid.Custom(func(t *rapid.T) time.Time {
		at := time.Unix(rapid.Int64Range(1_000_000_000, 4_000_000_000).Draw(t, "seconds"), rapid.Int64Range(0, 999_999_999).Draw(t, "nanos"))
		return at.In(time.FixedZone("offset", rapid.IntRange(-14*3600, 14*3600).Draw(t, "offset_seconds")))
	})
}

func TestEveryShardLayoutPartitionsTheBuckets(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		shardCount := rapid.IntRange(1, EvaluationBucketCount).Draw(t, "shard_count")
		owners := make([]int, EvaluationBucketCount)
		for shard := 0; shard < shardCount; shard++ {
			buckets, err := ValidateShard(shard, shardCount)
			if err != nil {
				t.Fatalf("ValidateShard(%d, %d) error = %v", shard, shardCount, err)
			}
			for _, bucket := range buckets {
				owners[bucket]++
			}
		}
		for bucket, count := range owners {
			if count != 1 {
				t.Fatalf("bucket %d owned by %d shards of %d", bucket, count, shardCount)
			}
		}
		if _, err := ValidateShard(shardCount, shardCount); err == nil {
			t.Fatalf("shard %d of %d accepted", shardCount, shardCount)
		}
		tenant := rapid.String().Draw(t, "tenant")
		rule := rapid.String().Draw(t, "rule")
		if bucket := EvaluationBucket(tenant, rule); bucket < 0 || bucket >= EvaluationBucketCount || bucket != EvaluationBucket(tenant, rule) {
			t.Fatalf("EvaluationBucket(%q, %q) = %d", tenant, rule, bucket)
		}
	})
}

func TestCompleteSlotsAreAlignedFixedPoints(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		at := scheduleInstants().Draw(t, "at")
		cadence := time.Duration(rapid.IntRange(1, 60).Draw(t, "cadence_minutes")) * time.Minute
		lateness := time.Duration(rapid.Int64Range(0, int64(10*time.Minute)).Draw(t, "lateness_ns"))

		next := NextCompleteSlot(at, cadence, lateness)
		latest := LatestCompleteSlot(at, cadence, lateness)

		if next.Before(at) || !next.Add(-cadence).Before(at) {
			t.Fatalf("NextCompleteSlot(%v) = %v is not the first slot at or after it", at, next)
		}
		if !NextCompleteSlot(next, cadence, lateness).Equal(next) || !NextCompleteSlot(latest, cadence, lateness).Equal(latest) {
			t.Fatalf("complete slots %v and %v are not fixed points", next, latest)
		}
		if latest.After(at.Add(-lateness)) || !latest.After(at.Add(-lateness-cadence)) {
			t.Fatalf("LatestCompleteSlot(%v) = %v", at, latest)
		}
		if next.Location() != time.UTC || latest.Location() != time.UTC {
			t.Fatalf("complete slots are not UTC: %v %v", next, latest)
		}
	})
}
