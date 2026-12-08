package influx

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/VINIClUS/limnopulse/internal/alertevaluator"
	"github.com/VINIClUS/limnopulse/internal/metriccatalog"
)

const absentSequence = -1

type Row struct {
	Time        time.Time
	ComponentID string
	Value       float64
	Sequence    int64
}

type Querier interface {
	Query(context.Context, string) ([]Row, error)
}

type WindowReader struct {
	Bucket  string
	Querier Querier
}

func (reader WindowReader) Evaluate(ctx context.Context, rule alertevaluator.EvaluationRule, spec alertevaluator.WindowSpec) (alertevaluator.WindowResult, error) {
	query, err := BuildQuery(reader.Bucket, rule, spec)
	if err == nil {
		var rows []Row
		if rows, err = reader.Querier.Query(ctx, query); err == nil {
			return alertevaluator.EvaluateSamples(spec, componentSamples(rows)), nil
		}
		err = fmt.Errorf("query InfluxDB window: %w", err)
	}
	return alertevaluator.WindowResult{}, err
}

func componentSamples(rows []Row) []alertevaluator.Sample {
	samples := make([]alertevaluator.Sample, 0, len(rows))
	for _, row := range rows {
		if row.ComponentID == "" || row.Time.IsZero() || math.IsNaN(row.Value) || math.IsInf(row.Value, 0) {
			continue
		}
		sample := alertevaluator.Sample{Time: row.Time.UTC(), ComponentID: row.ComponentID, Value: row.Value, Seq: row.Sequence}
		if sample.Seq == absentSequence {
			sample.Seq = 0
		}
		samples = append(samples, sample)
	}
	return samples
}

func BuildQuery(bucket string, rule alertevaluator.EvaluationRule, spec alertevaluator.WindowSpec) (string, error) {
	if _, ok := metriccatalog.Lookup(rule.MetricKey); !ok {
		return "", fmt.Errorf("unsupported alert metric key %q", rule.MetricKey)
	}
	if !spec.End.After(spec.Start) {
		return "", fmt.Errorf("window end must be after start")
	}
	var err error
	literal := func(name, value string) string {
		encoded, encodeErr := fluxString(value)
		if encodeErr != nil && err == nil {
			err = fmt.Errorf("%s: %w", name, encodeErr)
		}
		return encoded
	}
	filters := fmt.Sprintf(
		`  |> filter(fn: (r) => r["_measurement"] == "observation_numeric")
  |> filter(fn: (r) => r["tenant_id"] == %s)
  |> filter(fn: (r) => r["asset_id"] == %s)`,
		literal("tenant ID", rule.TenantID), literal("asset ID", rule.AssetID),
	)
	if rule.ComponentID != "" {
		filters += fmt.Sprintf("\n  |> filter(fn: (r) => r[\"component_id\"] == %s)", literal("component ID", rule.ComponentID))
	}
	filters += fmt.Sprintf("\n  |> filter(fn: (r) => r[\"metric_key\"] == %s)", literal("metric key", rule.MetricKey))
	query := fmt.Sprintf(
		`from(bucket: %s)
  |> range(start: time(v: %s), stop: time(v: %s))
%s
  |> filter(fn: (r) => r["_field"] == "value" or r["_field"] == "sequence" or r["_field"] == "quality_state")
  |> pivot(rowKey: ["_time", "component_id"], columnKey: ["_field"], valueColumn: "_value")
  |> filter(fn: (r) => r["quality_state"] == "valid")
  |> keep(columns: ["_time", "component_id", "value", "sequence"])
  |> group()
  |> sort(columns: ["_time", "component_id"])`,
		literal("bucket", bucket), literal("window start", spec.Start.UTC().Format(time.RFC3339Nano)),
		literal("window end", spec.End.UTC().Format(time.RFC3339Nano)), filters,
	)
	if err != nil {
		return "", err
	}
	return query, nil
}

var fluxFinish = strings.NewReplacer(`\\`, `\\`, `\u2028`, "\u2028", `\u2029`, "\u2029", "$", `\x24`)

func fluxString(value string) (string, error) {
	if !utf8.ValidString(value) {
		return "", fmt.Errorf("flux string literal is not valid UTF-8")
	}
	if index := strings.IndexFunc(value, rejectedFluxControl); index >= 0 {
		return "", fmt.Errorf("flux string literal holds control character %U", rune(value[index]))
	}
	var encoded strings.Builder
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", fmt.Errorf("encode flux string literal: %w", err)
	}
	return fluxFinish.Replace(strings.TrimSuffix(encoded.String(), "\n")), nil
}

func rejectedFluxControl(char rune) bool {
	return char < 0x20 && char != '\n' && char != '\r' && char != '\t'
}
