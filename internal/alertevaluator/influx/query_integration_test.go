package influx

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VINIClUS/limnopulse/internal/alertevaluator"
	"github.com/influxdata/influxdb-client-go/v2/api"
)

func fluxHexReference(value string) string {
	var reference strings.Builder
	reference.WriteByte('"')
	for _, b := range []byte(value) {
		fmt.Fprintf(&reference, `\x%02x`, b)
	}
	reference.WriteByte('"')
	return reference.String()
}

func serverDecodes(queryAPI api.QueryAPI, literal, want string) error {
	flux := "import \"array\"\nimport \"strings\"\n" +
		"array.from(rows: [{v: " + literal + "}])\n" +
		"  |> map(fn: (r) => ({equal: r.v == " + fluxHexReference(want) + ", length: strings.strlen(v: r.v)}))"
	result, err := queryAPI.Query(context.Background(), flux)
	if err != nil {
		return fmt.Errorf("query with literal %+q: %w", literal, err)
	}
	var rows []string
	for result.Next() {
		record := result.Record()
		rows = append(rows, fmt.Sprintf("%v/%v", record.ValueByKey("equal"), record.ValueByKey("length")))
	}
	if err := result.Err(); err != nil {
		return fmt.Errorf("read literal %+q: %w", literal, err)
	}
	if expected := fmt.Sprintf("true/%d", utf8.RuneCountInString(want)); len(rows) != 1 || rows[0] != expected {
		return fmt.Errorf("literal %+q gives rows %v, want [%s]", literal, rows, expected)
	}
	return nil
}

func TestInfluxIntegrationQueryLiteralsRoundTrip(t *testing.T) {
	client, bucket := newIntegrationBucket(t)
	queryAPI := client.QueryAPI(*bucket.OrgID)
	for _, value := range loadFluxLiteralFixture(t).RoundTrip {
		t.Run(fmt.Sprintf("%+q", value), func(t *testing.T) {
			literal, err := queryLiteral(value)
			if err != nil {
				t.Fatal(err)
			}
			if err := serverDecodes(queryAPI, literal, value); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestInfluxIntegrationFluxLiteralDecoderAgreesWithTheServer ties the test
// decoder to InfluxDB 2.7.11: what it decodes, the server decodes the same way,
// and what the server refuses, it refuses too.
func TestInfluxIntegrationFluxLiteralDecoderAgreesWithTheServer(t *testing.T) {
	client, bucket := newIntegrationBucket(t)
	queryAPI := client.QueryAPI(*bucket.OrgID)
	for _, literal := range []string{
		`"plain"`, `""`, `"\x24{a}"`, `"\x24\x24{a}"`, `"a\"b\\c"`, `"\n\r\t"`, `"é<&>"`, `"\\u2028"`,
		"\"\u2028\u2029\"", `"\\\x24{z}"`, "\"a\x7fb\u0085\"",
	} {
		decoded, err := decodeFluxLiteral(literal)
		if err != nil {
			t.Fatalf("decoder rejects %+q: %v", literal, err)
		}
		if err := serverDecodes(queryAPI, literal, decoded); err != nil {
			t.Fatal(err)
		}
	}
	for _, literal := range []string{`"\b"`, `"\f"`, `"\u2028"`, `"\/"`, `"$\${a}"`, `"$\""`, `"\x2"`, `"\xZZ"`} {
		if decoded, err := decodeFluxLiteral(literal); err == nil {
			t.Errorf("decoder accepts %+q as %+q, but the server refuses it", literal, decoded)
		}
		if result, err := queryAPI.Query(context.Background(), "import \"array\"\narray.from(rows: [{v: "+literal+"}])"); err == nil {
			for result.Next() {
			}
			if result.Err() == nil {
				t.Errorf("server accepts %+q; drop it from the refused list", literal)
			}
		}
	}
}

func TestInfluxIntegrationReaderReadsFreeTextIDsAndBucket(t *testing.T) {
	client, scratch := newIntegrationBucket(t)
	ctx := context.Background()
	org, err := client.OrganizationsAPI().FindOrganizationByID(ctx, *scratch.OrgID)
	if err != nil {
		t.Fatalf("find org: %v", err)
	}
	bucket, err := client.BucketsAPI().CreateBucketWithName(ctx, org, scratch.Name+"_$${a}é<&>\u2028\\${z}")
	if err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	t.Cleanup(func() {
		if err := client.BucketsAPI().DeleteBucket(context.Background(), bucket); err != nil {
			t.Errorf("delete bucket %q: %v", bucket.Name, err)
		}
	})

	tenant, asset, component := "t$${a}é<&>\u2028", `a${a}"b\c$`, `c${a}"b\c$`
	decoyTenant, decoyAsset, otherComponent := `t$\${a}é<&>`+"\u2028", `a\${a}"b\c$`, `c\${a}"b\c$`
	line := func(tenantID, assetID, componentID, quality string, at time.Time, value float64) string {
		return fmt.Sprintf(
			"observation_numeric,asset_id=%s,component_id=%s,device_id=dev_1,metric_key=water.ph,tenant_id=%s "+
				"quality_state=\"%s\",sequence=1i,value=%v %d",
			assetID, componentID, tenantID, quality, value, at.UnixNano(),
		)
	}
	end := time.Date(2026, 7, 9, 12, 1, 0, 0, time.UTC)
	spec := readerSpec(end, alertevaluator.AggregationMax)
	var lines []string
	for offset := time.Duration(0); offset < time.Minute; offset += 10 * time.Second {
		at := spec.Start.Add(offset)
		lines = append(lines,
			line(tenant, asset, component, "valid", at, 7),
			line(decoyTenant, asset, component, "valid", at.Add(time.Second), 100),
			line(tenant, decoyAsset, component, "valid", at.Add(2*time.Second), 100),
			line(tenant, asset, component, "out_of_range", at.Add(3*time.Second), 100),
			line(tenant, asset, otherComponent, "valid", at.Add(4*time.Second), 50),
		)
	}
	writeLines(t, client, bucket, lines...)

	reader := WindowReader{Bucket: bucket.Name, Querier: ClientQuerier{API: client.QueryAPI(*bucket.OrgID)}}
	rule := alertevaluator.EvaluationRule{
		Rule: alertevaluator.Rule{TenantID: tenant}, AssetID: asset, ComponentID: component, MetricKey: "water.ph",
	}
	scoped := spec
	scoped.ComponentID = component
	result, err := reader.Evaluate(ctx, rule, scoped)
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	if result.Quality != alertevaluator.QualitySufficient || result.Value != 7 || result.ValidPointCount != 6 ||
		result.ContributingComponentCount != 1 {
		t.Fatalf("component result = %#v, want the six valid points of the exact tenant, asset and component", result)
	}

	assetWide := rule
	assetWide.ComponentID = ""
	result, err = reader.Evaluate(ctx, assetWide, spec)
	if err != nil || result.Value != 50 || result.ContributingComponentCount != 2 {
		t.Fatalf("asset-wide result = (%#v, %v), want both valid components of the asset", result, err)
	}
}
