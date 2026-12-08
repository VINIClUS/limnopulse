package influx

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	api "github.com/influxdata/influxdb-client-go/v2/api"
)

type fakeQueryAPI struct {
	api.QueryAPI
	csv   string
	err   error
	query string
}

func (fake *fakeQueryAPI) Query(_ context.Context, flux string) (*api.QueryTableResult, error) {
	fake.query = flux
	if fake.err != nil {
		return nil, fake.err
	}
	return api.NewQueryTableResult(io.NopCloser(strings.NewReader(fake.csv))), nil
}

var _ Querier = ClientQuerier{}

const pivotedCSV = `#datatype,string,long,dateTime:RFC3339Nano,string,double,long
#group,false,false,false,false,false,false
#default,_result,,,,,
,result,table,_time,component_id,value,sequence
,,0,2026-07-09T12:00:00Z,cmp_32c73f5ac8dc596e9446956875639204,25.1,1
,,0,2026-07-09T12:00:00.75Z,cmp_32c73f5ac8dc596e9446956875639204,6.4,-1
,,0,2026-07-09T12:00:01Z,cmp_a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1,6.6,9223372036854775807

#datatype,string,long,dateTime:RFC3339Nano,string,long,double
#group,false,false,false,false,false,false
#default,_result,,,,,
,result,table,_time,component_id,value,sequence
,,1,2026-07-09T12:00:02Z,cmp_bef1b51d956b56c08b45b73f554869f7,-67,3
`

func TestClientQuerierParsesPivotedRows(t *testing.T) {
	fake := &fakeQueryAPI{csv: pivotedCSV}
	rows, err := ClientQuerier{API: fake}.Query(context.Background(), "the flux")
	if err != nil {
		t.Fatal(err)
	}
	if fake.query != "the flux" {
		t.Fatalf("query sent = %q", fake.query)
	}
	at := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	want := []Row{
		{Time: at, ComponentID: "cmp_32c73f5ac8dc596e9446956875639204", Value: 25.1, Sequence: 1},
		{Time: at.Add(750 * time.Millisecond), ComponentID: "cmp_32c73f5ac8dc596e9446956875639204", Value: 6.4, Sequence: -1},
		{Time: at.Add(time.Second), ComponentID: "cmp_a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1", Value: 6.6, Sequence: 9223372036854775807},
		{Time: at.Add(2 * time.Second), ComponentID: "cmp_bef1b51d956b56c08b45b73f554869f7", Value: -67, Sequence: 3},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %#v", rows)
	}
	for index := range want {
		got := rows[index]
		if !got.Time.Equal(want[index].Time) || got.ComponentID != want[index].ComponentID ||
			got.Value != want[index].Value || got.Sequence != want[index].Sequence {
			t.Errorf("row %d = %#v, want %#v", index, got, want[index])
		}
	}
}

func TestClientQuerierReadsAMissingComponentAsEmpty(t *testing.T) {
	const csv = `#datatype,string,long,dateTime:RFC3339Nano,double,long
#group,false,false,false,false,false
#default,_result,,,,
,result,table,_time,value,sequence
,,0,2026-07-09T12:00:00Z,25.1,1
`
	rows, err := ClientQuerier{API: &fakeQueryAPI{csv: csv}}.Query(context.Background(), "q")
	if err != nil || len(rows) != 1 || rows[0].ComponentID != "" {
		t.Fatalf("rows, err = %#v, %v", rows, err)
	}
}

func TestClientQuerierReturnsEmptyResult(t *testing.T) {
	rows, err := ClientQuerier{API: &fakeQueryAPI{csv: ""}}.Query(context.Background(), "q")
	if err != nil || len(rows) != 0 {
		t.Fatalf("rows, err = %#v, %v", rows, err)
	}
}

func TestClientQuerierPropagatesQueryAndStreamErrors(t *testing.T) {
	sentinel := errors.New("bucket not found")
	if rows, err := (ClientQuerier{API: &fakeQueryAPI{err: sentinel}}).Query(context.Background(), "q"); !errors.Is(err, sentinel) || rows != nil {
		t.Fatalf("rows, err = %#v, %v", rows, err)
	}

	streamFailure := pivotedCSV + `
#datatype,string,string
#group,true,true
#default,,
,error,reference
,"panic: runtime error",897
`
	rows, err := ClientQuerier{API: &fakeQueryAPI{csv: streamFailure}}.Query(context.Background(), "q")
	if err == nil || !strings.Contains(err.Error(), "panic: runtime error") {
		t.Fatalf("err = %v, want the in-stream query error", err)
	}
	if rows != nil {
		t.Fatalf("rows = %#v, want nil on a stream error", rows)
	}
}

func TestWindowReaderOverClientTiesTheSentinelWithZero(t *testing.T) {
	const csv = `#datatype,string,long,dateTime:RFC3339Nano,string,double,long
#group,false,false,false,false,false,false
#default,_result,,,,,
,result,table,_time,component_id,value,sequence
,,0,2026-07-09T12:00:02Z,cmp_32c73f5ac8dc596e9446956875639204,1,-1
,,0,2026-07-09T12:00:02Z,cmp_32c73f5ac8dc596e9446956875639204,2,0
`
	start := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	reader := WindowReader{Bucket: "raw", Querier: ClientQuerier{API: &fakeQueryAPI{csv: csv}}}
	result, err := reader.Evaluate(context.Background(), vectorRule("", "water.ph"), singleBucketSpec(start))
	if err != nil {
		t.Fatal(err)
	}
	if result.Value != 1 || result.ValidPointCount != 1 {
		t.Fatalf("result = %#v, want the first row kept (value 1)", result)
	}
}

func TestRowShape(t *testing.T) {
	fields := reflect.VisibleFields(reflect.TypeOf(Row{}))
	var got []string
	for _, field := range fields {
		got = append(got, field.Name+" "+field.Type.String())
	}
	want := []string{"Time time.Time", "ComponentID string", "Value float64", "Sequence int64"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Row fields = %v, want %v", got, want)
	}
}
