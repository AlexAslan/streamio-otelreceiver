package e2e

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/klauspost/compress/zstd"
	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// formatRows is how many rows each format's file holds.
const formatRows = 300

type fileRow struct {
	level, msg, service string
	ms, n               int64
}

func fileRows() []fileRow {
	rows := make([]fileRow, formatRows)
	for i := range rows {
		rows[i] = fileRow{
			ms: 1_704_067_200_000 + int64(i)*37, level: []string{"info", "warn", "error"}[i%3],
			msg:     fmt.Sprintf("message %d", i),
			service: fmt.Sprintf("svc-%d", i%2), n: int64(i * 3),
		}
	}
	return rows
}

// delimited renders rows as CSV or TSV with a header. The fields hold no delimiter, so no quoting.
func delimited(delim string) []byte {
	var sb strings.Builder
	sb.WriteString(strings.Join([]string{"time", "level", "msg", "service", "n"}, delim) + "\n")
	for _, r := range fileRows() {
		sb.WriteString(strings.Join([]string{
			strconv.FormatInt(r.ms, 10), r.level, r.msg, r.service, strconv.FormatInt(r.n, 10),
		}, delim) + "\n")
	}
	return []byte(sb.String())
}

func ndjson() []byte {
	var sb strings.Builder
	for _, r := range fileRows() {
		fmt.Fprintf(&sb, `{"time":%d,"level":%q,"msg":%q,"service":%q,"n":%d}`+"\n", r.ms, r.level, r.msg, r.service, r.n)
	}
	return []byte(sb.String())
}

func parquetBytes(t *testing.T) []byte {
	t.Helper()

	type pRow struct {
		Level   string `parquet:"level,dict"`
		Msg     string `parquet:"msg"`
		Service string `parquet:"service,dict"`
		Time    int64  `parquet:"time,timestamp(millisecond)"`
		N       int64  `parquet:"n"`
	}
	var buf bytes.Buffer
	w := parquetgo.NewGenericWriter[pRow](&buf, parquetgo.MaxRowsPerRowGroup(100))
	for _, r := range fileRows() {
		_, err := w.Write([]pRow{{Level: r.level, Msg: r.msg, Service: r.service, Time: r.ms, N: r.n}})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func arrowBytes(t *testing.T) []byte {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_ms},
		{Name: "level", Type: arrow.BinaryTypes.String},
		{Name: "msg", Type: arrow.BinaryTypes.String},
		{Name: "service", Type: arrow.BinaryTypes.String},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	var buf bytes.Buffer
	w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	flush := func() {
		rec := b.NewRecordBatch()
		defer rec.Release()
		require.NoError(t, w.Write(rec))
	}
	for i, r := range fileRows() {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(r.ms)) //nolint:forcetypeassert // Test.
		b.Field(1).(*array.StringBuilder).Append(r.level)                  //nolint:forcetypeassert // Test.
		b.Field(2).(*array.StringBuilder).Append(r.msg)                    //nolint:forcetypeassert // Test.
		b.Field(3).(*array.StringBuilder).Append(r.service)                //nolint:forcetypeassert // Test.
		b.Field(4).(*array.Int64Builder).Append(r.n)                       //nolint:forcetypeassert // Test.
		if (i+1)%100 == 0 {
			flush()
		}
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func gzipped(t *testing.T, data []byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func zstded(t *testing.T, data []byte) []byte {
	t.Helper()

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	return enc.EncodeAll(data, nil)
}

// summary renders what a log record says about its row in a form that is the same whichever format the
// row came from: CSV and TSV carry numbers as text, so n is compared by its digits.
func summary(lr map[string]any) string {
	body, _ := lr["body"].(map[string]any)
	n := ""
	attrs, _ := lr["attributes"].([]any)
	for _, a := range attrs {
		attr, _ := a.(map[string]any)
		if attr["key"] != "n" {
			continue
		}
		value, _ := attr["value"].(map[string]any)
		for _, v := range value {
			n = fmt.Sprint(v)
		}
	}
	return fmt.Sprintf("%v|%v|%v|%v|%v|%s", lr["timeUnixNano"], lr["severityText"], body["stringValue"], lr["_service"],
		len(attrs), n)
}

func expectedSummaries() []string {
	want := make([]string, 0, formatRows)
	for _, r := range fileRows() {
		want = append(want, fmt.Sprintf("%d|%s|%s|%s|1|%d", r.ms*int64(time.Millisecond), r.level, r.msg, r.service, r.n))
	}
	slices.Sort(want)
	return want
}

func TestCollector_EveryFormatGivesTheSameRecords(t *testing.T) {
	arrowFile, parquetFile := arrowBytes(t), parquetBytes(t)

	for name, tc := range map[string]struct {
		file string
		data []byte
	}{
		"ndjson":                   {"logs.ndjson", ndjson()},
		"csv":                      {"logs.csv", delimited(",")},
		"tsv":                      {"logs.tsv", delimited("\t")},
		"parquet":                  {"logs.parquet", parquetFile},
		"arrow":                    {"logs.arrow", arrowFile},
		"gzip ndjson":              {"logs.ndjson.gz", gzipped(t, ndjson())},
		"zstd csv":                 {"logs.csv.zst", zstded(t, delimited(","))},
		"parquet named like a csv": {"logs.csv", parquetFile},
		"ndjson with no extension": {"logs", ndjson()},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.file)
			require.NoError(t, os.WriteFile(path, tc.data, 0o600))
			out := filepath.Join(dir, "out.json")
			cfgPath := filepath.Join(dir, "collector.yaml")
			require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, `
receivers:
  streamiofile:
    include: [%q]
    fields:
      timestamp: time
      severity: level
      body: msg
      resource: [service]
processors:
  batch:
    timeout: 50ms
exporters:
  file:
    path: %q
service:
  telemetry:
    metrics:
      level: none
  pipelines:
    logs:
      receivers: [streamiofile]
      processors: [batch]
      exporters: [file]
`, path, out), 0o600))

			runCollector(t, cfgPath)
			require.Eventually(t, func() bool {
				return len(exported(t, out)) >= formatRows
			}, 30*time.Second, 50*time.Millisecond)

			got := make([]string, 0, formatRows)
			for _, lr := range exported(t, out) {
				got = append(got, summary(lr))
			}
			slices.Sort(got)

			assert.Equal(t, expectedSummaries(), got)
		})
	}
}
