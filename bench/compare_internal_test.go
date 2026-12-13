// Package bench compares streamiofilereceiver with the contrib filelogreceiver and
// otlpjsonfilereceiver on the same rows, each reading a file into a consumer that only counts.
//
// Every format a contrib receiver can read is run through both, so a row of the results compares
// like with like; formats only this receiver reads (Parquet, Arrow) are reported for reference.
package bench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/filelogreceiver"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/otlpjsonfilereceiver"
	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"

	streamiofilereceiver "github.com/AlexAslan/streamio-otelreceiver"
)

const (
	rows      = 500_000
	jsonBatch = 250
)

type row struct {
	Service string  `parquet:"service,dict"`
	Level   string  `parquet:"level,dict"`
	Msg     string  `parquet:"msg"`
	Host    string  `parquet:"host,dict"`
	Path    string  `parquet:"path,dict"`
	User    string  `parquet:"user"`
	Time    int64   `parquet:"time,timestamp(millisecond)"`
	Status  int64   `parquet:"status"`
	Latency float64 `parquet:"latency"`
	OK      bool    `parquet:"ok"`
}

func data() []row {
	out := make([]row, rows)
	for i := range out {
		out[i] = row{
			Time: 1_704_067_200_000 + int64(i), Service: fmt.Sprintf("svc-%d", i%12),
			Level: []string{"info", "warn", "error"}[i%3], Msg: fmt.Sprintf("request %d handled", i),
			Host: fmt.Sprintf("host-%d", i%40), Path: fmt.Sprintf("/api/v%d/items", i%5),
			Status: int64(200 + i%4), Latency: float64(i%1000) / 7, User: fmt.Sprintf("user-%d", i%5000), OK: i%9 != 0,
		}
	}
	return out
}

func writeParquet(tb testing.TB, dir string, rs []row) string {
	tb.Helper()
	path := filepath.Join(dir, "rows.parquet")
	f, err := os.Create(path)
	require.NoError(tb, err)
	w := parquetgo.NewGenericWriter[row](f, parquetgo.MaxRowsPerRowGroup(50_000))
	_, err = w.Write(rs)
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
	require.NoError(tb, f.Close())
	return path
}

func writeNDJSON(tb testing.TB, dir string, rs []row) string {
	tb.Helper()
	var sb strings.Builder
	for _, r := range rs {
		fmt.Fprintf(&sb,
			`{"time":%d,"service":%q,"level":%q,"msg":%q,"host":%q,"path":%q,`+
				`"status":%d,"latency":%g,"user":%q,"ok":%t}`+"\n",
			r.Time, r.Service, r.Level, r.Msg, r.Host, r.Path, r.Status, r.Latency, r.User, r.OK)
	}
	path := filepath.Join(dir, "rows.ndjson")
	require.NoError(tb, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path
}

// writeOTLPJSON writes what the collector's file exporter would: one ExportLogsServiceRequest per line.
func writeOTLPJSON(tb testing.TB, dir string, rs []row) string {
	tb.Helper()
	var sb strings.Builder
	m := &plog.JSONMarshaler{}
	for start := 0; start < len(rs); start += jsonBatch {
		logs := plog.NewLogs()
		rl := logs.ResourceLogs().AppendEmpty()
		sl := rl.ScopeLogs().AppendEmpty()
		for _, r := range rs[start:min(start+jsonBatch, len(rs))] {
			lr := sl.LogRecords().AppendEmpty()
			lr.SetTimestamp(pcommon.Timestamp(r.Time * int64(time.Millisecond)))
			lr.SetSeverityText(r.Level)
			lr.Body().SetStr(r.Msg)
			a := lr.Attributes()
			a.PutStr("service", r.Service)
			a.PutStr("host", r.Host)
			a.PutStr("path", r.Path)
			a.PutInt("status", r.Status)
			a.PutDouble("latency", r.Latency)
			a.PutStr("user", r.User)
			a.PutBool("ok", r.OK)
		}
		b, err := m.MarshalLogs(logs)
		require.NoError(tb, err)
		sb.Write(b)
		sb.WriteByte('\n')
	}
	path := filepath.Join(dir, "rows.otlp.json")
	require.NoError(tb, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path
}

// writeDelimited writes a header line and then one delimited line per row. No value needs quoting.
func writeDelimited(tb testing.TB, dir, name string, delim string, rs []row) string {
	tb.Helper()
	var sb strings.Builder
	header := []string{"time", "service", "level", "msg", "host", "path", "status", "latency", "user", "ok"}
	sb.WriteString(strings.Join(header, delim))
	sb.WriteByte('\n')
	for _, r := range rs {
		sb.WriteString(strings.Join([]string{
			strconv.FormatInt(r.Time, 10), r.Service, r.Level, r.Msg, r.Host, r.Path,
			strconv.FormatInt(r.Status, 10), strconv.FormatFloat(r.Latency, 'g', -1, 64), r.User,
			strconv.FormatBool(r.OK),
		}, delim))
		sb.WriteByte('\n')
	}
	path := filepath.Join(dir, name)
	require.NoError(tb, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path
}

func writeArrow(tb testing.TB, dir string, rs []row) string {
	tb.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Millisecond}},
		{Name: "service", Type: arrow.BinaryTypes.String},
		{Name: "level", Type: arrow.BinaryTypes.String},
		{Name: "msg", Type: arrow.BinaryTypes.String},
		{Name: "host", Type: arrow.BinaryTypes.String},
		{Name: "path", Type: arrow.BinaryTypes.String},
		{Name: "status", Type: arrow.PrimitiveTypes.Int64},
		{Name: "latency", Type: arrow.PrimitiveTypes.Float64},
		{Name: "user", Type: arrow.BinaryTypes.String},
		{Name: "ok", Type: arrow.FixedWidthTypes.Boolean},
	}, nil)

	path := filepath.Join(dir, "rows.arrow")
	f, err := os.Create(path)
	require.NoError(tb, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(tb, err)
	bld := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bld.Release()

	const perBatch = 50_000
	for start := 0; start < len(rs); start += perBatch {
		for _, r := range rs[start:min(start+perBatch, len(rs))] {
			bld.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(r.Time))
			bld.Field(1).(*array.StringBuilder).Append(r.Service)
			bld.Field(2).(*array.StringBuilder).Append(r.Level)
			bld.Field(3).(*array.StringBuilder).Append(r.Msg)
			bld.Field(4).(*array.StringBuilder).Append(r.Host)
			bld.Field(5).(*array.StringBuilder).Append(r.Path)
			bld.Field(6).(*array.Int64Builder).Append(r.Status)
			bld.Field(7).(*array.Float64Builder).Append(r.Latency)
			bld.Field(8).(*array.StringBuilder).Append(r.User)
			bld.Field(9).(*array.BooleanBuilder).Append(r.OK)
		}
		rec := bld.NewRecordBatch()
		require.NoError(tb, w.Write(rec))
		rec.Release()
	}
	require.NoError(tb, w.Close())
	require.NoError(tb, f.Close())
	return path
}

type factory interface {
	CreateDefaultConfig() component.Config
	CreateLogs(context.Context, receiver.Settings, component.Config, consumer.Logs) (receiver.Logs, error)
	Type() component.Type
}

// run starts a receiver, hands every batch it delivers to onLogs, and returns once rows records
// have arrived.
func run(tb testing.TB, f factory, cfg component.Config, onLogs func(plog.Logs)) {
	tb.Helper()

	var n atomic.Int64
	done := make(chan struct{})
	var once sync.Once
	next, err := consumer.NewLogs(func(_ context.Context, l plog.Logs) error {
		onLogs(l)
		if n.Add(int64(l.LogRecordCount())) >= rows {
			once.Do(func() { close(done) })
		}
		return nil
	})
	require.NoError(tb, err)

	r, err := f.CreateLogs(context.Background(), receivertest.NewNopSettings(f.Type()), cfg, next)
	require.NoError(tb, err)
	require.NoError(tb, r.Start(context.Background(), componenttest.NewNopHost()))
	select {
	case <-done:
	case <-time.After(10 * time.Minute):
		tb.Fatalf("timed out with %d of %d rows", n.Load(), rows)
	}
	require.NoError(tb, r.Shutdown(context.Background()))
}

func measure(b *testing.B, c benchCase) {
	b.Helper()
	b.ReportAllocs()
	cpuStart := cpuTime()
	for b.Loop() {
		run(b, c.f, c.cfg(b), func(plog.Logs) {})
	}
	b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	b.ReportMetric((cpuTime()-cpuStart).Seconds()/float64(b.N), "cpu-s/op")
	b.ReportMetric(peakRSS()/(1<<20), "peak-rss-MB")
}

//nolint:ireturn // The collector API hands a receiver's config around as an interface.
func unmarshal(tb testing.TB, f factory, raw map[string]any) component.Config {
	tb.Helper()
	cfg := f.CreateDefaultConfig()
	require.NoError(tb, confmap.NewFromStringMap(raw).Unmarshal(cfg))
	return cfg
}

// benchCase is one receiver reading one file.
type benchCase struct {
	f   factory
	cfg func(testing.TB) component.Config
	// name is "<receiver>/<format>"; group is the format, for comparing receivers on it.
	name string
}

//nolint:gochecknoglobals // A fixed list shared by the cases.
var columns = []any{"time", "service", "level", "msg", "host", "path", "status", "latency", "user", "ok"}

// rowsFor returns the rows to write, or nil when every file is already in dir.
func rowsFor(tb testing.TB, dir string) []row {
	tb.Helper()
	for _, name := range []string{"rows.parquet", "rows.arrow", "rows.ndjson", "rows.csv", "rows.tsv", "rows.otlp.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			return data()
		}
	}
	return nil
}

// cases builds every receiver and format pair, writing each file once.
func cases(tb testing.TB) []benchCase {
	tb.Helper()
	// BENCH_DIR keeps the generated files between runs, so each case can run in its own process and
	// its peak memory is not hidden behind the cost of writing the files.
	dir := os.Getenv("BENCH_DIR")
	if dir == "" {
		dir = tb.TempDir()
	}
	rs := rowsFor(tb, dir)

	streamio := streamiofilereceiver.NewFactory()
	streamioCase := func(format, path string) benchCase {
		return benchCase{name: "streamio/" + format, f: streamio, cfg: func(tb testing.TB) component.Config {
			tb.Helper()
			return unmarshal(tb, streamio, map[string]any{
				"include": []any{path},
				"fields": map[string]any{
					"timestamp": "time", "severity": "level", "body": "msg", "resource": []any{"service"},
				},
			})
		}}
	}

	filelog := filelogreceiver.NewFactory()
	timeAndSeverity := map[string]any{
		"timestamp": map[string]any{"parse_from": "attributes.time", "layout_type": "epoch", "layout": "ms"},
		"severity":  map[string]any{"parse_from": "attributes.level"},
	}
	filelogCase := func(format, path string, op map[string]any) benchCase {
		merged := func() map[string]any {
			out := map[string]any{}
			for k, v := range timeAndSeverity {
				out[k] = v
			}
			for k, v := range op {
				out[k] = v
			}
			return out
		}
		return benchCase{name: "filelog/" + format, f: filelog, cfg: func(tb testing.TB) component.Config {
			tb.Helper()
			return unmarshal(tb, filelog, map[string]any{
				"include": []any{path}, "start_at": "beginning", "poll_interval": "10ms",
				"operators": []any{merged()},
			})
		}}
	}

	fileOf := func(name string, write func() string) string {
		if rs == nil {
			return filepath.Join(dir, name)
		}
		return write()
	}
	csvPath := fileOf("rows.csv", func() string { return writeDelimited(tb, dir, "rows.csv", ",", rs) })
	tsvPath := fileOf("rows.tsv", func() string { return writeDelimited(tb, dir, "rows.tsv", "\t", rs) })
	ndjsonPath := fileOf("rows.ndjson", func() string { return writeNDJSON(tb, dir, rs) })
	otlpjson := otlpjsonfilereceiver.NewFactory()
	otlpPath := fileOf("rows.otlp.json", func() string { return writeOTLPJSON(tb, dir, rs) })
	header := strings.Join(func() []string {
		out := make([]string, len(columns))
		for i, c := range columns {
			out[i] = c.(string)
		}
		return out
	}(), ",")

	return []benchCase{
		streamioCase("parquet", fileOf("rows.parquet", func() string { return writeParquet(tb, dir, rs) })),
		streamioCase("arrow", fileOf("rows.arrow", func() string { return writeArrow(tb, dir, rs) })),
		streamioCase("ndjson", ndjsonPath),
		filelogCase("ndjson", ndjsonPath, map[string]any{"type": "json_parser"}),
		streamioCase("csv", csvPath),
		// The header line is read as a data row (its time does not parse), so filelog delivers one
		// extra record that the checks below leave out.
		filelogCase("csv", csvPath, map[string]any{"type": "csv_parser", "header": header}),
		streamioCase("tsv", tsvPath),
		filelogCase("tsv", tsvPath, map[string]any{
			"type": "csv_parser", "header": strings.ReplaceAll(header, ",", "\t"), "delimiter": "\t",
		}),
		{name: "otlpjsonfile/otlpjson", f: otlpjson, cfg: func(tb testing.TB) component.Config {
			tb.Helper()
			return unmarshal(tb, otlpjson, map[string]any{
				"include": []any{otlpPath}, "start_at": "beginning", "poll_interval": "10ms",
			})
		}},
	}
}

func BenchmarkCompare(b *testing.B) {
	for _, c := range cases(b) {
		b.Run(c.name, func(b *testing.B) { measure(b, c) })
	}
}

// TestOutputsAgree reads every file once and checks that all receivers deliver the same rows, as far
// as time and severity go, so the benchmark compares receivers doing the same work.
//
//nolint:gocognit // One pass over every receiver and format, which reads best in one place.
func TestOutputsAgree(t *testing.T) {
	want := data()
	var wantSum, wantErrors int64
	for _, r := range want {
		wantSum += r.Time
		if r.Level == "error" {
			wantErrors++
		}
	}

	for _, c := range cases(t) {
		t.Run(c.name, func(t *testing.T) {
			var mu sync.Mutex
			var timed, sum, errors int64
			run(t, c.f, c.cfg(t), func(l plog.Logs) {
				var lt, ls, le int64
				for _, rl := range l.ResourceLogs().All() {
					for _, sl := range rl.ScopeLogs().All() {
						for _, lr := range sl.LogRecords().All() {
							if lr.Timestamp() == 0 {
								continue
							}
							lt++
							ls += int64(lr.Timestamp()) / int64(time.Millisecond)
							if lr.SeverityText() == "error" {
								le++
							}
						}
					}
				}
				mu.Lock()
				timed, sum, errors = timed+lt, sum+ls, errors+le
				mu.Unlock()
			})
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, int64(rows), timed, "records with a time")
			require.Equal(t, wantSum, sum, "sum of times in ms")
			require.Equal(t, wantErrors, errors, "records with severity error")
		})
	}
}
