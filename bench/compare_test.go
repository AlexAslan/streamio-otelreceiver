// Package bench compares streamiofilereceiver with the contrib filelogreceiver and
// otlpjsonfilereceiver on the same rows, each reading a file into a consumer that only counts.
package bench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	Time    int64   `parquet:"time,timestamp(millisecond)"`
	Service string  `parquet:"service,dict"`
	Level   string  `parquet:"level,dict"`
	Msg     string  `parquet:"msg"`
	Host    string  `parquet:"host,dict"`
	Path    string  `parquet:"path,dict"`
	Status  int64   `parquet:"status"`
	Latency float64 `parquet:"latency"`
	User    string  `parquet:"user"`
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
		fmt.Fprintf(&sb, `{"time":%d,"service":%q,"level":%q,"msg":%q,"host":%q,"path":%q,"status":%d,"latency":%g,"user":%q,"ok":%t}`+"\n",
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

type factory interface {
	CreateDefaultConfig() component.Config
	CreateLogs(context.Context, receiver.Settings, component.Config, consumer.Logs) (receiver.Logs, error)
	Type() component.Type
}

// runOnce starts a receiver and returns when it has delivered every row.
func runOnce(b *testing.B, f factory, cfg component.Config) {
	b.Helper()

	var n atomic.Int64
	done := make(chan struct{})
	next, err := consumer.NewLogs(func(_ context.Context, l plog.Logs) error {
		if n.Add(int64(l.LogRecordCount())) == rows {
			close(done)
		}
		return nil
	})
	require.NoError(b, err)

	r, err := f.CreateLogs(context.Background(), receivertest.NewNopSettings(f.Type()), cfg, next)
	require.NoError(b, err)
	require.NoError(b, r.Start(context.Background(), componenttest.NewNopHost()))
	select {
	case <-done:
	case <-time.After(10 * time.Minute):
		b.Fatalf("timed out with %d of %d rows", n.Load(), rows)
	}
	require.NoError(b, r.Shutdown(context.Background()))
}

func measure(b *testing.B, f factory, mk func() component.Config) {
	b.Helper()
	b.ReportAllocs()
	for b.Loop() {
		runOnce(b, f, mk())
	}
	b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

func unmarshal(b *testing.B, f factory, raw map[string]any) component.Config {
	b.Helper()
	cfg := f.CreateDefaultConfig()
	require.NoError(b, confmap.NewFromStringMap(raw).Unmarshal(cfg))
	return cfg
}

func BenchmarkCompare(b *testing.B) {
	dir := b.TempDir()
	rs := data()
	parquet := writeParquet(b, dir, rs)
	ndjson := writeNDJSON(b, dir, rs)
	otlp := writeOTLPJSON(b, dir, rs)

	streamio := streamiofilereceiver.NewFactory()
	streamioCfg := func(path string) func() component.Config {
		return func() component.Config {
			return unmarshal(b, streamio, map[string]any{
				"include": []any{path}, "fields": map[string]any{"timestamp": "time", "severity": "level",
					"body": "msg", "resource": []any{"service"}},
			})
		}
	}
	b.Run("streamio/parquet", func(b *testing.B) { measure(b, streamio, streamioCfg(parquet)) })
	b.Run("streamio/ndjson", func(b *testing.B) { measure(b, streamio, streamioCfg(ndjson)) })

	filelog := filelogreceiver.NewFactory()
	b.Run("filelog/ndjson", func(b *testing.B) {
		measure(b, filelog, func() component.Config {
			return unmarshal(b, filelog, map[string]any{
				"include": []any{ndjson}, "start_at": "beginning", "poll_interval": "10ms",
				"operators": []any{map[string]any{
					"type":      "json_parser",
					"timestamp": map[string]any{"parse_from": "attributes.time", "layout_type": "epoch", "layout": "ms"},
					"severity":  map[string]any{"parse_from": "attributes.level"},
				}},
			})
		})
	})

	otlpjson := otlpjsonfilereceiver.NewFactory()
	b.Run("otlpjsonfile/otlpjson", func(b *testing.B) {
		measure(b, otlpjson, func() component.Config {
			return unmarshal(b, otlpjson, map[string]any{
				"include": []any{otlp}, "start_at": "beginning", "poll_interval": "10ms",
			})
		})
	})
}
