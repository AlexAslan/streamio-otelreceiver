package streamiofilereceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
)

const benchRows = 200_000

//nolint:govet // The field order is the file's column order.
type benchRow struct {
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

func benchData() []benchRow {
	rows := make([]benchRow, benchRows)
	for i := range rows {
		rows[i] = benchRow{
			Time: 1_704_067_200_000 + int64(i), Service: fmt.Sprintf("svc-%d", i%12),
			Level: []string{"info", "warn", "error"}[i%3],
			Msg:   fmt.Sprintf("request %d handled", i), Host: fmt.Sprintf("host-%d", i%40),
			Path:   fmt.Sprintf("/api/v%d/items", i%5),
			Status: int64(200 + i%4), Latency: float64(i%1000) / 7, User: fmt.Sprintf("user-%d", i%5000), OK: i%9 != 0,
		}
	}
	return rows
}

func writeBenchParquet(b *testing.B, rows []benchRow) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), "bench.parquet")
	f, err := os.Create(path)
	require.NoError(b, err)
	w := parquetgo.NewGenericWriter[benchRow](f, parquetgo.MaxRowsPerRowGroup(50_000))
	_, err = w.Write(rows)
	require.NoError(b, err)
	require.NoError(b, w.Close())
	require.NoError(b, f.Close())
	return path
}

func writeBenchNDJSON(b *testing.B, rows []benchRow) string {
	b.Helper()
	var sb strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&sb, `{"time":%d,"service":%q,"level":%q,"msg":%q,"host":%q,"path":%q,`+
			`"status":%d,"latency":%g,"user":%q,"ok":%t}`+"\n",
			r.Time, r.Service, r.Level, r.Msg, r.Host, r.Path, r.Status, r.Latency, r.User, r.OK)
	}
	path := filepath.Join(b.TempDir(), "bench.ndjson")
	require.NoError(b, os.WriteFile(path, []byte(sb.String()), 0o600))
	return path
}

// benchReceiver reads path once per iteration into a consumer that only counts.
func benchReceiver(b *testing.B, path string, tune func(*Config)) {
	b.Helper()

	cfg := createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.Fields.Resource = []string{"service"}
	if tune != nil {
		tune(cfg)
	}
	require.NoError(b, cfg.Validate())

	b.ReportAllocs()
	for b.Loop() {
		var n atomic.Int64
		done := make(chan struct{})
		next, err := consumer.NewLogs(func(_ context.Context, l plog.Logs) error {
			if n.Add(int64(l.LogRecordCount())) >= benchRows {
				select {
				case <-done:
				default:
					close(done)
				}
			}
			return nil
		})
		require.NoError(b, err)

		settings := receivertest.NewNopSettings(metadata.Type)
		r, err := NewFactory().CreateLogs(context.Background(), settings, cfg, next)
		require.NoError(b, err)
		require.NoError(b, r.Start(context.Background(), componenttest.NewNopHost()))
		select {
		case <-done:
		case <-time.After(time.Minute):
			b.Fatal("timed out waiting for rows")
		}
		require.NoError(b, r.Shutdown(context.Background()))
	}
	b.ReportMetric(float64(benchRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkReceiver_Parquet(b *testing.B) {
	benchReceiver(b, writeBenchParquet(b, benchData()), nil)
}

func BenchmarkReceiver_ParquetOneWorker(b *testing.B) {
	benchReceiver(b, writeBenchParquet(b, benchData()), func(c *Config) { c.Workers = 1 })
}

func BenchmarkReceiver_NDJSON(b *testing.B) {
	benchReceiver(b, writeBenchNDJSON(b, benchData()), nil)
}

func BenchmarkReceiver_ParquetColumnar(b *testing.B) {
	benchReceiver(b, writeBenchParquet(b, benchData()), func(c *Config) { c.Formats.Parquet.Columnar = true })
}

func BenchmarkReceiver_ParquetColumnarOneWorker(b *testing.B) {
	benchReceiver(b, writeBenchParquet(b, benchData()), func(c *Config) {
		c.Formats.Parquet.Columnar, c.Workers = true, 1
	})
}

func BenchmarkReceiver_ParquetRecords(b *testing.B) {
	benchReceiver(b, writeBenchParquet(b, benchData()), func(c *Config) { c.Formats.Parquet.Columnar = false })
}
