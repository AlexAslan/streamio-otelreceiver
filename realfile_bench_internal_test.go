package streamiofilereceiver

import (
	"context"
	"os"
	"strconv"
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

// realFileEnv names a Parquet file in the OpenTelemetry logs layout (ClickHouse's TextBench is one),
// which BenchmarkReceiver_RealFile reads. The benchmark is skipped when it is unset.
const realFileEnv = "STREAMIO_REAL_PARQUET"

// realWorkersEnv, when set, is the number of decode workers to use instead of one per CPU.
const realWorkersEnv = "STREAMIO_REAL_WORKERS"

// BenchmarkReceiver_RealFile reads a real log export, with its nested attribute maps, once per iteration.
func BenchmarkReceiver_RealFile(b *testing.B) {
	path := os.Getenv(realFileEnv)
	if path == "" {
		b.Skipf("%s is not set", realFileEnv)
	}

	f, err := os.Open(path)
	require.NoError(b, err)
	info, err := f.Stat()
	require.NoError(b, err)
	pf, err := parquetgo.OpenFile(f, info.Size(), parquetgo.SkipPageIndex(true), parquetgo.SkipBloomFilters(true))
	require.NoError(b, err)
	total := pf.NumRows()
	require.NoError(b, f.Close())

	cfg := createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields = FieldsConfig{
		Timestamp: "Timestamp", TimestampFormat: TimestampAuto, Severity: "SeverityText", Body: "Body",
		TraceID: "TraceId", SpanID: "SpanId", Resource: []string{"ServiceName"}, Unmapped: UnmappedAttributes,
	}
	if w := os.Getenv(realWorkersEnv); w != "" {
		n, convErr := strconv.Atoi(w)
		require.NoError(b, convErr)
		cfg.Workers = n
	}
	if n := os.Getenv("STREAMIO_REAL_BATCH"); n != "" {
		size, convErr := strconv.Atoi(n)
		require.NoError(b, convErr)
		cfg.BatchSize = size
	}
	require.NoError(b, cfg.Validate())

	b.ReportAllocs()
	for b.Loop() {
		var n atomic.Int64
		done := make(chan struct{})
		next, nextErr := consumer.NewLogs(func(_ context.Context, l plog.Logs) error {
			if n.Add(int64(l.LogRecordCount())) >= total {
				select {
				case <-done:
				default:
					close(done)
				}
			}
			return nil
		})
		require.NoError(b, nextErr)

		settings := receivertest.NewNopSettings(metadata.Type)
		r, createErr := NewFactory().CreateLogs(context.Background(), settings, cfg, next)
		require.NoError(b, createErr)
		require.NoError(b, r.Start(context.Background(), componenttest.NewNopHost()))
		select {
		case <-done:
		case <-time.After(30 * time.Minute):
			b.Fatalf("timed out with %d of %d rows", n.Load(), total)
		}
		require.NoError(b, r.Shutdown(context.Background()))
	}
	b.ReportMetric(float64(total)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	b.ReportMetric(float64(info.Size())/(1<<20), "file-MB")
}
