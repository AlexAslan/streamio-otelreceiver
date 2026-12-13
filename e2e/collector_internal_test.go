//go:build integration

// Package e2e runs a real collector, with the receiver, a processor and an exporter, over files on
// disk and checks what comes out the other end. Run it with -tags=integration.
package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/fileprovider"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/otelcol"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/batchprocessor"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/service/telemetry/otelconftelemetry"
	"go.uber.org/goleak"

	streamiofilereceiver "github.com/AlexAslan/streamio-otelreceiver"
)

// TestMain fails the run if a collector leaves a goroutine behind after it has been shut down.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// sinkExporter is an exporter that keeps what it is given, so a test reads the logs the pipeline
// delivered instead of parsing an exporter's output.
type sinkExporter struct {
	*consumertest.LogsSink
	component.StartFunc
	component.ShutdownFunc
}

// sinkFactory returns a factory for an exporter named "sink" that delivers to sink.
//
//nolint:ireturn // The collector API returns its factories as interfaces.
func sinkFactory(sink *consumertest.LogsSink) exporter.Factory {
	return exporter.NewFactory(
		component.MustNewType("sink"),
		func() component.Config { return &struct{}{} },
		exporter.WithLogs(
			func(context.Context, exporter.Settings, component.Config) (exporter.Logs, error) {
				return sinkExporter{LogsSink: sink}, nil
			},
			component.StabilityLevelDevelopment,
		),
	)
}

func factories(t *testing.T, sink *consumertest.LogsSink) otelcol.Factories {
	t.Helper()

	receivers, err := otelcol.MakeFactoryMap[receiver.Factory](streamiofilereceiver.NewFactory())
	require.NoError(t, err)
	processors, err := otelcol.MakeFactoryMap[processor.Factory](batchprocessor.NewFactory())
	require.NoError(t, err)
	exporters, err := otelcol.MakeFactoryMap[exporter.Factory](sinkFactory(sink))
	require.NoError(t, err)
	return otelcol.Factories{
		Receivers: receivers, Processors: processors, Exporters: exporters,
		Extensions: map[component.Type]extension.Factory{}, Connectors: map[component.Type]connector.Factory{},
		Telemetry: otelconftelemetry.NewFactory(),
	}
}

// pipeline is the configuration every test uses: the receiver, then batch, then the sink. receiver is
// the receiver's own settings, indented by four spaces.
func pipeline(receiver string) string {
	return fmt.Sprintf(`
receivers:
  streamiofile:
%s
processors:
  batch:
    timeout: 50ms
exporters:
  sink: {}
service:
  telemetry:
    metrics:
      level: none
  pipelines:
    logs:
      receivers: [streamiofile]
      processors: [batch]
      exporters: [sink]
`, receiver)
}

// runCollector starts a collector whose logs go to the returned sink, and stops it when the test ends.
func runCollector(t *testing.T, config string) *consumertest.LogsSink {
	t.Helper()

	cfgPath := filepath.Join(t.TempDir(), "collector.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte(config), 0o600))

	sink := new(consumertest.LogsSink)
	col, err := otelcol.NewCollector(otelcol.CollectorSettings{
		BuildInfo: component.BuildInfo{Command: "e2e", Version: "test"},
		Factories: func() (otelcol.Factories, error) { return factories(t, sink), nil },
		ConfigProviderSettings: otelcol.ConfigProviderSettings{
			ResolverSettings: confmap.ResolverSettings{
				URIs:              []string{cfgPath},
				ProviderFactories: []confmap.ProviderFactory{fileprovider.NewFactory()},
			},
		},
	})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- col.Run(context.Background()) }()

	deadline := time.After(20 * time.Second)
	for col.GetState() != otelcol.StateRunning {
		select {
		case runErr := <-done:
			require.FailNow(t, "the collector stopped while starting", "%v", runErr)
		case <-deadline:
			require.FailNow(t, "the collector did not start", "state %v", col.GetState())
		case <-time.After(20 * time.Millisecond):
		}
	}

	t.Cleanup(func() {
		col.Shutdown()
		select {
		case runErr := <-done:
			assert.NoError(t, runErr)
		case <-time.After(20 * time.Second):
			t.Error("the collector did not stop")
		}
	})
	return sink
}

// records returns every log record the sink holds, with the resource it arrived under.
func records(sink *consumertest.LogsSink) []record {
	var out []record
	for _, logs := range sink.AllLogs() {
		for _, rl := range logs.ResourceLogs().All() {
			for _, sl := range rl.ScopeLogs().All() {
				for _, lr := range sl.LogRecords().All() {
					out = append(out, record{lr: lr, resource: rl.Resource()})
				}
			}
		}
	}
	return out
}

// record is one log record and the resource it arrived under.
type record struct {
	lr       plog.LogRecord
	resource pcommon.Resource
}

type parquetRow struct {
	Level   string `parquet:"level,dict"`
	Msg     string `parquet:"msg"`
	Service string `parquet:"service,dict"`
	Extra   string `parquet:"extra"`
	Time    int64  `parquet:"time,timestamp(millisecond)"`
	N       int64  `parquet:"n"`
}

func writeParquet(t *testing.T, dir string, n int) string {
	t.Helper()

	path := filepath.Join(dir, "logs.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[parquetRow](f, parquetgo.MaxRowsPerRowGroup(300))
	for i := range n {
		_, err = w.Write([]parquetRow{{
			Time: 1_704_067_200_000 + int64(i), Level: []string{"info", "warn", "error"}[i%3],
			Msg: fmt.Sprintf("message %d", i), Service: fmt.Sprintf("svc-%d", i%2), Extra: "unused", N: int64(i),
		}})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

func TestCollector_ParquetThroughTheBatchProcessor(t *testing.T) {
	const rows = 1000
	data := writeParquet(t, t.TempDir(), rows)

	sink := runCollector(t, pipeline(fmt.Sprintf(`    include: [%q]
    columns: [n]
    fields:
      timestamp: time
      severity: level
      body: msg
      resource: [service]
    resource_attributes:
      deployment.environment: e2e`, data)))

	require.Eventually(t, func() bool { return sink.LogRecordCount() >= rows }, 30*time.Second, 50*time.Millisecond)
	got := records(sink)
	require.Len(t, got, rows)

	bodies := map[string]bool{}
	severities := map[string]int{}
	services := map[string]int{}
	for _, r := range got {
		bodies[r.lr.Body().Str()] = true
		severities[r.lr.SeverityText()]++
		service, _ := r.resource.Attributes().Get("service")
		services[service.Str()]++

		environment, _ := r.resource.Attributes().Get("deployment.environment")
		assert.Equal(t, "e2e", environment.Str())
		assert.NotZero(t, r.lr.Timestamp(), "the timestamp column is read")
		assert.Equal(t, 1, r.lr.Attributes().Len(), "only the listed column becomes an attribute, not extra")
		_, ok := r.lr.Attributes().Get("n")
		assert.True(t, ok)
	}

	assert.Len(t, bodies, rows, "every message arrived once")
	assert.Equal(t, map[string]int{"info": 334, "warn": 333, "error": 333}, severities)
	assert.Equal(t, map[string]int{"svc-0": 500, "svc-1": 500}, services, "rows are grouped under their resource")
}

// TestCollector_PicksUpAFileThatAppearsLater checks polling: a file written after the collector started
// is read once, and a file already read is not read again.
func TestCollector_PicksUpAFileThatAppearsLater(t *testing.T) {
	in := t.TempDir()
	sink := runCollector(t, pipeline(fmt.Sprintf(`    include: [%q]
    poll_interval: 100ms
    fields:
      timestamp: time
      body: msg`, filepath.Join(in, "*.ndjson"))))

	write := func(name string, n int) {
		var sb strings.Builder
		for i := range n {
			fmt.Fprintf(&sb, `{"time":%d,"msg":"%s-%d"}`+"\n", 1_704_067_200_000+i, name, i)
		}
		require.NoError(t, os.WriteFile(filepath.Join(in, name+".ndjson"), []byte(sb.String()), 0o600))
	}

	write("first", 50)
	require.Eventually(t, func() bool { return sink.LogRecordCount() == 50 }, 20*time.Second, 50*time.Millisecond)

	write("second", 30)
	require.Eventually(t, func() bool { return sink.LogRecordCount() == 80 }, 20*time.Second, 50*time.Millisecond)

	// There is nothing to wait for when a file is not read again, so give a poll or two to happen.
	time.Sleep(500 * time.Millisecond)
	assert.Equal(t, 80, sink.LogRecordCount(), "a file that was read is not read again")
}
