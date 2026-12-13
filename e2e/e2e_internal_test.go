// Package e2e runs a real collector, with the receiver, a processor and an exporter, over files on
// disk and checks what comes out the other end.
package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/fileexporter"
	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/fileprovider"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/otelcol"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/batchprocessor"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/service/telemetry/otelconftelemetry"

	streamiofilereceiver "github.com/AlexAslan/streamio-otelreceiver"
)

type row struct {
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
	w := parquetgo.NewGenericWriter[row](f, parquetgo.MaxRowsPerRowGroup(300))
	for i := range n {
		_, err = w.Write([]row{{
			Time: 1_704_067_200_000 + int64(i), Level: []string{"info", "warn", "error"}[i%3],
			Msg: fmt.Sprintf("message %d", i), Service: fmt.Sprintf("svc-%d", i%2), Extra: "unused", N: int64(i),
		}})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

func factories(t *testing.T) otelcol.Factories {
	t.Helper()

	receivers, err := otelcol.MakeFactoryMap[receiver.Factory](streamiofilereceiver.NewFactory())
	require.NoError(t, err)
	processors, err := otelcol.MakeFactoryMap[processor.Factory](batchprocessor.NewFactory())
	require.NoError(t, err)
	exporters, err := otelcol.MakeFactoryMap[exporter.Factory](fileexporter.NewFactory())
	require.NoError(t, err)
	return otelcol.Factories{
		Receivers: receivers, Processors: processors, Exporters: exporters,
		Extensions: map[component.Type]extension.Factory{}, Connectors: map[component.Type]connector.Factory{},
		Telemetry: otelconftelemetry.NewFactory(),
	}
}

// runCollector starts a collector with the configuration at cfgPath and returns once it is running.
// It is stopped when the test ends.
func runCollector(t *testing.T, cfgPath string) {
	t.Helper()

	col, err := otelcol.NewCollector(otelcol.CollectorSettings{
		BuildInfo: component.BuildInfo{Command: "e2e", Version: "test"},
		Factories: func() (otelcol.Factories, error) { return factories(t), nil },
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
}

// exported reads the log records the file exporter wrote, one JSON document per line.
func exported(t *testing.T, path string) []map[string]any {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	var records []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for sc.Scan() {
		var doc struct {
			ResourceLogs []struct {
				Resource struct {
					Attributes []struct {
						Key   string `json:"key"`
						Value struct {
							StringValue string `json:"stringValue"`
						} `json:"value"`
					} `json:"attributes"`
				} `json:"resource"`
				ScopeLogs []struct {
					LogRecords []map[string]any `json:"logRecords"`
				} `json:"scopeLogs"`
			} `json:"resourceLogs"`
		}
		if json.Unmarshal(sc.Bytes(), &doc) != nil {
			continue // A line still being written.
		}
		for _, rl := range doc.ResourceLogs {
			service := ""
			for _, a := range rl.Resource.Attributes {
				if a.Key == "service" {
					service = a.Value.StringValue
				}
			}
			for _, sl := range rl.ScopeLogs {
				for _, lr := range sl.LogRecords {
					lr["_service"] = service
					records = append(records, lr)
				}
			}
		}
	}
	return records
}

func TestCollector_ParquetToFileExporter(t *testing.T) {
	const rows = 1000

	dir := t.TempDir()
	data := writeParquet(t, dir, rows)
	out := filepath.Join(dir, "out.json")
	cfgPath := filepath.Join(dir, "collector.yaml")
	require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, `
receivers:
  streamiofile:
    include: [%q]
    columns: [n]
    fields:
      timestamp: time
      severity: level
      body: msg
      resource: [service]
    resource_attributes:
      deployment.environment: e2e
processors:
  batch:
    timeout: 100ms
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
`, data, out), 0o600))

	runCollector(t, cfgPath)

	require.Eventually(t, func() bool { return len(exported(t, out)) >= rows }, 30*time.Second, 100*time.Millisecond)
	records := exported(t, out)
	require.Len(t, records, rows)

	bodies := map[string]bool{}
	severities := map[string]int{}
	services := map[string]int{}
	for _, lr := range records {
		body, _ := lr["body"].(map[string]any)
		bodies[fmt.Sprint(body["stringValue"])] = true
		severities[fmt.Sprint(lr["severityText"])]++
		services[fmt.Sprint(lr["_service"])]++

		assert.NotEmpty(t, lr["timeUnixNano"], "the timestamp column is read")
		attrs, _ := lr["attributes"].([]any)
		require.Len(t, attrs, 1, "only the listed column becomes an attribute, not extra")
		assert.Equal(t, "n", attrs[0].(map[string]any)["key"]) //nolint:forcetypeassert // Test.
	}

	assert.Len(t, bodies, rows, "every message arrived once")
	assert.Equal(t, map[string]int{"info": 334, "warn": 333, "error": 333}, severities)
	assert.Equal(t, map[string]int{"svc-0": 500, "svc-1": 500}, services, "rows are grouped under their resource")
}

// TestCollector_PicksUpAFileThatAppearsLater checks polling: a file written after the collector started
// is read once, and a file already read is not read again.
func TestCollector_PicksUpAFileThatAppearsLater(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "in")
	require.NoError(t, os.Mkdir(in, 0o700))
	out := filepath.Join(dir, "out.json")
	cfgPath := filepath.Join(dir, "collector.yaml")
	require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, `
receivers:
  streamiofile:
    include: [%q]
    poll_interval: 100ms
    fields:
      timestamp: time
      body: msg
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
`, filepath.Join(in, "*.ndjson"), out), 0o600))

	runCollector(t, cfgPath)

	write := func(name string, n int) {
		var sb strings.Builder
		for i := range n {
			fmt.Fprintf(&sb, `{"time":%d,"msg":"%s-%d"}`+"\n", 1_704_067_200_000+i, name, i)
		}
		require.NoError(t, os.WriteFile(filepath.Join(in, name+".ndjson"), []byte(sb.String()), 0o600))
	}

	write("first", 50)
	require.Eventually(t, func() bool { return len(exported(t, out)) == 50 }, 20*time.Second, 50*time.Millisecond)

	write("second", 30)
	require.Eventually(t, func() bool { return len(exported(t, out)) == 80 }, 20*time.Second, 50*time.Millisecond)

	time.Sleep(500 * time.Millisecond)
	assert.Len(t, exported(t, out), 80, "a file that was read is not read again")
}
