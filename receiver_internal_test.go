package streamiofilereceiver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
)

func TestConfig_Validate(t *testing.T) {
	t.Parallel()

	valid := func(mutate func(*Config)) *Config {
		c := createDefaultConfig()
		c.Include = []string{"*.ndjson"}
		mutate(c)
		return c
	}

	for name, tc := range map[string]struct {
		cfg *Config
		ok  bool
	}{
		"defaults with an include": {valid(func(*Config) {}), true},
		"no include":               {createDefaultConfig(), false},
		"unknown format":           {valid(func(c *Config) { c.Format = "xml" }), false},
		"body and unmapped body": {
			valid(func(c *Config) { c.Fields.Unmapped, c.Fields.Body = UnmappedBody, "msg" }), false,
		},
		"unknown unmapped":     {valid(func(c *Config) { c.Fields.Unmapped = "somewhere" }), false},
		"negative batch":       {valid(func(c *Config) { c.BatchSize = -1 }), false},
		"negative buffer":      {valid(func(c *Config) { c.ReadBufferSize = -1 }), false},
		"negative poll":        {valid(func(c *Config) { c.PollInterval = -time.Second }), false},
		"one column two roles": {valid(func(c *Config) { c.Fields.Timestamp, c.Fields.Body = "a", "a" }), false},
		"resource column also a role": {
			valid(func(c *Config) { c.Fields.Body = "a"; c.Fields.Resource = []string{"a"} }), false,
		},
		"empty column":         {valid(func(c *Config) { c.Columns = []string{"a", " "} }), false},
		"empty resource field": {valid(func(c *Config) { c.Fields.Resource = []string{" "} }), false},
		"every role on its own column": {
			valid(func(c *Config) { c.Fields.Timestamp, c.Fields.Body = "t", "b"; c.Fields.Severity = "s" }), true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tc.ok {
				require.NoError(t, tc.cfg.Validate())
			} else {
				require.Error(t, tc.cfg.Validate())
			}
		})
	}
}

// run starts a receiver over cfg, waits until want records have arrived, and returns them.
//
//nolint:ireturn // The collector API returns its receiver as an interface.
func newTestReceiver(t *testing.T, cfg *Config, sink consumer.Logs) receiver.Logs {
	t.Helper()

	settings := receivertest.NewNopSettings(metadata.Type)
	r, err := NewFactory().CreateLogs(context.Background(), settings, cfg, sink)
	require.NoError(t, err)
	return r
}

func run(t *testing.T, cfg *Config, want int) []plog.Logs {
	t.Helper()
	require.NoError(t, cfg.Validate())

	sink := new(consumertest.LogsSink)
	r := newTestReceiver(t, cfg, sink)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return sink.LogRecordCount() >= want }, 10*time.Second, 10*time.Millisecond)
	return sink.AllLogs()
}

func TestReceiver_ReadsNDJSON(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var body strings.Builder
	for i := range 250 {
		fmt.Fprintf(&body, `{"time":"2024-01-01T00:00:%02dZ","level":"info","msg":"m%d","n":%d}`+"\n", i%60, i, i)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.ndjson"), []byte(body.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.ndjson")}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.BatchSize = 100

	got := run(t, cfg, 250)

	total := 0
	for _, l := range got {
		total += l.LogRecordCount()
	}
	assert.Equal(t, 250, total)
	lr := got[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	assert.NotZero(t, lr.Timestamp())
	assert.Equal(t, plog.SeverityNumberInfo, lr.SeverityNumber())
	assert.NotEmpty(t, lr.Body().Str())
	_, hasN := lr.Attributes().Get("n")
	assert.True(t, hasN)
}

func TestReceiver_ReadsCSVAndSkipsExcludedFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	rows := "ts,level,msg\n1704067200,warn,one\n1704067201,error,two\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.csv"), []byte(rows), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "skip.csv"), []byte("ts,level,msg\n1704067200,info,nope\n"), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.csv")}
	cfg.Exclude = []string{filepath.Join(dir, "skip.csv")}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "ts", "level", "msg"

	got := run(t, cfg, 2)

	bodies := map[string]plog.SeverityNumber{}
	for _, l := range got {
		recs := l.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
		for i := range recs.Len() {
			bodies[recs.At(i).Body().Str()] = recs.At(i).SeverityNumber()
		}
	}
	want := map[string]plog.SeverityNumber{"one": plog.SeverityNumberWarn, "two": plog.SeverityNumberError}
	assert.Equal(t, want, bodies)
}

//nolint:govet // The field order is the file's column order.
type parquetLogRow struct {
	Time    int64   `parquet:"time,timestamp(millisecond)"`
	Service string  `parquet:"service,dict"`
	Level   string  `parquet:"level,dict"`
	Msg     string  `parquet:"msg"`
	Latency float64 `parquet:"latency"`
}

func TestReceiver_ReadsParquetIntoResourcesPerService(t *testing.T) {
	t.Parallel()

	rows := make([]parquetLogRow, 500)
	for i := range rows {
		rows[i] = parquetLogRow{
			Time: 1_704_067_200_000 + int64(i), Service: []string{"api", "web"}[i%2], Level: "info",
			Msg: fmt.Sprintf("m%d", i), Latency: float64(i) / 10,
		}
	}
	path := filepath.Join(t.TempDir(), "logs.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[parquetLogRow](f, parquetgo.MaxRowsPerRowGroup(200))
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	cfg := createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.Fields.Resource = []string{"service"}

	got := run(t, cfg, 500)

	perService := map[string]int{}
	for _, l := range got {
		for i := range l.ResourceLogs().Len() {
			rl := l.ResourceLogs().At(i)
			svc, _ := rl.Resource().Attributes().Get("service")
			perService[svc.Str()] += rl.ScopeLogs().At(0).LogRecords().Len()
		}
	}
	assert.Equal(t, map[string]int{"api": 250, "web": 250}, perService)
}

func TestReceiver_PollingPicksUpANewFileOnce(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.ndjson"), []byte("{\"msg\":\"first\"}\n"), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.ndjson")}
	cfg.Fields.Body = "msg"
	cfg.PollInterval = 20 * time.Millisecond

	sink := new(consumertest.LogsSink)
	r := newTestReceiver(t, cfg, sink)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })

	require.Eventually(t, func() bool { return sink.LogRecordCount() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "b.ndjson"), []byte("{\"msg\":\"second\"}\n"), 0o600))
	require.Eventually(t, func() bool { return sink.LogRecordCount() == 2 }, 5*time.Second, 10*time.Millisecond)

	// Several more polls pass without the files being read again.
	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, 2, sink.LogRecordCount())
}

// attributeNames returns the attribute names of every record in logs, sorted and without repeats.
func attributeNames(logs []plog.Logs) []string {
	seen := map[string]struct{}{}
	for _, l := range logs {
		for _, rl := range l.ResourceLogs().All() {
			for _, sl := range rl.ScopeLogs().All() {
				for _, lr := range sl.LogRecords().All() {
					for k := range lr.Attributes().All() {
						seen[k] = struct{}{}
					}
				}
			}
		}
	}
	names := make([]string, 0, len(seen))
	for k := range seen {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

func TestColumns_NDJSONDropsTheOthers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rows.ndjson")
	var sb strings.Builder
	for i := range 20 {
		fmt.Fprintf(&sb, `{"time":%d,"msg":"m%d","tag":"t","other":1,"more":"x"}`+"\n", 1_704_067_200_000+i, i)
	}
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"

	assert.Equal(t, []string{"more", "other", "tag"}, attributeNames(run(t, cfg, 20)))

	cfg = createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
	cfg.Columns = []string{"tag"}
	logs := run(t, cfg, 20)

	assert.Equal(t, []string{"tag"}, attributeNames(logs))
	lr := logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	assert.Equal(t, "m0", lr.Body().Str(), "a column with a role is read without being listed")
	assert.NotZero(t, lr.Timestamp())
}

func TestColumns_ParquetReadsOnlyThoseColumns(t *testing.T) {
	rows := make([]mixedRow, 50)
	for i := range rows {
		rows[i] = mixedRow{Time: 1_704_067_200_000 + int64(i), Msg: fmt.Sprintf("m%d", i), Svc: "s", Tag: "t", Score: 1}
	}
	path := filepath.Join(t.TempDir(), "rows.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[mixedRow](f)
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	for _, columnar := range []bool{true, false} {
		cfg := createDefaultConfig()
		cfg.Include = []string{path}
		cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
		cfg.Columns = []string{"tag", "score"}
		cfg.Formats.Parquet.Columnar = columnar

		assert.Equal(t, []string{"score", "tag"}, attributeNames(run(t, cfg, len(rows))), "columnar %v", columnar)
	}
}

// TestReceiver_ReadBufferSizeKeepsEveryRow checks a read buffer far smaller than a line still reads every row.
func TestReceiver_ReadBufferSizeKeepsEveryRow(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var body strings.Builder
	for i := range 400 {
		fmt.Fprintf(&body, `{"time":"2024-01-01T00:00:%02dZ","level":"info","msg":"m%d","n":%d}`+"\n", i%60, i, i)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.ndjson"), []byte(body.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.ndjson")}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.ReadBufferSize = 64

	got := run(t, cfg, 400)

	total := 0
	for _, l := range got {
		total += l.LogRecordCount()
	}
	assert.Equal(t, 400, total)
}

var errDownstreamFull = errors.New("downstream is full")

// logRecords returns the sum of the named counter's data points, or -1 when it has none.
func logRecords(t *testing.T, tel *componenttest.Telemetry, name string) int64 {
	t.Helper()

	m, err := tel.GetMetric(name)
	if err != nil {
		return -1
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	require.True(t, ok, "%s is not an integer sum", name)

	var total int64
	for _, dp := range sum.DataPoints {
		total += dp.Value
	}
	return total
}

func TestReceiver_CountsAcceptedLogRecords(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var body strings.Builder
	for i := range 300 {
		fmt.Fprintf(&body, `{"time":"2024-01-01T00:00:%02dZ","level":"info","msg":"m%d"}`+"\n", i%60, i)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.ndjson"), []byte(body.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.ndjson")}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.BatchSize = 50
	require.NoError(t, cfg.Validate())

	tel := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tel.Shutdown(context.Background())) })
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.TelemetrySettings = tel.NewTelemetrySettings()

	sink := new(consumertest.LogsSink)
	r, err := NewFactory().CreateLogs(context.Background(), settings, cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })
	require.Eventually(t, func() bool { return sink.LogRecordCount() == 300 }, 10*time.Second, 10*time.Millisecond)

	assert.Equal(t, int64(300), logRecords(t, tel, "otelcol_receiver_accepted_log_records"))
	assert.LessOrEqual(t, logRecords(t, tel, "otelcol_receiver_refused_log_records"), int64(0), "nothing was refused")
}

func TestReceiver_CountsRefusedLogRecords(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var body strings.Builder
	for i := range 120 {
		fmt.Fprintf(&body, `{"time":"2024-01-01T00:00:%02dZ","level":"info","msg":"m%d"}`+"\n", i%60, i)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a.ndjson"), []byte(body.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{filepath.Join(dir, "*.ndjson")}
	cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
	cfg.BatchSize = 40
	cfg.Workers = 1
	require.NoError(t, cfg.Validate())

	tel := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tel.Shutdown(context.Background())) })
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.TelemetrySettings = tel.NewTelemetrySettings()

	refuse := consumertest.NewErr(errDownstreamFull)
	r, err := NewFactory().CreateLogs(context.Background(), settings, cfg, refuse)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })

	require.Eventually(t, func() bool {
		return logRecords(t, tel, "otelcol_receiver_refused_log_records") >= 40
	}, 10*time.Second, 10*time.Millisecond)
	assert.LessOrEqual(t, logRecords(t, tel, "otelcol_receiver_accepted_log_records"), int64(0), "nothing was accepted")
}
