package streamiofilereceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlexAslan/streamio/record"
	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"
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
		"negative poll":        {valid(func(c *Config) { c.PollInterval = -time.Second }), false},
		"one column two roles": {valid(func(c *Config) { c.Fields.Timestamp, c.Fields.Body = "a", "a" }), false},
		"resource column also a role": {
			valid(func(c *Config) { c.Fields.Body = "a"; c.Fields.Resource = []string{"a"} }), false,
		},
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

func rowOf(fields ...any) record.Record {
	var rec record.Record
	for i := 0; i < len(fields); i += 2 {
		rec = rec.Append(fields[i].(string), fields[i+1].(record.Value)) //nolint:forcetypeassert // Test helper.
	}
	return rec
}

func str(s string) record.Value { return record.Bytes([]byte(s)) }

func TestMapper_MapsEveryRole(t *testing.T) {
	t.Parallel()

	cfg := createDefaultConfig()
	cfg.Fields.Timestamp, cfg.Fields.Body, cfg.Fields.Severity = "ts", "msg", "level"
	cfg.Fields.TraceID, cfg.Fields.SpanID = "trace", "span"
	cfg.Fields.Resource = []string{"service"}
	cfg.ResourceAttributes = map[string]string{"env": "test"}

	m := newMapper(cfg, "/data/app.ndjson")
	m.now = func() time.Time { return time.Unix(100, 0) }
	b := m.newBatch()
	b.add(rowOf(
		"ts", record.Int64(1_704_067_200_123, record.SemanticTimestampMillis),
		"msg", str("hello"), "level", str("WARN"),
		"trace", str("0102030405060708090a0b0c0d0e0f10"), "span", str("0102030405060708"),
		"service", str("api"), "status", record.Int64(200, record.SemanticNone),
		"ok", record.Bool(true), "ratio", record.Float64(0.5), "gone", record.Null(),
	))

	require.Equal(t, 1, b.logs.LogRecordCount())
	rl := b.logs.ResourceLogs().At(0)
	res := rl.Resource().Attributes().AsRaw()
	assert.Equal(t, map[string]any{"env": "test", "service": "api", "log.file.path": "/data/app.ndjson"}, res)

	lr := rl.ScopeLogs().At(0).LogRecords().At(0)
	assert.Equal(t, time.UnixMilli(1_704_067_200_123).UnixNano(), int64(lr.Timestamp()))
	assert.Equal(t, time.Unix(100, 0).UnixNano(), int64(lr.ObservedTimestamp()))
	assert.Equal(t, "hello", lr.Body().Str())
	assert.Equal(t, "WARN", lr.SeverityText())
	assert.Equal(t, plog.SeverityNumberWarn, lr.SeverityNumber())
	assert.Equal(t, pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, lr.TraceID())
	assert.Equal(t, pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8}, lr.SpanID())
	assert.Equal(t, map[string]any{"status": int64(200), "ok": true, "ratio": 0.5}, lr.Attributes().AsRaw())
}

func TestMapper_UnmappedColumnsCanGoInTheBody(t *testing.T) {
	t.Parallel()

	cfg := createDefaultConfig()
	cfg.Fields.Unmapped = UnmappedBody
	b := newMapper(cfg, "").newBatch()
	b.add(rowOf("a", record.Int64(1, record.SemanticNone), "b", str("x")))

	lr := b.logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	assert.Equal(t, map[string]any{"a": int64(1), "b": "x"}, lr.Body().Map().AsRaw())
	assert.Zero(t, lr.Attributes().Len())
}

func TestMapper_RowsWithDifferentResourcesAreSeparated(t *testing.T) {
	t.Parallel()

	cfg := createDefaultConfig()
	cfg.Fields.Resource = []string{"service"}
	b := newMapper(cfg, "").newBatch()
	for _, svc := range []string{"a", "b", "a", "a"} {
		b.add(rowOf("service", str(svc), "n", record.Int64(1, record.SemanticNone)))
	}

	assert.Equal(t, 2, b.logs.ResourceLogs().Len())
	assert.Equal(t, 4, b.logs.LogRecordCount())
}

func TestMapper_Timestamps(t *testing.T) {
	t.Parallel()

	want := time.Date(2024, 1, 1, 0, 0, 1, 500_000_000, time.UTC).UnixNano()
	for name, tc := range map[string]struct {
		format string
		value  record.Value
		want   int64
	}{
		"rfc3339 text":          {TimestampAuto, str("2024-01-01T00:00:01.5Z"), want},
		"layout text":           {"2006-01-02 15:04:05.000", str("2024-01-01 00:00:01.500"), want},
		"auto reads digit text": {TimestampAuto, str("1704067201500"), want},
		"unix seconds":          {TimestampUnixS, record.Int64(1_704_067_201, record.SemanticNone), want - 5e8},
		"unix millis":           {TimestampUnixMS, record.Int64(1_704_067_201_500, record.SemanticNone), want},
		"unix micros":           {TimestampUnixUS, record.Int64(1_704_067_201_500_000, record.SemanticNone), want},
		"unix nanos":            {TimestampUnixNS, record.Int64(want, record.SemanticNone), want},
		"auto sees seconds":     {TimestampAuto, record.Int64(1_704_067_201, record.SemanticNone), want - 5e8},
		"auto sees millis":      {TimestampAuto, record.Int64(1_704_067_201_500, record.SemanticNone), want},
		"fractional seconds":    {TimestampUnixS, record.Float64(1_704_067_201.5), want},
		"native micros":         {TimestampAuto, record.Int64(1_704_067_201_500_000, record.SemanticTimestampMicros), want},
		"a date": {
			TimestampAuto, record.Int64(19723, record.SemanticDate),
			time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg := createDefaultConfig()
			cfg.Fields.TimestampFormat = tc.format
			got, ok := newMapper(cfg, "").timestamp(tc.value)

			require.True(t, ok)
			assert.InDelta(t, float64(tc.want), float64(got), 1e3)
		})
	}

	t.Run("rfc3339 does not guess at digits", func(t *testing.T) {
		t.Parallel()
		cfg := createDefaultConfig()
		cfg.Fields.TimestampFormat = TimestampRFC339
		_, ok := newMapper(cfg, "").timestamp(str("1704067201500"))
		assert.False(t, ok)
	})

	t.Run("text that is not a time is left unset", func(t *testing.T) {
		t.Parallel()
		_, ok := newMapper(createDefaultConfig(), "").timestamp(str("yesterday"))
		assert.False(t, ok)
	})
}

// run starts a receiver over cfg, waits until want records have arrived, and returns them.
//
//nolint:ireturn // The collector API returns its receiver as an interface.
func newTestReceiver(t *testing.T, cfg *Config, sink consumer.Logs) receiver.Logs {
	t.Helper()

	settings := receivertest.NewNopSettings(component.MustNewType(typeStr))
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
