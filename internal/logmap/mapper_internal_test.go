package logmap

import (
	"testing"
	"time"

	"github.com/AlexAslan/streamio/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// defaults is what the receiver's default configuration maps with.
func defaults() Options {
	return Options{Fields: Fields{TimestampFormat: TimestampAuto, Unmapped: UnmappedAttributes}}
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

	opts := defaults()
	opts.Fields.Timestamp, opts.Fields.Body, opts.Fields.Severity = "ts", "msg", "level"
	opts.Fields.TraceID, opts.Fields.SpanID = "trace", "span"
	opts.Fields.Resource = []string{"service"}
	opts.ResourceAttributes = map[string]string{"env": "test"}

	m := NewMapper(opts, "/data/app.ndjson")
	m.now = func() time.Time { return time.Unix(100, 0) }
	b := m.NewBatch()
	b.Add(rowOf(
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

	opts := defaults()
	opts.Fields.Unmapped = UnmappedBody
	b := NewMapper(opts, "").NewBatch()
	b.Add(rowOf("a", record.Int64(1, record.SemanticNone), "b", str("x")))

	lr := b.logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	assert.Equal(t, map[string]any{"a": int64(1), "b": "x"}, lr.Body().Map().AsRaw())
	assert.Zero(t, lr.Attributes().Len())
}

func TestMapper_RowsWithDifferentResourcesAreSeparated(t *testing.T) {
	t.Parallel()

	opts := defaults()
	opts.Fields.Resource = []string{"service"}
	b := NewMapper(opts, "").NewBatch()
	for _, svc := range []string{"a", "b", "a", "a"} {
		b.Add(rowOf("service", str(svc), "n", record.Int64(1, record.SemanticNone)))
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

			opts := defaults()
			opts.Fields.TimestampFormat = tc.format
			got, ok := NewMapper(opts, "").timestamp(tc.value)

			require.True(t, ok)
			assert.InDelta(t, float64(tc.want), float64(got), 1e3)
		})
	}

	t.Run("rfc3339 does not guess at digits", func(t *testing.T) {
		t.Parallel()
		opts := defaults()
		opts.Fields.TimestampFormat = TimestampRFC339
		_, ok := NewMapper(opts, "").timestamp(str("1704067201500"))
		assert.False(t, ok)
	})

	t.Run("text that is not a time is left unset", func(t *testing.T) {
		t.Parallel()
		_, ok := NewMapper(defaults(), "").timestamp(str("yesterday"))
		assert.False(t, ok)
	})
}
