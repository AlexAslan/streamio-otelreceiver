package streamiofilereceiver

import (
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

const (
	nanosPerSecond = int64(time.Second)
	millisToNanos  = int64(time.Millisecond)
	microsToNanos  = int64(time.Microsecond)
	secondsPerDay  = int64(24 * 60 * 60)
)

// severityFor maps the usual level names to OpenTelemetry severity numbers, or zero if unknown.
func severityFor(text string) plog.SeverityNumber {
	switch strings.ToLower(text) {
	case "trace":
		return plog.SeverityNumberTrace
	case "debug":
		return plog.SeverityNumberDebug
	case "info", "information":
		return plog.SeverityNumberInfo
	case "notice":
		return plog.SeverityNumberInfo2
	case "warn", "warning":
		return plog.SeverityNumberWarn
	case "error", "err":
		return plog.SeverityNumberError
	case "critical", "crit":
		return plog.SeverityNumberError2
	case "fatal", "panic", "emerg":
		return plog.SeverityNumberFatal
	default:
		return plog.SeverityNumberUnspecified
	}
}

// mapper turns rows into log records following a Config.
type mapper struct {
	cfg      *Config
	resource map[string]struct{}
	now      func() time.Time
	file     string
	// roles is how many columns go somewhere other than the attributes, so a row's attribute map
	// can be sized without them.
	roles int
}

func newMapper(cfg *Config, file string) *mapper {
	m := &mapper{cfg: cfg, file: file, now: time.Now, resource: make(map[string]struct{}, len(cfg.Fields.Resource))}
	for _, name := range cfg.Fields.Resource {
		m.resource[name] = struct{}{}
	}
	for _, name := range []string{
		cfg.Fields.Timestamp, cfg.Fields.Body, cfg.Fields.Severity, cfg.Fields.TraceID, cfg.Fields.SpanID,
	} {
		if name != "" {
			m.roles++
		}
	}
	m.roles += len(m.resource)
	return m
}

// batch builds one plog.Logs out of rows, grouping them under a resource per distinct set of
// resource-field values.
type batch struct {
	m      *mapper
	scopes map[string]plog.LogRecordSlice
	logs   plog.Logs
	keyBuf []byte
	// strs, when set, holds a ready-made Go string for each field of the row being added, or "".
	strs []string
	// observed is when the batch was started, which every record in it is stamped with.
	observed pcommon.Timestamp
	count    int
}

func (m *mapper) newBatch() *batch {
	// Read once per batch: asking the clock for every row was over a tenth of the CPU time.
	return &batch{
		m: m, logs: plog.NewLogs(), scopes: map[string]plog.LogRecordSlice{},
		observed: pcommon.NewTimestampFromTime(m.now()),
	}
}

// add maps one row to a log record.
func (b *batch) add(rec record.Record) {
	b.addWithMaps(rec, 0)
}

// addWithMaps maps one row to a log record, leaving room in its attributes for extra more entries, and
// returns where the columns with no role go so the caller can add to them.
func (b *batch) addWithMaps(rec record.Record, extra int) pcommon.Map {
	m := b.m
	b.keyBuf = b.keyBuf[:0]
	if len(m.resource) > 0 {
		for _, f := range m.cfg.Fields.Resource {
			if v, ok := rec.Lookup(f); ok {
				b.keyBuf = appendText(b.keyBuf, v)
			}
			b.keyBuf = append(b.keyBuf, 0)
		}
	}
	records := b.records(rec)

	lr := records.AppendEmpty()
	lr.SetObservedTimestamp(b.observed)
	b.count++

	var rest pcommon.Map
	if m.cfg.Fields.Unmapped == UnmappedBody {
		rest = lr.Body().SetEmptyMap()
	} else {
		rest = lr.Attributes()
	}
	// Sized up front: growing the map one entry at a time reallocates it for every few columns.
	rest.EnsureCapacity(max(len(rec)-m.roles, 0) + extra)

	for i, f := range rec {
		if !f.Value.IsNull() {
			var str string
			if i < len(b.strs) {
				str = b.strs[i]
			}
			m.applyField(lr, rest, f, str)
		}
	}
	return rest
}

// putMap adds row i of a map column as an attribute, a map of its entries. A row with no entries gets
// none, and an entry with no value is left out.
func (b *batch) putMap(rest pcommon.Map, mc *mapColumn, i int) {
	col := mc.col
	if col.IsNull(i) {
		return
	}
	lo, hi := col.Entries(i)
	if lo == hi {
		return
	}
	entries := rest.PutEmpty(col.Name).SetEmptyMap()
	entries.EnsureCapacity(hi - lo)
	for e := lo; e < hi; e++ {
		if col.Values.IsNull(e) {
			continue
		}
		entries.PutStr(textAt(col.Keys, mc.keys, e), textAt(col.Values, mc.values, e))
	}
}

// textAt returns row e of a string column as a Go string, from the shared strings of its dictionary
// if it has one.
func textAt(col *record.Column, shared []string, e int) string {
	if shared != nil {
		return shared[col.Indexes[e]]
	}
	return string(col.Data[col.Offsets[e]:col.Offsets[e+1]])
}

// hasRole says whether a column of this name fills a role, so it cannot be added as an attribute.
func (m *mapper) hasRole(name string) bool {
	f := m.cfg.Fields
	if _, resource := m.resource[name]; resource {
		return true
	}
	return name != "" && (name == f.Timestamp || name == f.Body || name == f.Severity ||
		name == f.TraceID || name == f.SpanID)
}

// applyField puts one column's value where the configuration says it belongs.
// str, when not empty, is the text of a string value that is already a Go string.
func (m *mapper) applyField(lr plog.LogRecord, rest pcommon.Map, f record.Field, str string) {
	switch f.Name {
	case m.cfg.Fields.Timestamp:
		if ts, ok := m.timestamp(f.Value); ok {
			lr.SetTimestamp(ts)
		}
	case m.cfg.Fields.Body:
		setValue(lr.Body(), f.Value, str)
	case m.cfg.Fields.Severity:
		text := str
		if text == "" {
			text = string(appendText(nil, f.Value))
		}
		lr.SetSeverityText(text)
		lr.SetSeverityNumber(severityFor(text))
	case m.cfg.Fields.TraceID:
		if raw, ok := hexID(f.Value, len(pcommon.TraceID{})); ok {
			lr.SetTraceID(pcommon.TraceID(raw))
		}
	case m.cfg.Fields.SpanID:
		if raw, ok := hexID(f.Value, len(pcommon.SpanID{})); ok {
			lr.SetSpanID(pcommon.SpanID(raw))
		}
	default:
		if _, isResource := m.resource[f.Name]; !isResource {
			setValue(rest.PutEmpty(f.Name), f.Value, str)
		}
	}
}

// records returns the log-record slice for rec's resource, creating the resource on first use.
func (b *batch) records(rec record.Record) plog.LogRecordSlice {
	key := string(b.keyBuf)
	if s, ok := b.scopes[key]; ok {
		return s
	}

	rl := b.logs.ResourceLogs().AppendEmpty()
	attrs := rl.Resource().Attributes()
	for k, v := range b.m.cfg.ResourceAttributes {
		attrs.PutStr(k, v)
	}
	if b.m.file != "" {
		attrs.PutStr("log.file.path", b.m.file)
	}
	for _, name := range b.m.cfg.Fields.Resource {
		if v, ok := rec.Lookup(name); ok && !v.IsNull() {
			setValue(attrs.PutEmpty(name), v, "")
		}
	}

	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().SetName("streamio")
	s := sl.LogRecords()
	b.scopes[key] = s
	return s
}

// timestamp reads v as an event time, honoring the configured format.
func (m *mapper) timestamp(v record.Value) (pcommon.Timestamp, bool) {
	format := m.cfg.Fields.TimestampFormat

	switch v.Kind {
	case record.KindInt64:
		switch v.Semantic {
		case record.SemanticTimestampMillis:
			return nanos(v.I64 * millisToNanos)
		case record.SemanticTimestampMicros:
			return nanos(v.I64 * microsToNanos)
		case record.SemanticTimestampNanos:
			return nanos(v.I64)
		case record.SemanticDate:
			return nanos(v.I64 * secondsPerDay * nanosPerSecond)
		case record.SemanticNone, record.SemanticUnsigned, record.SemanticFloat32:
		}
		return fromUnix(v.I64, 0, format)
	case record.KindFloat64:
		whole := int64(v.F64)
		return fromUnix(whole, int64((v.F64-float64(whole))*float64(nanosPerSecond)), format)
	case record.KindBytes:
		return m.parseText(string(v.Str))
	case record.KindNull, record.KindBool, record.KindMap, record.KindList:
		return 0, false
	}
	return 0, false
}

// fromUnix reads a plain number as seconds, milliseconds and so on, per the format.
func fromUnix(n, fraction int64, format string) (pcommon.Timestamp, bool) {
	switch format {
	case TimestampUnixS:
		return nanos(n*nanosPerSecond + fraction)
	case TimestampUnixMS:
		return nanos(n * millisToNanos)
	case TimestampUnixUS:
		return nanos(n * microsToNanos)
	case TimestampUnixNS:
		return nanos(n)
	case TimestampAuto, TimestampRFC339:
		// Without a declared unit, guess from the size: a current date is about 1.7e9 seconds.
		const (
			secondsLimit = 1e11
			millisLimit  = 1e14
			microsLimit  = 1e17
		)
		switch abs := max(n, -n); {
		case abs < secondsLimit:
			return nanos(n*nanosPerSecond + fraction)
		case abs < millisLimit:
			return nanos(n * millisToNanos)
		case abs < microsLimit:
			return nanos(n * microsToNanos)
		default:
			return nanos(n)
		}
	default:
		return 0, false
	}
}

func nanos(n int64) (pcommon.Timestamp, bool) {
	if n < 0 {
		return 0, false
	}
	return pcommon.Timestamp(n), true
}

// parseText reads a timestamp from text: as a number when the format says so, else as a time.
func (m *mapper) parseText(s string) (pcommon.Timestamp, bool) {
	format := m.cfg.Fields.TimestampFormat
	switch format {
	case TimestampUnixS, TimestampUnixMS, TimestampUnixUS, TimestampUnixNS:
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			whole := int64(f)
			return fromUnix(whole, int64((f-float64(whole))*float64(nanosPerSecond)), format)
		}
		return 0, false
	case TimestampAuto, TimestampRFC339:
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			// CSV has no numbers, so auto reads digits as it would a number, guessing the unit.
			if f, numErr := strconv.ParseFloat(s, 64); numErr == nil && format == TimestampAuto {
				whole := int64(f)
				return fromUnix(whole, int64((f-float64(whole))*float64(nanosPerSecond)), format)
			}
			return 0, false
		}
		return nanos(t.UnixNano())
	default:
		t, err := time.Parse(format, s)
		if err != nil {
			return 0, false
		}
		return nanos(t.UnixNano())
	}
}

// hexID reads a hex string of exactly size bytes, reporting false if v is not one.
func hexID(v record.Value, size int) ([]byte, bool) {
	if v.Kind != record.KindBytes {
		return nil, false
	}
	raw, err := hex.DecodeString(string(v.Str))
	if err != nil || len(raw) != size {
		return nil, false
	}
	return raw, true
}

func appendText(dst []byte, v record.Value) []byte {
	if text, ok := v.AppendText(dst); ok {
		return text
	}
	return dst
}

// setValue copies v into dst. Dates and timestamps become their text, since OpenTelemetry values
// have no such types; unsigned numbers too large for int64 do as well.
func setValue(dst pcommon.Value, v record.Value, str string) {
	switch v.Kind {
	case record.KindBool:
		dst.SetBool(v.Bool)
	case record.KindInt64:
		setInt(dst, v)
	case record.KindFloat64:
		if v.Semantic == record.SemanticFloat32 {
			// Rendering at 32-bit precision avoids a float32 widening to 0.10000000149011612.
			if f, err := strconv.ParseFloat(string(appendText(nil, v)), 64); err == nil {
				dst.SetDouble(f)
				return
			}
		}
		dst.SetDouble(v.F64)
	case record.KindBytes:
		if str != "" {
			dst.SetStr(str)
			return
		}
		dst.SetStr(string(v.Str))
	case record.KindMap:
		m := dst.SetEmptyMap()
		// Sized up front: a map of attributes that grows one entry at a time reallocates its slice.
		m.EnsureCapacity(len(v.Map))
		for _, f := range v.Map {
			if !f.Value.IsNull() {
				setValue(m.PutEmpty(f.Name), f.Value, "")
			}
		}
	case record.KindList:
		s := dst.SetEmptySlice()
		s.EnsureCapacity(len(v.List))
		for _, e := range v.List {
			setValue(s.AppendEmpty(), e, "")
		}
	case record.KindNull:
	}
}

// setInt copies an integer value into dst, as text for the kinds OpenTelemetry has no type for.
func setInt(dst pcommon.Value, v record.Value) {
	switch v.Semantic {
	case record.SemanticNone, record.SemanticFloat32:
		dst.SetInt(v.I64)
	case record.SemanticUnsigned:
		if v.I64 >= 0 {
			dst.SetInt(v.I64)
		} else {
			dst.SetStr(strconv.FormatUint(uint64(v.I64), 10)) //nolint:gosec // The bits are an unsigned number.
		}
	case record.SemanticDate, record.SemanticTimestampMillis, record.SemanticTimestampMicros,
		record.SemanticTimestampNanos:
		dst.SetStr(string(appendText(nil, v)))
	}
}
