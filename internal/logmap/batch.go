package logmap

import (
	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// Batch builds one plog.Logs out of rows, grouping them under a resource per distinct set of
// resource-field values.
type Batch struct {
	m      *Mapper
	scopes map[string]plog.LogRecordSlice
	logs   plog.Logs
	keyBuf []byte
	// strs, when set, holds a ready-made Go string for each field of the row being added, or "".
	strs []string
	// observed is when the batch was started, which every record in it is stamped with.
	observed pcommon.Timestamp
	count    int
}

func (m *Mapper) NewBatch() *Batch {
	// Read once per batch: asking the clock for every row was over a tenth of the CPU time.
	return &Batch{
		m: m, logs: plog.NewLogs(), scopes: map[string]plog.LogRecordSlice{},
		observed: pcommon.NewTimestampFromTime(m.now()),
	}
}

// Add maps one row to a log record.
func (b *Batch) Add(rec record.Record) {
	b.addWithMaps(rec, 0)
}

// addWithMaps maps one row to a log record, leaving room in its attributes for extra more entries, and
// returns where the columns with no role go so the caller can add to them.
func (b *Batch) addWithMaps(rec record.Record, extra int) pcommon.Map {
	m := b.m
	b.keyBuf = b.keyBuf[:0]
	if len(m.resource) > 0 {
		for _, f := range m.fields.Resource {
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
	if m.fields.Unmapped == UnmappedBody {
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
func (b *Batch) putMap(rest pcommon.Map, mc *mapColumn, i int) {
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
		entries.PutStr(mc.keys.at(col.Keys, e), mc.values.at(col.Values, e))
	}
}

// records returns the log-record slice for rec's resource, creating the resource on first use.
func (b *Batch) records(rec record.Record) plog.LogRecordSlice {
	key := string(b.keyBuf)
	if s, ok := b.scopes[key]; ok {
		return s
	}

	rl := b.logs.ResourceLogs().AppendEmpty()
	attrs := rl.Resource().Attributes()
	for k, v := range b.m.attrs {
		attrs.PutStr(k, v)
	}
	if b.m.file != "" {
		attrs.PutStr("log.file.path", b.m.file)
	}
	for _, name := range b.m.fields.Resource {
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
