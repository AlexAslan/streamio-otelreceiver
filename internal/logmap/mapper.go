// Package logmap turns rows read by streamio into OpenTelemetry log records.
package logmap

import (
	"strings"
	"time"

	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// Where the columns that are not given a role end up on the log record.
const (
	UnmappedAttributes = "attributes"
	UnmappedBody       = "body"
)

// Timestamp formats besides a Go time layout, which any other value is taken to be.
const (
	TimestampAuto   = "auto"
	TimestampRFC339 = "rfc3339"
	TimestampUnixS  = "unix_s"
	TimestampUnixMS = "unix_ms"
	TimestampUnixUS = "unix_us"
	TimestampUnixNS = "unix_ns"
)

// Fields says which columns fill which part of a log record.
type Fields struct {
	Timestamp       string
	TimestampFormat string
	Body            string
	Severity        string
	TraceID         string
	SpanID          string
	Unmapped        string
	Resource        []string
}

// Options is what a Mapper needs to know about the configuration.
type Options struct {
	// ResourceAttributes are added to every resource as given.
	ResourceAttributes map[string]string
	// Columns, when set, lists the only columns that become attributes, plus those with a role.
	Columns []string
	Fields  Fields
}

// Mapper turns rows into log records following its Options.
type Mapper struct {
	attrs    map[string]string
	resource map[string]struct{}
	columns  []string
	now      func() time.Time
	file     string
	fields   Fields
	// roles is how many columns go somewhere other than the attributes, so a row's attribute map
	// can be sized without them.
	roles int
}

// NewMapper returns a Mapper for the rows of file, which may be empty.
func NewMapper(opts Options, file string) *Mapper {
	f := opts.Fields
	m := &Mapper{
		attrs: opts.ResourceAttributes, columns: opts.Columns, fields: f, file: file, now: time.Now,
		resource: make(map[string]struct{}, len(f.Resource)),
	}
	for _, name := range f.Resource {
		m.resource[name] = struct{}{}
	}
	for _, name := range []string{f.Timestamp, f.Body, f.Severity, f.TraceID, f.SpanID} {
		if name != "" {
			m.roles++
		}
	}
	m.roles += len(m.resource)
	return m
}

// selected says whether a column may become an attribute: any when Columns is not set, else those it
// names, or whose entries it names ("attributes.region" selects "attributes").
func (m *Mapper) selected(name string) bool {
	if len(m.columns) == 0 {
		return true
	}
	for _, c := range m.columns {
		if c == name || strings.HasPrefix(c, name+".") || strings.HasPrefix(name, c+".") {
			return true
		}
	}
	return false
}

// HasRole says whether a column of this name fills a role, so it cannot be added as an attribute.
func (m *Mapper) HasRole(name string) bool {
	f := m.fields
	if _, resource := m.resource[name]; resource {
		return true
	}
	return name != "" && (name == f.Timestamp || name == f.Body || name == f.Severity ||
		name == f.TraceID || name == f.SpanID)
}

// applyField puts one column's value where the configuration says it belongs.
// str, when not empty, is the text of a string value that is already a Go string.
func (m *Mapper) applyField(lr plog.LogRecord, rest pcommon.Map, f record.Field, str string) {
	switch f.Name {
	case m.fields.Timestamp:
		if ts, ok := m.timestamp(f.Value); ok {
			lr.SetTimestamp(ts)
		}
	case m.fields.Body:
		setValue(lr.Body(), f.Value, str)
	case m.fields.Severity:
		text := str
		if text == "" {
			text = string(appendText(nil, f.Value))
		}
		lr.SetSeverityText(text)
		lr.SetSeverityNumber(severityFor(text))
	case m.fields.TraceID:
		if raw, ok := hexID(f.Value, len(pcommon.TraceID{})); ok {
			lr.SetTraceID(pcommon.TraceID(raw))
		}
	case m.fields.SpanID:
		if raw, ok := hexID(f.Value, len(pcommon.SpanID{})); ok {
			lr.SetSpanID(pcommon.SpanID(raw))
		}
	default:
		if _, isResource := m.resource[f.Name]; !isResource && m.selected(f.Name) {
			setValue(rest.PutEmpty(f.Name), f.Value, str)
		}
	}
}
