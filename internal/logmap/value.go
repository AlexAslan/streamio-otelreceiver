package logmap

import (
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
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
