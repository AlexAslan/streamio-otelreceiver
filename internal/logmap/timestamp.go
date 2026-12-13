package logmap

import (
	"strconv"
	"time"

	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

const (
	nanosPerSecond = int64(time.Second)
	millisToNanos  = int64(time.Millisecond)
	microsToNanos  = int64(time.Microsecond)
	secondsPerDay  = int64(24 * 60 * 60)
)

// timestamp reads v as an event time, honoring the configured format.
func (m *Mapper) timestamp(v record.Value) (pcommon.Timestamp, bool) {
	format := m.fields.TimestampFormat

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
func (m *Mapper) parseText(s string) (pcommon.Timestamp, bool) {
	format := m.fields.TimestampFormat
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
