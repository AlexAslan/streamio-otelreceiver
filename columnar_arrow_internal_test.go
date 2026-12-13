package streamiofilereceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
)

// writeArrowAttrFile writes rows with a resource map and an attribute map that is null for some rows,
// empty for some, and has null values, across several record batches.
func writeArrowAttrFile(t *testing.T, n, perBatch int) string {
	t.Helper()
	mapType := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Millisecond}},
		{Name: "level", Type: arrow.BinaryTypes.String},
		{Name: "msg", Type: arrow.BinaryTypes.String},
		{Name: "res", Type: mapType},
		{Name: "attrs", Type: mapType, Nullable: true},
	}, nil)

	path := filepath.Join(t.TempDir(), "attrs.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	flush := func() {
		rec := b.NewRecordBatch()
		defer rec.Release()
		require.NoError(t, w.Write(rec))
	}
	for i := range n {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(1_704_067_200_000 + int64(i)))
		b.Field(1).(*array.StringBuilder).Append([]string{"info", "warn", "error"}[i%3])
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("m%d", i))

		res := b.Field(3).(*array.MapBuilder)
		res.Append(true)
		res.KeyBuilder().(*array.StringBuilder).Append("service.name")
		res.ItemBuilder().(*array.StringBuilder).Append(fmt.Sprintf("s%d", i%3))

		attrs := b.Field(4).(*array.MapBuilder)
		if i%5 == 0 {
			attrs.AppendNull()
		} else {
			attrs.Append(true)
			for k := range i % 6 {
				attrs.KeyBuilder().(*array.StringBuilder).Append(fmt.Sprintf("k%d", k))
				if (i+k)%4 == 0 {
					attrs.ItemBuilder().(*array.StringBuilder).AppendNull()
				} else {
					attrs.ItemBuilder().(*array.StringBuilder).Append(fmt.Sprintf("v%d", (i+k)%13))
				}
			}
		}
		if (i+1)%perBatch == 0 {
			flush()
		}
	}
	if n%perBatch != 0 {
		flush()
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestColumnarArrowMapsMatchRecordPath checks Arrow map columns, read as columns, give the log records
// the record path gives.
func TestColumnarArrowMapsMatchRecordPath(t *testing.T) {
	const rows = 1700
	path := writeArrowAttrFile(t, rows, 500)

	// The column path takes the file, which is what makes the comparison mean something.
	err := streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return columnDiscard{}, nil
	})
	require.NoError(t, err)

	for name, tune := range map[string]func(*Config){
		"attributes":        func(*Config) {},
		"body":              func(c *Config) { c.Fields.Unmapped, c.Fields.Body = UnmappedBody, "" },
		"map as a resource": func(c *Config) { c.Fields.Resource = []string{"res"} },
		"batch of three":    func(c *Config) { c.BatchSize = 3 },
	} {
		t.Run(name, func(t *testing.T) {
			read := func(columnar bool) []string {
				cfg := createDefaultConfig()
				cfg.Include = []string{path}
				cfg.Fields.Timestamp, cfg.Fields.Severity, cfg.Fields.Body = "time", "level", "msg"
				tune(cfg)
				cfg.Formats.Arrow.Columnar = columnar
				sink := new(consumertest.LogsSink)
				r := newTestReceiver(t, cfg, sink)
				require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
				require.Eventually(t, func() bool { return sink.LogRecordCount() == rows }, 10*time.Second, 5*time.Millisecond)
				require.NoError(t, r.Shutdown(context.Background()))
				return flatten(sink)
			}

			want, got := read(false), read(true)
			require.Len(t, got, len(want))
			for i := range want {
				if want[i] != got[i] {
					t.Fatalf("row %d differs:\nrecord:   %s\ncolumnar: %s", i, want[i], got[i])
				}
			}
		})
	}
}

// writeArrowNestedAttrFile writes rows with a list of strings, a struct holding a list, and a list of
// structs, each null for some rows, across several record batches.
func writeArrowNestedAttrFile(t *testing.T, n, perBatch int) string {
	t.Helper()
	info := arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "labels", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	)
	pair := arrow.StructOf(
		arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Millisecond}},
		{Name: "level", Type: arrow.BinaryTypes.String},
		{Name: "msg", Type: arrow.BinaryTypes.String},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		{Name: "info", Type: info, Nullable: true},
		{Name: "pairs", Type: arrow.ListOf(pair), Nullable: true},
	}, nil)

	path := filepath.Join(t.TempDir(), "nested.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	flush := func() {
		rec := b.NewRecordBatch()
		defer rec.Release()
		require.NoError(t, w.Write(rec))
	}
	for i := range n {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(1_704_067_200_000 + int64(i)))
		b.Field(1).(*array.StringBuilder).Append([]string{"info", "warn", "error"}[i%3])
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("m%d", i))
		appendTags(b.Field(3).(*array.ListBuilder), i)
		appendInfo(b.Field(4).(*array.StructBuilder), i)
		appendPairs(b.Field(5).(*array.ListBuilder), i)
		if (i+1)%perBatch == 0 {
			flush()
		}
	}
	if n%perBatch != 0 {
		flush()
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// appendTags appends row i of a list of strings: null, empty, or a few strings.
func appendTags(lb *array.ListBuilder, i int) {
	switch {
	case i%5 == 0:
		lb.AppendNull()
	case i%7 == 0:
		lb.Append(true)
	default:
		lb.Append(true)
		for k := range i % 4 {
			lb.ValueBuilder().(*array.StringBuilder).Append(fmt.Sprintf("t%d", (i+k)%9))
		}
	}
}

func appendInfo(sb *array.StructBuilder, i int) {
	if i%6 == 0 {
		sb.AppendNull()
		return
	}
	sb.Append(true)
	sb.FieldBuilder(0).(*array.Int64Builder).Append(int64(i))
	if i%3 == 0 {
		sb.FieldBuilder(1).(*array.StringBuilder).AppendNull()
	} else {
		sb.FieldBuilder(1).(*array.StringBuilder).Append(fmt.Sprintf("n%d", i))
	}
	appendTags(sb.FieldBuilder(2).(*array.ListBuilder), i+1)
}

func appendPairs(pairs *array.ListBuilder, i int) {
	if i%9 == 0 {
		pairs.AppendNull()
		return
	}
	pairs.Append(true)
	pb := pairs.ValueBuilder().(*array.StructBuilder)
	for k := range i % 3 {
		pb.Append(true)
		pb.FieldBuilder(0).(*array.StringBuilder).Append(fmt.Sprintf("k%d", k))
		if (i+k)%4 == 0 {
			pb.FieldBuilder(1).(*array.Int64Builder).AppendNull()
		} else {
			pb.FieldBuilder(1).(*array.Int64Builder).Append(int64(i + k))
		}
	}
}

// TestColumnarArrowNestedMatchRecordPath checks lists and structs, read as columns, give the log records the
// record path gives, whether they become attributes or fill a role.
func TestColumnarArrowNestedMatchRecordPath(t *testing.T) {
	const rows = 1700
	path := writeArrowNestedAttrFile(t, rows, 500)

	// The column path takes the file, which is what makes the comparison mean something.
	err := streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return columnDiscard{}, nil
	})
	require.NoError(t, err)

	for name, tune := range map[string]func(*Config){
		"attributes":         func(c *Config) { c.Fields.Body = "msg" },
		"list as the body":   func(c *Config) { c.Fields.Body = "tags" },
		"struct as the body": func(c *Config) { c.Fields.Body = "info" },
		"as a resource":      func(c *Config) { c.Fields.Body = "msg"; c.Fields.Resource = []string{"info"} },
		"unmapped in body":   func(c *Config) { c.Fields.Unmapped = UnmappedBody },
		"batch of three":     func(c *Config) { c.Fields.Body = "msg"; c.BatchSize = 3 },
		"only some columns":  func(c *Config) { c.Fields.Body = "msg"; c.Columns = []string{"info", "pairs"} },
	} {
		t.Run(name, func(t *testing.T) {
			read := func(columnar bool) []string {
				cfg := createDefaultConfig()
				cfg.Include = []string{path}
				cfg.Fields.Timestamp, cfg.Fields.Severity = "time", "level"
				tune(cfg)
				cfg.Formats.Arrow.Columnar = columnar
				sink := new(consumertest.LogsSink)
				r := newTestReceiver(t, cfg, sink)
				require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
				require.Eventually(t, func() bool { return sink.LogRecordCount() == rows }, 10*time.Second, 5*time.Millisecond)
				require.NoError(t, r.Shutdown(context.Background()))
				return flatten(sink)
			}

			want, got := read(false), read(true)
			require.Len(t, got, len(want))
			for i := range want {
				if want[i] != got[i] {
					t.Fatalf("row %d differs:\nrecord:   %s\ncolumnar: %s", i, want[i], got[i])
				}
			}
		})
	}
}
