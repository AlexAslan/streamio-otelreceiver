package streamiofilereceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/record"
	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
)

//nolint:govet // The field order is the file's column order.
type mixedRow struct {
	Opt   *string  `parquet:"opt,optional"`
	OptN  *int64   `parquet:"optn,optional"`
	Time  int64    `parquet:"time,timestamp(millisecond)"`
	Msg   string   `parquet:"msg"`
	Svc   string   `parquet:"svc,dict"`
	Tag   string   `parquet:"tag,dict"`
	F32   float32  `parquet:"f32"`
	U32   uint32   `parquet:"u32"`
	I32   int32    `parquet:"i32"`
	Day   int32    `parquet:"day,date"`
	Score float64  `parquet:"score"`
	OK    bool     `parquet:"ok"`
	_     struct{} `parquet:"-"`
}

func flatten(sink *consumertest.LogsSink) []string {
	var out []string
	for _, l := range sink.AllLogs() {
		for i := range l.ResourceLogs().Len() {
			rl := l.ResourceLogs().At(i)
			res := fmt.Sprint(rl.Resource().Attributes().AsRaw())
			for j := range rl.ScopeLogs().Len() {
				recs := rl.ScopeLogs().At(j).LogRecords()
				for k := range recs.Len() {
					r := recs.At(k)
					out = append(out, fmt.Sprint(res, r.Timestamp(), r.SeverityText(), r.Body().AsRaw(), r.Attributes().AsRaw()))
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

func TestColumnarMatchesRecordPath(t *testing.T) {
	rows := make([]mixedRow, 0, 2500)
	for i := range 2500 {
		r := mixedRow{
			Time: 1_704_067_200_000 + int64(i), Msg: fmt.Sprintf("m%d", i),
			Svc: fmt.Sprintf("s%d", i%3), Tag: fmt.Sprintf("t%d", i%5),
			F32: float32(i) / 10, U32: uint32(i) * 1_000_000, I32: int32(-i), Day: int32(19000 + i%30),
			Score: float64(i) / 3, OK: i%2 == 0,
		}
		if i%3 != 0 {
			s := fmt.Sprintf("opt%d", i)
			r.Opt = &s
		}
		if i%4 == 0 {
			n := int64(i)
			r.OptN = &n
		}
		rows = append(rows, r)
	}
	path := filepath.Join(t.TempDir(), "mixed.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[mixedRow](f, parquetgo.MaxRowsPerRowGroup(700))
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	read := func(columnar bool) []string {
		cfg := createDefaultConfig()
		cfg.Include = []string{path}
		cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
		cfg.Fields.Resource = []string{"svc"}
		cfg.Formats.Parquet.Columnar = columnar
		sink := new(consumertest.LogsSink)
		r := newTestReceiver(t, cfg, sink)
		require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
		require.Eventually(t, func() bool { return sink.LogRecordCount() == len(rows) }, 10*time.Second, 5*time.Millisecond)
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
}

func TestColumnarFollowsTheContentsNotTheName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "export.dat")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[mixedRow](f)
	_, err = w.Write([]mixedRow{{Msg: "a", Svc: "s", Tag: "t"}})
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	settings := receivertest.NewNopSettings(metadata.Type)
	r, err := newReceiver(createDefaultConfig(), settings, consumertest.NewNop())
	require.NoError(t, err)
	src, release, err := r.open(t.Context(), location{id: path, display: path})
	require.NoError(t, err)
	t.Cleanup(release)
	require.True(t, r.columnar(src), "a Parquet file is columnar whatever it is called")

	r.cfg.Formats.Parquet.Columnar = false
	require.False(t, r.columnar(src))
}

//nolint:govet // The field order is the file's column order.
type attrRow struct {
	Time  int64             `parquet:"time,timestamp(millisecond)"`
	Level string            `parquet:"level,dict"`
	Msg   string            `parquet:"msg"`
	Res   map[string]string `parquet:"res"`
	Attrs map[string]string `parquet:"attrs"`
	Opt   map[string]string `parquet:"opt,optional"`
	_     struct{}          `parquet:"-"`
}

func writeAttrFile(t *testing.T, n int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "attrs.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[attrRow](f, parquetgo.MaxRowsPerRowGroup(700), parquetgo.PageBufferSize(512))
	for i := range n {
		r := attrRow{
			Time: 1_704_067_200_000 + int64(i), Level: []string{"info", "warn", "error"}[i%3],
			Msg: fmt.Sprintf("m%d", i), Res: map[string]string{"service.name": fmt.Sprintf("s%d", i%3)},
		}
		if i%5 != 0 {
			r.Attrs = map[string]string{}
			for k := range i % 6 {
				r.Attrs[fmt.Sprintf("k%d", k)] = fmt.Sprintf("v%d", (i+k)%13)
			}
		}
		if i%4 == 1 {
			r.Opt = map[string]string{"a": "b"}
		}
		_, err = w.Write([]attrRow{r})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestColumnarMapsMatchRecordPath checks map columns, read as columns, give the log records the record
// path gives, whether the maps become attributes, a body, or fill a role.
func TestColumnarMapsMatchRecordPath(t *testing.T) {
	const rows = 2500
	path := writeAttrFile(t, rows)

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
				cfg.Formats.Parquet.Columnar = columnar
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

type columnDiscard struct{}

func (columnDiscard) ConsumeBatch(record.Batch) error { return nil }
