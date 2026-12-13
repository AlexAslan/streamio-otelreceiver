package streamiofilereceiver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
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

	settings := receivertest.NewNopSettings(component.MustNewType(typeStr))
	r := newReceiver(createDefaultConfig(), settings, consumertest.NewNop())
	require.True(t, r.columnar(path), "a Parquet file is columnar whatever it is called")

	r.cfg.Formats.Parquet.Columnar = false
	require.False(t, r.columnar(path))
}
