package streamiofilereceiver

import (
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

// wideColumn is one column of the wide benchmark file.
type wideColumn struct {
	typ  reflect.Type
	name string
	tag  string
	idx  int
	kind byte // 't' time, 'd' dictionary string, 's' plain string, 'i' int, 'f' float, 'b' bool
}

// wideColumns is 100 columns: the four the benchmark gives a role, then 96 more of mixed types.
// Narrow keeps the roles and four of the others, which is what a pipeline that wants a few of a wide
// file's columns would read.
func wideColumns() ([]wideColumn, []wideColumn) {
	str, i64, f64, boolean := reflect.TypeFor[string](), reflect.TypeFor[int64](), reflect.TypeFor[float64](),
		reflect.TypeFor[bool]()
	all := []wideColumn{
		{typ: i64, name: "time", tag: "time,timestamp(millisecond)", kind: 't'},
		{typ: str, name: "level", tag: "level,dict", kind: 'd'},
		{typ: str, name: "msg", tag: "msg", kind: 's'},
		{typ: str, name: "service", tag: "service,dict", kind: 'd', idx: 1},
	}
	narrow := append([]wideColumn(nil), all...)

	add := func(prefix string, n int, typ reflect.Type, kind byte, dict bool) {
		for k := range n {
			name := prefix + strconv.Itoa(k)
			tag := name
			if dict {
				tag += ",dict"
			}
			c := wideColumn{typ: typ, name: name, tag: tag, idx: k, kind: kind}
			all = append(all, c)
			if k == 0 {
				narrow = append(narrow, c)
			}
		}
	}
	add("i", 36, i64, 'i', false)
	add("f", 24, f64, 'f', false)
	add("d", 24, str, 'd', true)
	add("b", 12, boolean, 'b', false)
	return all, narrow
}

// writeColumns writes benchRows rows of cols, in row groups small enough for every worker to have one.
func writeColumns(tb testing.TB, cols []wideColumn, name string) string {
	tb.Helper()

	fields := make([]reflect.StructField, len(cols))
	for i, c := range cols {
		fields[i] = reflect.StructField{
			Name: "C" + strconv.Itoa(i), Type: c.typ, Tag: reflect.StructTag(`parquet:"` + c.tag + `"`),
		}
	}
	rowType := reflect.StructOf(fields)

	words := make([]string, 64)
	for i := range words {
		words[i] = "value-" + strconv.Itoa(i)
	}

	path := filepath.Join(tb.TempDir(), name)
	f, err := os.Create(path)
	require.NoError(tb, err)
	w := parquetgo.NewWriter(f, parquetgo.SchemaOf(reflect.New(rowType).Interface()),
		parquetgo.MaxRowsPerRowGroup(12_500))

	row := reflect.New(rowType).Elem()
	for i := range benchRows {
		for ci, c := range cols {
			fv := row.Field(ci)
			switch c.kind {
			case 't':
				fv.SetInt(1_704_067_200_000 + int64(i))
			case 'd':
				fv.SetString(words[(i+c.idx*7)%(8+c.idx%24)])
			case 's':
				fv.SetString("request " + strconv.Itoa(i) + " handled")
			case 'i':
				fv.SetInt(int64(i%1000) + int64(c.idx))
			case 'f':
				fv.SetFloat(float64(i%1000)/7 + float64(c.idx))
			case 'b':
				fv.SetBool((i+c.idx)%9 != 0)
			}
		}
		require.NoError(tb, w.Write(row.Interface()))
	}
	require.NoError(tb, w.Close())
	require.NoError(tb, f.Close())
	return path
}

func benchWide(b *testing.B, narrow bool) {
	b.Helper()
	all, few := wideColumns()
	cols, name := all, "wide.parquet"
	if narrow {
		cols, name = few, "narrow.parquet"
	}
	path := writeColumns(b, cols, name)
	info, err := os.Stat(path)
	require.NoError(b, err)
	b.Logf("%d columns, %.1f MB on disk", len(cols), float64(info.Size())/(1<<20))

	benchReceiver(b, path, nil)
	b.ReportMetric(float64(info.Size())/(1<<20), "file-MB")
	b.ReportMetric(float64(len(cols)), "columns")
}

// BenchmarkReceiver_WideAllColumns reads a 100-column file whole.
func BenchmarkReceiver_WideAllColumns(b *testing.B) { benchWide(b, false) }

// BenchmarkReceiver_WideEightColumns reads a file holding only 8 of those columns, which is as
// fast as skipping the other 92 could be.
func BenchmarkReceiver_WideEightColumns(b *testing.B) { benchWide(b, true) }

// BenchmarkReceiver_WideProjected reads the 100-column file with columns naming only the 8 the narrow
// file holds, so the other 92 are never read.
func BenchmarkReceiver_WideProjected(b *testing.B) {
	all, few := wideColumns()
	path := writeColumns(b, all, "wide.parquet")
	names := make([]string, len(few))
	for i, c := range few {
		names[i] = c.name
	}
	benchReceiver(b, path, func(c *Config) { c.Columns = names })
}
