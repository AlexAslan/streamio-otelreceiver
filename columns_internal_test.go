package streamiofilereceiver

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"
)

// attributeNames returns the attribute names of every record in logs, sorted and without repeats.
func attributeNames(logs []plog.Logs) []string {
	seen := map[string]struct{}{}
	for _, l := range logs {
		for _, rl := range l.ResourceLogs().All() {
			for _, sl := range rl.ScopeLogs().All() {
				for _, lr := range sl.LogRecords().All() {
					for k := range lr.Attributes().All() {
						seen[k] = struct{}{}
					}
				}
			}
		}
	}
	names := make([]string, 0, len(seen))
	for k := range seen {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

func TestColumns_NDJSONDropsTheOthers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rows.ndjson")
	var sb strings.Builder
	for i := range 20 {
		fmt.Fprintf(&sb, `{"time":%d,"msg":"m%d","tag":"t","other":1,"more":"x"}`+"\n", 1_704_067_200_000+i, i)
	}
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))

	cfg := createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"

	assert.Equal(t, []string{"more", "other", "tag"}, attributeNames(run(t, cfg, 20)))

	cfg = createDefaultConfig()
	cfg.Include = []string{path}
	cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
	cfg.Columns = []string{"tag"}
	logs := run(t, cfg, 20)

	assert.Equal(t, []string{"tag"}, attributeNames(logs))
	lr := logs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	assert.Equal(t, "m0", lr.Body().Str(), "a column with a role is read without being listed")
	assert.NotZero(t, lr.Timestamp())
}

func TestColumns_ParquetReadsOnlyThoseColumns(t *testing.T) {
	rows := make([]mixedRow, 50)
	for i := range rows {
		rows[i] = mixedRow{Time: 1_704_067_200_000 + int64(i), Msg: fmt.Sprintf("m%d", i), Svc: "s", Tag: "t", Score: 1}
	}
	path := filepath.Join(t.TempDir(), "rows.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[mixedRow](f)
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	for _, columnar := range []bool{true, false} {
		cfg := createDefaultConfig()
		cfg.Include = []string{path}
		cfg.Fields.Timestamp, cfg.Fields.Body = "time", "msg"
		cfg.Columns = []string{"tag", "score"}
		cfg.Formats.Parquet.Columnar = columnar

		assert.Equal(t, []string{"score", "tag"}, attributeNames(run(t, cfg, len(rows))), "columnar %v", columnar)
	}
}
