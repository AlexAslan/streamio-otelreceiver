package streamiofilereceiver

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap/confmaptest"
)

func TestLoadConfig(t *testing.T) {
	t.Parallel()

	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	load := func(name string) *Config {
		cfg := createDefaultConfig()
		sub, subErr := cm.Sub(component.NewIDWithName(NewFactory().Type(), name).String())
		require.NoError(t, subErr)
		require.NoError(t, sub.Unmarshal(cfg))
		return cfg
	}

	t.Run("defaults fill what the file leaves out", func(t *testing.T) {
		t.Parallel()

		want := createDefaultConfig()
		want.Include = []string{"/data/*.parquet"}
		got := load("")

		assert.Equal(t, want, got)
		require.NoError(t, got.Validate())
	})

	t.Run("every setting is read", func(t *testing.T) {
		t.Parallel()

		got := load("full")

		assert.Equal(t, &Config{
			ResourceAttributes: map[string]string{"deployment.environment": "test"},
			Format:             "csv",
			Fields: FieldsConfig{
				Timestamp: "time", TimestampFormat: TimestampUnixMS, Body: "message", Severity: "level",
				TraceID: "trace", SpanID: "span", Unmapped: UnmappedAttributes, Resource: []string{"service"},
			},
			Columns:        []string{"time", "message", "level", "trace", "span", "service", "extra"},
			Include:        []string{"/data/*.csv", "/data/*.csv.gz"},
			Exclude:        []string{"/data/skip-*"},
			PollInterval:   30 * time.Second,
			Workers:        4,
			BatchSize:      500,
			ReadBufferSize: 4194304,
			MaxRowErrors:   10,
			Remote: RemoteConfig{
				Endpoint: "http://localhost:4566", Region: "eu-west-1", BlockSize: 1048576, ConcurrentObjects: 4,
				PathStyle: true, AllowInsecure: true,
			},
			Formats: FormatsConfig{
				CSV:     CSVConfig{HasHeader: false},
				Parquet: ColumnarConfig{Columnar: false},
				Arrow:   ColumnarConfig{Columnar: false},
			},
		}, got)
		require.NoError(t, got.Validate())
	})
}
