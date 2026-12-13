package streamiofilereceiver

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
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

var (
	errNoInclude     = errors.New("include must name at least one file or glob")
	errBadFormat     = errors.New("format must be one of auto, ndjson, parquet, arrow, csv or tsv")
	errBadUnmapped   = errors.New("unmapped must be attributes or body")
	errNegative      = errors.New("must not be negative")
	errBodyAndRole   = errors.New("a column can fill only one role")
	errEmptyResource = errors.New("resource_fields must not contain an empty name")
)

// Config configures the receiver: which files to read and how a row becomes a log record.
type Config struct {
	// ResourceAttributes are added to every resource as given.
	ResourceAttributes map[string]string `mapstructure:"resource_attributes"`
	// Format is auto (the default, detected from the file's contents), ndjson, parquet, arrow, csv
	// or tsv.
	Format string `mapstructure:"format"`
	// TimestampField names the column that holds the event time.
	TimestampField string `mapstructure:"timestamp_field"`
	// TimestampFormat says how to read TimestampField: auto (the default), rfc3339, unix_s,
	// unix_ms, unix_us, unix_ns, or a Go time layout.
	TimestampFormat string `mapstructure:"timestamp_format"`
	// BodyField names the column that becomes the log body.
	BodyField string `mapstructure:"body_field"`
	// SeverityField names the column holding a severity such as "info" or "ERROR".
	SeverityField string `mapstructure:"severity_field"`
	// TraceIDField and SpanIDField name columns holding hex-encoded ids.
	TraceIDField string `mapstructure:"trace_id_field"`
	SpanIDField  string `mapstructure:"span_id_field"`
	// Unmapped says where the columns with no role go: attributes (the default) or body, as a map.
	Unmapped string `mapstructure:"unmapped"`
	// Include lists the files to read, as paths or globs.
	Include []string `mapstructure:"include"`
	// Exclude lists globs of files to leave out of Include's matches.
	Exclude []string `mapstructure:"exclude"`
	// ResourceFields are columns whose values go on the resource, so rows that differ in them are
	// delivered under different resources.
	ResourceFields []string `mapstructure:"resource_fields"`
	// PollInterval, when above zero, rescans Include on that interval and reads files it has not
	// read yet. At zero the receiver reads what matches once, at startup.
	PollInterval time.Duration `mapstructure:"poll_interval"`
	// Workers is how many decode workers run per file; zero means one per CPU.
	Workers int `mapstructure:"workers"`
	// BatchSize is how many rows go into each batch of logs passed down the pipeline.
	BatchSize int `mapstructure:"batch_size"`
	// MaxRowErrors is how many unreadable rows to skip per file before giving up on it.
	MaxRowErrors int `mapstructure:"max_row_errors"`
	// Columnar reads Parquet files column by column when it can, which is faster. It defaults to true.
	Columnar bool `mapstructure:"columnar"`
	// CSVHasHeader says the first row of a CSV or TSV file names the columns. It defaults to true.
	CSVHasHeader bool `mapstructure:"csv_has_header"`
}

// defaultBatchSize is how many rows go into each batch of logs unless configured otherwise.
const defaultBatchSize = 250

func createDefaultConfig() *Config {
	return &Config{
		Format:          "auto",
		TimestampFormat: TimestampAuto,
		Unmapped:        UnmappedAttributes,
		BatchSize:       defaultBatchSize,
		Columnar:        true,
		CSVHasHeader:    true,
	}
}

// Validate checks the configuration without touching any file.
func (c *Config) Validate() error {
	if len(c.Include) == 0 {
		return errNoInclude
	}
	if !slices.Contains([]string{"auto", "ndjson", "parquet", "arrow", "csv", "tsv"}, c.Format) {
		return errBadFormat
	}
	if c.Unmapped != UnmappedAttributes && c.Unmapped != UnmappedBody {
		return errBadUnmapped
	}
	counts := map[string]int{"workers": c.Workers, "batch_size": c.BatchSize, "max_row_errors": c.MaxRowErrors}
	for name, v := range counts {
		if v < 0 {
			return fmt.Errorf("%s %w", name, errNegative)
		}
	}
	if c.PollInterval < 0 {
		return fmt.Errorf("poll_interval %w", errNegative)
	}

	roles := map[string]struct{}{}
	for _, name := range []string{c.TimestampField, c.BodyField, c.SeverityField, c.TraceIDField, c.SpanIDField} {
		if name == "" {
			continue
		}
		if _, dup := roles[name]; dup {
			return fmt.Errorf("%w: %q", errBodyAndRole, name)
		}
		roles[name] = struct{}{}
	}
	for _, name := range c.ResourceFields {
		if strings.TrimSpace(name) == "" {
			return errEmptyResource
		}
		if _, dup := roles[name]; dup {
			return fmt.Errorf("%w: %q", errBodyAndRole, name)
		}
	}
	return nil
}
