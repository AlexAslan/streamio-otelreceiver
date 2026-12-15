package streamiofilereceiver

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/AlexAslan/streamio/objectio"
	"go.opentelemetry.io/collector/config/configopaque"

	"github.com/AlexAslan/streamio-otelreceiver/internal/logmap"
)

// Where the columns that are not given a role end up on the log record.
const (
	UnmappedAttributes = logmap.UnmappedAttributes
	UnmappedBody       = logmap.UnmappedBody
)

// Timestamp formats besides a Go time layout, which any other value is taken to be.
const (
	TimestampAuto   = logmap.TimestampAuto
	TimestampRFC339 = logmap.TimestampRFC339
	TimestampUnixS  = logmap.TimestampUnixS
	TimestampUnixMS = logmap.TimestampUnixMS
	TimestampUnixUS = logmap.TimestampUnixUS
	TimestampUnixNS = logmap.TimestampUnixNS
)

var (
	errNoInclude           = errors.New("include must name at least one file or glob")
	errBadFormat           = errors.New("format must be one of auto, ndjson, parquet, arrow, csv or tsv")
	errBadUnmapped         = errors.New("unmapped must be attributes or body")
	errNegative            = errors.New("must not be negative")
	errBodyAndRole         = errors.New("a column can fill only one role")
	errBodyUnmapped        = errors.New("fields.body cannot be set when fields.unmapped is body, which fills the body")
	errEmptyColumn         = errors.New("columns must not contain an empty name")
	errEmptyResource       = errors.New("fields.resource must not contain an empty name")
	errBadScheme           = errors.New("include supports s3://, gs://, azblob:// and https:// URLs, and plain paths")
	errHeadersWithoutHTTPS = errors.New("remote.headers needs an https:// include")
	errHTTPSGlob           = errors.New("an https:// include names one object and cannot contain * or [")
	errBadObjectURL        = errors.New("an object include must be scheme://bucket/key (azblob://account/container/key)")
	errBadEndpoint         = errors.New("remote.endpoint must be an http(s) URL without user info, query or fragment")
)

// Config configures the receiver: which files to read and how a row becomes a log record.
type Config struct {
	// ResourceAttributes are added to every resource as given.
	ResourceAttributes map[string]string `mapstructure:"resource_attributes"`
	// Format is auto (the default, detected from the file's contents), ndjson, parquet, arrow, csv
	// or tsv.
	Format string `mapstructure:"format"`
	// Fields says which columns fill which part of a log record.
	Fields FieldsConfig `mapstructure:"fields"`
	// Exclude lists globs of files to leave out of Include's matches.
	Exclude []string `mapstructure:"exclude"`
	// Columns, when set, lists the only columns to read. Parquet and Arrow never read the others, which
	// is faster; other formats read everything and drop the rest. The columns named in Fields are
	// always read. A name also selects a map column's entries ("attributes.region" selects "attributes").
	Columns []string `mapstructure:"columns"`
	// Include lists the files to read, as paths or globs.
	Include []string `mapstructure:"include"`
	// Remote holds the settings for include entries that name objects (s3://, gs://, azblob://, https://).
	Remote RemoteConfig `mapstructure:"remote"`
	// PollInterval, when above zero, rescans Include on that interval and reads files it has not
	// read yet. At zero the receiver reads what matches once, at startup.
	PollInterval time.Duration `mapstructure:"poll_interval"`
	// Workers is how many decode workers run per file; zero means one per CPU.
	Workers int `mapstructure:"workers"`
	// ReadBufferSize is the read buffer, in bytes, each worker holds for an NDJSON, CSV or TSV file; zero
	// means 32 MiB. A smaller one lowers memory and read speed together.
	ReadBufferSize int `mapstructure:"read_buffer_size"`
	// BatchSize is how many rows go into each batch of logs passed down the pipeline.
	BatchSize int `mapstructure:"batch_size"`
	// MaxRowErrors is how many unreadable rows to skip per file before giving up on it.
	MaxRowErrors int `mapstructure:"max_row_errors"`
	// Formats holds the settings that only apply to one file format.
	Formats FormatsConfig `mapstructure:"formats"`
}

// RemoteConfig holds the settings for reading objects. Credentials are never configured here: they come
// from each cloud's default chain, or from a presigned URL.
type RemoteConfig struct {
	// Headers are sent with every request to an https:// include, for a server that wants an API key or token. They
	// are not sent to another host after a redirect, and are shown as [REDACTED] in the collector's config output.
	Headers map[string]configopaque.String `mapstructure:"headers"`
	// Endpoint sends requests to an S3-compatible service, or to a GCS or Azure emulator, instead of the cloud.
	Endpoint string `mapstructure:"endpoint"`
	// Region overrides the S3 region from the environment.
	Region string `mapstructure:"region"`
	// BlockSize is the size in bytes of each request; zero means 4 MiB.
	BlockSize int `mapstructure:"block_size"`
	// ConcurrentObjects is how many objects are read at the same time; zero or one reads them one after another.
	// Each object still uses its own decode workers, so memory grows with it.
	ConcurrentObjects int `mapstructure:"concurrent_objects"`
	// PathStyle addresses S3 buckets as host/bucket/key, which most S3-compatible services need.
	PathStyle bool `mapstructure:"path_style"`
	// AllowInsecure allows a plain http:// endpoint, which is refused by default.
	AllowInsecure bool `mapstructure:"allow_insecure"`
	// Anonymous reads s3://, gs:// and azblob:// objects without credentials, for public buckets.
	Anonymous bool `mapstructure:"anonymous"`
}

// FieldsConfig maps columns to the parts of a log record.
type FieldsConfig struct {
	// Timestamp names the column that holds the event time.
	Timestamp string `mapstructure:"timestamp"`
	// TimestampFormat says how to read Timestamp: auto (the default), rfc3339, unix_s, unix_ms,
	// unix_us, unix_ns, or a Go time layout.
	TimestampFormat string `mapstructure:"timestamp_format"`
	// Body names the column that becomes the log body.
	Body string `mapstructure:"body"`
	// Severity names the column holding a severity such as "info" or "ERROR".
	Severity string `mapstructure:"severity"`
	// TraceID and SpanID name columns holding hex-encoded ids.
	TraceID string `mapstructure:"trace_id"`
	SpanID  string `mapstructure:"span_id"`
	// Unmapped says where the columns with no role go: attributes (the default) or body, as a map.
	Unmapped string `mapstructure:"unmapped"`
	// Resource lists columns whose values go on the resource, so rows that differ in them are
	// delivered under different resources.
	Resource []string `mapstructure:"resource"`
}

// FormatsConfig holds the per-format settings.
type FormatsConfig struct {
	CSV     CSVConfig      `mapstructure:"csv"`
	Parquet ColumnarConfig `mapstructure:"parquet"`
	Arrow   ColumnarConfig `mapstructure:"arrow"`
}

// CSVConfig holds the settings for CSV and TSV files.
type CSVConfig struct {
	// HasHeader says the first row names the columns. It defaults to true.
	HasHeader bool `mapstructure:"has_header"`
}

// ColumnarConfig holds the settings for a format that can be read column by column.
type ColumnarConfig struct {
	// Columnar reads the format column by column when it can, which is faster. It defaults to true.
	Columnar bool `mapstructure:"columnar"`
}

// defaultBatchSize is how many rows go into each batch of logs unless configured otherwise.
const defaultBatchSize = 250

func createDefaultConfig() *Config {
	return &Config{
		Format:    "auto",
		Fields:    FieldsConfig{TimestampFormat: TimestampAuto, Unmapped: UnmappedAttributes},
		BatchSize: defaultBatchSize,
		Formats: FormatsConfig{
			CSV:     CSVConfig{HasHeader: true},
			Parquet: ColumnarConfig{Columnar: true},
			Arrow:   ColumnarConfig{Columnar: true},
		},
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
	if c.Fields.Unmapped != UnmappedAttributes && c.Fields.Unmapped != UnmappedBody {
		return errBadUnmapped
	}
	if c.Fields.Unmapped == UnmappedBody && c.Fields.Body != "" {
		return errBodyUnmapped
	}
	if hasBlank(c.Columns) {
		return errEmptyColumn
	}
	if err := c.validateCounts(); err != nil {
		return err
	}
	if err := c.validateRemote(); err != nil {
		return err
	}
	if err := c.validateHeaders(); err != nil {
		return err
	}

	roles := map[string]struct{}{}
	f := c.Fields
	for _, name := range []string{f.Timestamp, f.Body, f.Severity, f.TraceID, f.SpanID} {
		if name == "" {
			continue
		}
		if _, dup := roles[name]; dup {
			return fmt.Errorf("%w: %q", errBodyAndRole, name)
		}
		roles[name] = struct{}{}
	}
	for _, name := range c.Fields.Resource {
		if strings.TrimSpace(name) == "" {
			return errEmptyResource
		}
		if _, dup := roles[name]; dup {
			return fmt.Errorf("%w: %q", errBodyAndRole, name)
		}
	}
	return nil
}

// validateRemote checks the include entries that name objects and the remote settings.
func (c *Config) validateRemote() error {
	for _, pattern := range c.Include {
		scheme := schemeOf(pattern)
		if scheme == "" {
			continue
		}
		if !isRemoteScheme(scheme) {
			return fmt.Errorf("%w: got %q", errBadScheme, scheme)
		}
		// The pattern is not echoed after this point: a presigned URL's query holds its signature.
		if scheme == schemeHTTPS && strings.ContainsAny(pattern, "*[") {
			return errHTTPSGlob
		}
		rest := pattern[len(scheme)+len("://"):]
		bucket, key, _ := strings.Cut(rest, "/")
		if bucket == "" || (scheme != schemeHTTPS && key == "") {
			return errBadObjectURL
		}
	}
	if e := c.Remote.Endpoint; e != "" {
		u, err := url.Parse(e)
		if err != nil || u.Host == "" || (u.Scheme != schemeHTTPS && u.Scheme != "http") ||
			u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errBadEndpoint
		}
	}
	if c.Remote.ConcurrentObjects < 0 {
		return fmt.Errorf("remote.concurrent_objects %w", errNegative)
	}
	if c.Remote.BlockSize < 0 {
		return fmt.Errorf("remote.block_size %w", errNegative)
	}
	return nil
}

// validateCounts rejects a negative number of workers, rows, errors or bytes, or a negative interval.
func (c *Config) validateCounts() error {
	counts := map[string]int{
		"workers": c.Workers, "batch_size": c.BatchSize, "max_row_errors": c.MaxRowErrors,
		"read_buffer_size": c.ReadBufferSize,
	}
	for name, v := range counts {
		if v < 0 {
			return fmt.Errorf("%s %w", name, errNegative)
		}
	}
	if c.PollInterval < 0 {
		return fmt.Errorf("poll_interval %w", errNegative)
	}
	return nil
}

// hasBlank says whether any of names is empty or only spaces.
func hasBlank(names []string) bool {
	return slices.ContainsFunc(names, func(name string) bool { return strings.TrimSpace(name) == "" })
}

// readColumns is the columns to read when Columns is set: those, and every column a role needs.
// It is nil when every column is read.
func (c *Config) readColumns() []string {
	if len(c.Columns) == 0 {
		return nil
	}
	f := c.Fields
	cols := slices.Clone(c.Columns)
	for _, name := range append([]string{f.Timestamp, f.Body, f.Severity, f.TraceID, f.SpanID}, f.Resource...) {
		if name != "" && !slices.Contains(cols, name) {
			cols = append(cols, name)
		}
	}
	return cols
}

// mapping is the part of the configuration that decides how a row becomes a log record.
func (c *Config) mapping() logmap.Options {
	return logmap.Options{
		ResourceAttributes: c.ResourceAttributes, Fields: logmap.Fields(c.Fields), Columns: c.readColumns(),
	}
}

// validateHeaders checks remote.headers: each must be sendable, and there must be an https:// include to send
// them to. A value is never put in the error.
func (c *Config) validateHeaders() error {
	if len(c.Remote.Headers) == 0 {
		return nil
	}
	for name, value := range c.Remote.Headers {
		if err := objectio.CheckHeader(name, string(value)); err != nil {
			return fmt.Errorf("remote.headers: %w", err)
		}
	}
	for _, pattern := range c.Include {
		if schemeOf(pattern) == schemeHTTPS {
			return nil
		}
	}
	return errHeadersWithoutHTTPS
}
