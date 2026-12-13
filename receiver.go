package streamiofilereceiver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

// formatFor maps a configured format name to streamio's, reporting false for auto.
func formatFor(name string) (streamio.Format, bool) {
	switch name {
	case "ndjson":
		return streamio.FormatJSON, true
	case "parquet":
		return streamio.FormatParquet, true
	case "arrow":
		return streamio.FormatArrow, true
	case "csv":
		return streamio.FormatCSV, true
	case "tsv":
		return streamio.FormatTSV, true
	default:
		return "", false
	}
}

// stamp identifies a version of a file, so a file that changed is read again.
type stamp struct {
	modTime time.Time
	size    int64
}

type fileReceiver struct {
	cfg    *Config
	next   consumer.Logs
	logger *zap.Logger
	done   map[string]stamp
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
}

func newReceiver(cfg *Config, settings receiver.Settings, next consumer.Logs) *fileReceiver {
	return &fileReceiver{cfg: cfg, next: next, logger: settings.Logger, done: map[string]stamp{}}
}

// Start begins reading in the background; it returns at once.
func (r *fileReceiver) Start(_ context.Context, _ component.Host) error {
	// The context Start receives ends when startup does, so the run gets its own.
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.run(ctx)
	}()
	return nil
}

// Shutdown stops reading and waits for the batch in flight to be delivered.
func (r *fileReceiver) Shutdown(context.Context) error {
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
	return nil
}

func (r *fileReceiver) run(ctx context.Context) {
	r.scan(ctx)
	if r.cfg.PollInterval <= 0 {
		r.logger.Info("finished reading the matched files")
		return
	}

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.scan(ctx)
		}
	}
}

// scan reads every matching file that is new or has changed since it was last read.
func (r *fileReceiver) scan(ctx context.Context) {
	files, err := r.matches()
	if err != nil {
		r.logger.Error("could not list files", zap.Error(err))
		return
	}

	for _, path := range files {
		if ctx.Err() != nil {
			return
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			r.logger.Warn("could not stat file", zap.String("path", path), zap.Error(statErr))
			continue
		}
		current := stamp{modTime: info.ModTime(), size: info.Size()}

		r.mu.Lock()
		seen := r.done[path] == current
		r.mu.Unlock()
		if seen {
			continue
		}

		if err = r.readFile(ctx, path); err != nil {
			r.logger.Error("could not read file", zap.String("path", path), zap.Error(err))
			continue
		}
		r.mu.Lock()
		r.done[path] = current
		r.mu.Unlock()
	}
}

// matches expands Include and Exclude into a sorted, de-duplicated list of files.
func (r *fileReceiver) matches() ([]string, error) {
	set := map[string]struct{}{}
	for _, pattern := range r.cfg.Include {
		found, err := filepath.Glob(pattern)
		if err != nil {
			return nil, fmt.Errorf("include %q: %w", pattern, err)
		}
		for _, p := range found {
			if info, statErr := os.Stat(p); statErr == nil && info.Mode().IsRegular() {
				set[p] = struct{}{}
			}
		}
	}
	for _, pattern := range r.cfg.Exclude {
		for p := range set {
			if ok, err := filepath.Match(pattern, p); err != nil {
				return nil, fmt.Errorf("exclude %q: %w", pattern, err)
			} else if ok {
				delete(set, p)
			}
		}
	}

	files := make([]string, 0, len(set))
	for p := range set {
		files = append(files, p)
	}
	sort.Strings(files)
	return files, nil
}

// readFile hands every row of path to the pipeline.
func (r *fileReceiver) readFile(ctx context.Context, path string) error {
	start := time.Now()
	m := newMapper(r.cfg, path)

	var skipped int64
	var skippedMu sync.Mutex
	opts := []streamio.Option{
		streamio.WithParallelWorkers(r.workers()),
		streamio.WithBatchSize(r.cfg.BatchSize),
		streamio.WithCSVHasHeader(r.cfg.Formats.CSV.HasHeader),
	}
	if f, ok := formatFor(r.cfg.Format); ok {
		opts = append(opts, streamio.WithInputFormat(f))
	}
	if r.cfg.MaxRowErrors > 0 {
		opts = append(opts, streamio.WithMaxRowErrors(r.cfg.MaxRowErrors, func(error) {
			skippedMu.Lock()
			skipped++
			skippedMu.Unlock()
		}))
	}

	var rows int64
	var rowsMu sync.Mutex
	deliverStrings := func(recs []record.Record, strs [][]string) error {
		b := m.newBatch()
		for i, rec := range recs {
			if strs != nil {
				b.strs = strs[i]
			}
			b.add(rec)
		}
		if b.count == 0 {
			return nil
		}
		if consumeErr := r.next.ConsumeLogs(ctx, b.logs); consumeErr != nil {
			return consumeErr
		}
		rowsMu.Lock()
		rows += int64(b.count)
		rowsMu.Unlock()
		return nil
	}
	if r.columnar(path) {
		err := streamio.ConsumeColumns(ctx, path, func() (streamio.ColumnConsumer, error) {
			return &batchConsumer{deliver: deliverStrings}, nil
		}, opts...)
		if !errors.Is(err, streamio.ErrNotColumnar) {
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			r.logger.Info("read file", zap.String("path", path), zap.Int64("records", rows),
				zap.Duration("took", time.Since(start)))
			return nil
		}
	}
	result, err := streamio.ConsumeFile(ctx, path, func() (streamio.RecordConsumer, error) {
		return consumerFunc(func(recs []record.Record) error { return deliverStrings(recs, nil) }), nil
	}, opts...)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	r.logger.Info("read file",
		zap.String("path", path), zap.Int64("records", rows), zap.Int64("rows_skipped", skipped),
		zap.Duration("took", time.Since(start)), zap.Int64("rows_filtered", result.Stats.RowsSkipped))
	return nil
}

// columnar reports whether path's format is configured to be read column by column.
func (r *fileReceiver) columnar(path string) bool {
	format, ok := formatFor(r.cfg.Format)
	if !ok {
		format = detectFormat(path)
	}
	if format == streamio.FormatParquet {
		return r.cfg.Formats.Parquet.Columnar
	}
	return format == streamio.FormatArrow && r.cfg.Formats.Arrow.Columnar
}

// detectFormat reads path's format from its contents, or from its name if it cannot be read.
func detectFormat(path string) streamio.Format {
	f, err := os.Open(path)
	if err != nil {
		return streamio.DetectInputFormat(path)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return streamio.DetectInputFormat(path)
	}
	format, err := streamio.DetectFormat(streamio.Source{Reader: f, Name: path, Size: info.Size()})
	if err != nil {
		return streamio.DetectInputFormat(path)
	}
	return format
}

func (r *fileReceiver) workers() int {
	if r.cfg.Workers > 0 {
		return r.cfg.Workers
	}
	return runtime.GOMAXPROCS(0)
}

// consumerFunc adapts a function to streamio.RecordConsumer.
type consumerFunc func([]record.Record) error

func (f consumerFunc) Consume(recs []record.Record) error { return f(recs) }

// batchConsumer rebuilds each row of a column batch as a record and delivers them together.
type batchConsumer struct {
	deliver func(recs []record.Record, strs [][]string) error
	dicts   map[int]dictStrings
	recs    []record.Record
	strs    [][]string
}

// dictStrings is the Go string for every entry of one dictionary.
type dictStrings struct {
	strs []string
	id   uint64
}

func (c *batchConsumer) ConsumeBatch(batch record.Batch) error {
	if cap(c.recs) < batch.Rows {
		c.recs = make([]record.Record, batch.Rows)
		c.strs = make([][]string, batch.Rows)
	}
	c.recs, c.strs = c.recs[:batch.Rows], c.strs[:batch.Rows]
	for i := range c.recs {
		c.recs[i], c.strs[i] = c.recs[i][:0], c.strs[i][:0]
	}

	for ci := range batch.Columns {
		col := &batch.Columns[ci]
		var shared []string
		if col.Dictionary() {
			shared = c.dictionary(ci, col)
		}
		for i := range c.recs {
			if col.IsNull(i) {
				continue
			}
			c.recs[i] = c.recs[i].Append(col.Name, col.Value(i))
			s := ""
			if shared != nil {
				s = shared[col.Indexes[i]]
			}
			c.strs[i] = append(c.strs[i], s)
		}
	}
	return c.deliver(c.recs, c.strs)
}

// dictionary returns the strings for col's dictionary, built once for as long as its ID is unchanged.
func (c *batchConsumer) dictionary(ci int, col *record.Column) []string {
	if cached, ok := c.dicts[ci]; ok && cached.id == col.DictID {
		return cached.strs
	}
	n := len(col.DictOffsets) - 1
	strs := make([]string, n)
	for e := range n {
		strs[e] = string(col.DictData[col.DictOffsets[e]:col.DictOffsets[e+1]])
	}
	if c.dicts == nil {
		c.dicts = map[int]dictStrings{}
	}
	c.dicts[ci] = dictStrings{id: col.DictID, strs: strs}
	return strs
}
