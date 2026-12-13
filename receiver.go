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
	"sync/atomic"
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

	d := &deliverer{ctx: ctx, next: r.next, mapper: m}
	if r.columnar(path) {
		err := streamio.ConsumeColumns(ctx, path, func() (streamio.ColumnConsumer, error) {
			return &batchConsumer{deliver: d.deliver, mapper: m}, nil
		}, opts...)
		if !errors.Is(err, streamio.ErrNotColumnar) {
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			r.logger.Info("read file", zap.String("path", path), zap.Int64("records", d.rows.Load()),
				zap.Duration("took", time.Since(start)))
			return nil
		}
	}
	result, err := streamio.ConsumeFile(ctx, path, func() (streamio.RecordConsumer, error) {
		return consumerFunc(func(recs []record.Record) error { return d.deliver(recs, nil, nil) }), nil
	}, opts...)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	r.logger.Info("read file",
		zap.String("path", path), zap.Int64("records", d.rows.Load()), zap.Int64("rows_skipped", skipped),
		zap.Duration("took", time.Since(start)), zap.Int64("rows_filtered", result.Stats.RowsSkipped))
	return nil
}

// deliverer turns batches of rows into log records and passes them to the next component.
type deliverer struct {
	ctx    context.Context //nolint:containedctx // A read is bound to the context it was started with.
	next   consumer.Logs
	mapper *mapper
	rows   atomic.Int64
}

// deliver maps recs, and the map columns that go with them, to one batch of logs.
func (d *deliverer) deliver(recs []record.Record, strs [][]string, maps []mapColumn) error {
	b := d.mapper.newBatch()
	for i, rec := range recs {
		if strs != nil {
			b.strs = strs[i]
		}
		rest := b.addWithMaps(rec, len(maps))
		for k := range maps {
			b.putMap(rest, &maps[k], i)
		}
	}
	if b.count == 0 {
		return nil
	}
	if err := d.next.ConsumeLogs(d.ctx, b.logs); err != nil {
		return err
	}
	d.rows.Add(int64(b.count))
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

// batchConsumer rebuilds each row of a column batch as a record and delivers them together. Map
// columns are not rebuilt: they are handed on as columns, and their entries go straight into the
// log records.
type batchConsumer struct {
	deliver func(recs []record.Record, strs [][]string, maps []mapColumn) error
	mapper  *mapper
	dicts   map[int]dictStrings
	recs    []record.Record
	strs    [][]string
	maps    []mapColumn
	scratch record.Record
}

// mapColumn is a map column of the batch, with the text of its keys and values ready as Go strings.
type mapColumn struct {
	col          *record.Column
	keys, values texts
}

// texts is the Go strings of a string column: one per dictionary entry if it has a dictionary, else
// the whole batch's bytes as a single string that each row's text is cut from.
type texts struct {
	plain string
	dict  []string
}

// at returns row e of col as a Go string.
func (t texts) at(col *record.Column, e int) string {
	if t.dict != nil {
		return t.dict[col.Indexes[e]]
	}
	return t.plain[col.Offsets[e]:col.Offsets[e+1]]
}

// dictStrings is the Go string for every entry of one dictionary.
type dictStrings struct {
	strs []string
	id   uint64
}

// Which of a column's dictionaries a cached set of strings is for.
const (
	dictOfColumn = iota
	dictOfKeys
	dictOfValues
	dictKinds
)

func (c *batchConsumer) ConsumeBatch(batch record.Batch) error {
	if cap(c.recs) < batch.Rows {
		c.recs = make([]record.Record, batch.Rows)
		c.strs = make([][]string, batch.Rows)
	}
	c.recs, c.strs = c.recs[:batch.Rows], c.strs[:batch.Rows]
	for i := range c.recs {
		c.recs[i], c.strs[i] = c.recs[i][:0], c.strs[i][:0]
	}
	c.maps = c.maps[:0]

	for ci := range batch.Columns {
		col := &batch.Columns[ci]
		switch {
		case col.Kind == record.KindMap && !c.mapper.hasRole(col.Name):
			c.maps = append(c.maps, mapColumn{
				col: col, keys: c.texts(ci, dictOfKeys, col.Keys), values: c.texts(ci, dictOfValues, col.Values),
			})
		case col.Kind == record.KindMap:
			c.appendMapValues(col)
		default:
			c.appendScalars(ci, col)
		}
	}
	return c.deliver(c.recs, c.strs, c.maps)
}

// appendScalars adds a flat column to every row's record.
func (c *batchConsumer) appendScalars(ci int, col *record.Column) {
	var text texts
	if col.Kind == record.KindBytes {
		text = c.texts(ci, dictOfColumn, col)
	}
	for i := range c.recs {
		if col.IsNull(i) {
			continue
		}
		c.recs[i] = c.recs[i].Append(col.Name, col.Value(i))
		s := ""
		if col.Kind == record.KindBytes {
			s = text.at(col, i)
		}
		c.strs[i] = append(c.strs[i], s)
	}
}

// appendMapValues adds a map that fills a role to every row's record, as a value built for the row.
func (c *batchConsumer) appendMapValues(col *record.Column) {
	for i := range c.recs {
		var value record.Value
		value, c.scratch = col.MapValue(i, c.scratch)
		if len(value.Map) == 0 {
			continue
		}
		// The record holds the entries until it is delivered, so they cannot be the shared scratch.
		c.recs[i] = c.recs[i].Append(col.Name, record.Map(append(record.Record(nil), value.Map...)))
		c.strs[i] = append(c.strs[i], "")
	}
}

// texts returns col's strings. A dictionary's are built once for as long as its ID is unchanged; a
// plain column's bytes become one string, so a batch costs one allocation rather than one per value.
func (c *batchConsumer) texts(ci, kind int, col *record.Column) texts {
	if !col.Dictionary() {
		return texts{plain: string(col.Data)}
	}
	return texts{dict: c.dictionary(ci, kind, col)}
}

// dictionary returns the strings of col's dictionary.
func (c *batchConsumer) dictionary(ci, kind int, col *record.Column) []string {
	slot := ci*dictKinds + kind
	if cached, ok := c.dicts[slot]; ok && cached.id == col.DictID {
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
	c.dicts[slot] = dictStrings{id: col.DictID, strs: strs}
	return strs
}
