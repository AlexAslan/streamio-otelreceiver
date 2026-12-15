package streamiofilereceiver

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/AlexAslan/streamio"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.uber.org/zap"

	"github.com/AlexAslan/streamio-otelreceiver/internal/logmap"
	"github.com/AlexAslan/streamio-otelreceiver/internal/metadata"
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
	version string // the ETag or generation of an object; empty for a file
	size    int64
}

type fileReceiver struct {
	cfg  *Config
	next consumer.Logs
	obs  *receiverhelper.ObsReport
	tel  *metadata.TelemetryBuilder
	// objects lists and opens the objects the include entries name.
	objects objectStore
	// pause is how long to wait before the next attempt at reading an object.
	pause  func(attempt int) time.Duration
	logger *zap.Logger
	done   map[string]stamp
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
}

func newReceiver(cfg *Config, settings receiver.Settings, next consumer.Logs) (*fileReceiver, error) {
	obs, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID: settings.ID, Transport: "file", ReceiverCreateSettings: settings,
	})
	if err != nil {
		return nil, fmt.Errorf("setting up the receiver's telemetry: %w", err)
	}
	tel, err := metadata.NewTelemetryBuilder(settings.TelemetrySettings)
	if err != nil {
		return nil, fmt.Errorf("setting up the receiver's metrics: %w", err)
	}
	r := &fileReceiver{
		cfg: cfg, next: next, obs: obs, tel: tel, logger: settings.Logger, done: map[string]stamp{},
		pause: func(attempt int) time.Duration { return time.Duration(attempt) * time.Second },
	}
	r.objects = cloudStore{opts: r.objectOptions()}
	return r, nil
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
	r.tel.Shutdown()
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

// scan reads every matching file or object that is new or has changed since it was last read.
func (r *fileReceiver) scan(ctx context.Context) {
	locs, err := r.list(ctx)
	if err != nil {
		r.logger.Error("could not list files", zap.Error(err))
		return
	}

	// Local files are read one after another; objects, where each costs a few round trips, may overlap.
	slots := make(chan struct{}, max(r.cfg.Remote.ConcurrentObjects, 1))
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, loc := range locs {
		if ctx.Err() != nil {
			return
		}
		r.mu.Lock()
		seen := r.done[loc.id] == loc.stamp
		r.mu.Unlock()
		if seen {
			continue
		}

		if !loc.remote {
			r.readAndRemember(ctx, loc)
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			r.readAndRemember(ctx, loc)
		}()
	}
}

// readAndRemember reads loc and, if that worked, records it so the next poll skips it unchanged.
func (r *fileReceiver) readAndRemember(ctx context.Context, loc location) {
	if err := r.readWithRetry(ctx, loc); err != nil {
		r.logger.Error("could not read file", zap.String("path", loc.display), zap.Error(err))
		return
	}
	r.mu.Lock()
	r.done[loc.id] = loc.stamp
	r.mu.Unlock()
}

// readAttempts is how many times an object is read before it is given up on until the next poll.
const readAttempts = 3

// readWithRetry reads loc once for a file and up to readAttempts times for an object, waiting longer each
// time, since a network failure is often brief. A file that fails part-way is read again from the start
// on the next poll, so its rows can be delivered twice.
func (r *fileReceiver) readWithRetry(ctx context.Context, loc location) error {
	attempts := 1
	if loc.remote {
		attempts = readAttempts
	}
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err = r.readFile(ctx, loc); err == nil || !retryable(err) || attempt == attempts {
			return err
		}
		r.logger.Warn("could not read object, trying again", zap.String("path", loc.display),
			zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(r.pause(attempt)):
		}
	}
	return err
}

// readFile hands every row of loc to the pipeline.
func (r *fileReceiver) readFile(ctx context.Context, loc location) error {
	start := time.Now()
	src, release, err := r.open(ctx, loc)
	if err != nil {
		return err
	}
	defer release()
	path := loc.display
	m := logmap.NewMapper(r.cfg.mapping(), path)

	var skipped int64
	var skippedMu sync.Mutex
	opts := []streamio.Option{
		streamio.WithParallelWorkers(r.workers()),
		streamio.WithBatchSize(r.cfg.BatchSize),
		streamio.WithCSVHasHeader(r.cfg.Formats.CSV.HasHeader),
	}
	if r.cfg.ReadBufferSize > 0 {
		opts = append(opts, streamio.WithReadBufferSize(r.cfg.ReadBufferSize))
	}
	if cols := r.cfg.readColumns(); cols != nil {
		opts = append(opts, streamio.WithColumns(cols...))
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

	d := logmap.NewDelivery(ctx, r.next, m, r.obs)
	if r.columnar(src) {
		err = streamio.ConsumeColumnsReaderAt(ctx, src, func() (streamio.ColumnConsumer, error) {
			return d.Columns(), nil
		}, opts...)
		if !errors.Is(err, streamio.ErrNotColumnar) {
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			r.logger.Info("read file", zap.String("path", path), zap.Int64("records", d.Rows()),
				zap.Duration("took", time.Since(start)))
			return nil
		}
	}
	result, err := streamio.ConsumeReaderAt(ctx, src, func() (streamio.RecordConsumer, error) {
		return d.Records(), nil
	}, opts...)
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	r.logger.Info("read file",
		zap.String("path", path), zap.Int64("records", d.Rows()), zap.Int64("rows_skipped", skipped),
		zap.Duration("took", time.Since(start)), zap.Int64("rows_filtered", result.Stats.RowsSkipped))
	return nil
}

// columnar reports whether src's format is configured to be read column by column.
func (r *fileReceiver) columnar(src streamio.Source) bool {
	format, ok := formatFor(r.cfg.Format)
	if !ok {
		format = detectFormat(src)
	}
	if format == streamio.FormatParquet {
		return r.cfg.Formats.Parquet.Columnar
	}
	return format == streamio.FormatArrow && r.cfg.Formats.Arrow.Columnar
}

// detectFormat reads src's format from its contents, or from its name if it cannot be read.
func detectFormat(src streamio.Source) streamio.Format {
	format, err := streamio.DetectFormat(src)
	if err != nil {
		return streamio.DetectInputFormat(src.Name)
	}
	return format
}

func (r *fileReceiver) workers() int {
	if r.cfg.Workers > 0 {
		return r.cfg.Workers
	}
	return runtime.GOMAXPROCS(0)
}
