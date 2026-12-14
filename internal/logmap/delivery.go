package logmap

import (
	"context"
	"sync/atomic"

	"github.com/AlexAslan/streamio/record"
	"go.opentelemetry.io/collector/consumer"
)

// logsFormat is the format name the observability report is given for every batch.
const logsFormat = "file"

// Observer counts the log records a receiver passes on, as accepted or refused. A receiverhelper.ObsReport is one.
type Observer interface {
	StartLogsOp(ctx context.Context) context.Context
	EndLogsOp(ctx context.Context, format string, numLogRecords int, err error)
}

// Delivery turns batches of rows into log records and passes them to the next component.
type Delivery struct {
	ctx    context.Context //nolint:containedctx // A read is bound to the context it was started with.
	next   consumer.Logs
	obs    Observer
	mapper *Mapper
	rows   atomic.Int64
}

// NewDelivery returns a Delivery that maps rows with m and passes the logs to next, reporting each batch to obs
// when it is not nil.
func NewDelivery(ctx context.Context, next consumer.Logs, m *Mapper, obs Observer) *Delivery {
	return &Delivery{ctx: ctx, next: next, mapper: m, obs: obs}
}

// Rows is how many rows have been delivered so far.
func (d *Delivery) Rows() int64 { return d.rows.Load() }

// Columns returns a consumer of column batches; each decode worker needs its own.
func (d *Delivery) Columns() *ColumnConsumer { return &ColumnConsumer{d: d} }

// Records returns a consumer of record batches, which may be shared between workers.
func (d *Delivery) Records() RecordConsumer { return RecordConsumer{d} }

// RecordConsumer delivers batches of records.
type RecordConsumer struct{ d *Delivery }

// Consume delivers recs as one batch of logs.
func (r RecordConsumer) Consume(recs []record.Record) error { return r.d.deliver(recs, nil, nil) }

// deliver maps recs, and the map columns that go with them, to one batch of logs.
func (d *Delivery) deliver(recs []record.Record, strs [][]string, maps []mapColumn) error {
	b := d.mapper.NewBatch()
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
	ctx := d.ctx
	if d.obs != nil {
		ctx = d.obs.StartLogsOp(d.ctx)
	}
	err := d.next.ConsumeLogs(ctx, b.logs)
	if d.obs != nil {
		d.obs.EndLogsOp(ctx, logsFormat, b.count, err)
	}
	if err != nil {
		return err
	}
	d.rows.Add(int64(b.count))
	return nil
}
