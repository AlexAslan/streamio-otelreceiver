# streamiofilereceiver

An OpenTelemetry Collector receiver that bulk-loads files and turns every row into a **log record**.
It reads whatever streamio reads: NDJSON, CSV, TSV, Parquet and Arrow IPC, optionally gzip, zstd,
bzip2, xz, LZ4, Snappy or Brotli compressed, with the format detected from the file's contents.

It depends on [streamio](https://github.com/AlexAslan/streamio) for reading the files, and is its
own module so the OpenTelemetry dependencies never reach streamio.

## Install

```sh
go get github.com/AlexAslan/streamio-otelreceiver
```

Add `streamiofilereceiver.NewFactory()` to your collector's receivers, or build one with `ocb` (see
below).

## Configuration

```yaml
receivers:
  streamiofile:
    include: [/data/logs/*.parquet, /data/export/*.csv.gz]
    exclude: [/data/logs/*.tmp]
    # format: auto            # auto | ndjson | parquet | arrow | csv | tsv
    timestamp_field: time
    timestamp_format: auto    # auto | rfc3339 | unix_s | unix_ms | unix_us | unix_ns | a Go layout
    severity_field: level
    body_field: message
    trace_id_field: trace_id  # hex
    span_id_field: span_id    # hex
    resource_fields: [service]          # columns that go on the resource
    resource_attributes: { env: prod }  # added to every resource
    unmapped: attributes      # where the other columns go: attributes | body
    poll_interval: 0s         # 0 reads what matches once; above 0 rescans for new or changed files
    workers: 0                # decode workers per file; 0 = one per CPU
    batch_size: 250           # rows per batch passed down the pipeline
    max_row_errors: 0         # unreadable rows to skip per file (0 fails the file on the first)
    csv_has_header: true
    columnar: true            # read Parquet and Arrow column by column when possible
```

## How a row becomes a log record

| Source | Log record |
|---|---|
| `timestamp_field` | `Timestamp`. Native Parquet/Arrow timestamps and dates are used as they are; text is read as RFC 3339 or the given layout; numbers per `timestamp_format` (`auto` guesses seconds, milliseconds, microseconds or nanoseconds from the size). |
| (always) | `ObservedTimestamp` is the time the row was read. |
| `severity_field` | `SeverityText` as written, and `SeverityNumber` from the usual names (trace, debug, info, warn, error, fatal and common aliases). |
| `body_field` | `Body`, with its type kept (string, int, double, bool, map, list). |
| `trace_id_field`, `span_id_field` | `TraceID`, `SpanID`, if the value is valid hex of the right length. |
| `resource_fields` | Resource attributes. Rows with different values go in different `ResourceLogs`. |
| every other column | A log attribute with its type kept, or a map in the body when `unmapped: body`. Null values are left out. |
| the file | Resource attribute `log.file.path`. |

Dates and timestamps that are not the event time become their text, since OpenTelemetry values have
no such types. Unsigned integers above the int64 range become strings.

## Behavior

- Files are read in parallel within the file (row groups, record batches, chunks), so rows from one
  file arrive out of order. Add a sort processor downstream if order matters.
- A file is read once per size and modification time. With `poll_interval` set, new or changed files
  are picked up; the record of what was read is in memory only, so a restart reads everything again.
- If the next component refuses a batch, that file stops with an error, is logged, and is retried on
  the next poll. Rows already delivered are not taken back, so a retry can deliver them twice.
- Parquet and Arrow files with flat columns are read column by column (`columnar: true`, the
  default), which skips building a record per row and shares one string per dictionary entry. Other
  files, and any file with nested columns, are read as records with no change in output.
- On this machine, into a consumer that only counts rows: 5M to 9M rows/s from Parquet (more with more row groups), 2M from NDJSON
  (see `bench/` for a comparison with `filelogreceiver` and `otlpjsonfilereceiver`). A real pipeline will
  be limited by its exporter.

## Building a collector with it

`builder-config.yaml` is an [`ocb`](https://opentelemetry.io/docs/collector/custom-collector/)
manifest that includes this receiver:

```sh
go install go.opentelemetry.io/collector/cmd/builder@latest
builder --config builder-config.yaml
./dist/otelcol-streamio --config collector.yaml
```

I have not run `ocb` against this manifest; the receiver itself is tested through the collector's
`receivertest` and `consumertest` helpers.
