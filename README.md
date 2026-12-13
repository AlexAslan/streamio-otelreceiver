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

Add `streamiofilereceiver.NewFactory()` to your collector's receivers, or get a ready-made collector: release archives and a container image are published (see
below, and [docs/distribution.md](docs/distribution.md)).

## Configuration

```yaml
receivers:
  streamiofile:
    include: [/data/logs/*.parquet, /data/export/*.csv.gz]
    exclude: [/data/logs/*.tmp]
    # format: auto            # auto | ndjson | parquet | arrow | csv | tsv
    fields:                   # which columns fill which part of the log record
      timestamp: time
      timestamp_format: auto  # auto | rfc3339 | unix_s | unix_ms | unix_us | unix_ns | a Go layout
      severity: level
      body: message
      trace_id: trace_id      # hex
      span_id: span_id        # hex
      resource: [service]     # columns that go on the resource
      unmapped: attributes    # where the other columns go: attributes | body
    resource_attributes: { env: prod }  # added to every resource
    columns: []               # read only these columns (plus those fields names); empty reads all
    poll_interval: 0s         # 0 reads what matches once; above 0 rescans for new or changed files
    workers: 0                # decode workers per file; 0 = one per CPU
    batch_size: 250           # rows per batch passed down the pipeline
    max_row_errors: 0         # unreadable rows to skip per file (0 fails the file on the first)
    formats:                  # settings that apply to one format only
      csv:                    # also used for tsv
        has_header: true
      parquet:
        columnar: true        # read column by column when possible
      arrow:
        columnar: true
```

## How a row becomes a log record

| Source | Log record |
|---|---|
| `fields.timestamp` | `Timestamp`. Native Parquet/Arrow timestamps and dates are used as they are; text is read as RFC 3339 or the given layout; numbers, and text that is only digits, per `fields.timestamp_format` (`auto` guesses seconds, milliseconds, microseconds or nanoseconds from the size). |
| (always) | `ObservedTimestamp` is the time the row was read. |
| `fields.severity` | `SeverityText` as written, and `SeverityNumber` from the usual names (trace, debug, info, warn, error, fatal and common aliases). |
| `fields.body` | `Body`, with its type kept (string, int, double, bool, map, list). |
| `fields.trace_id`, `fields.span_id` | `TraceID`, `SpanID`, if the value is valid hex of the right length. |
| `fields.resource` | Resource attributes. Rows with different values go in different `ResourceLogs`. |
| every other column | A log attribute with its type kept, or a map in the body when `fields.unmapped: body`. Null values are left out. |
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
- Parquet and Arrow files with flat columns are read column by column (`formats.parquet.columnar` and
  `formats.arrow.columnar`, both on by default), which skips building a record per row and shares one string per dictionary entry. Other
  files, and any file with nested columns, are read as records with no change in output.
- On this machine, into a consumer that only counts rows: about 9M to 10M rows/s from Parquet and
  Arrow, 2M from NDJSON and 1.8M from CSV and TSV, which is 4.7 to 6 times `filelogreceiver` on
  the same files, at several times its peak memory (see [`bench/`](bench/README.md)). A real pipeline will be limited by its exporter.

## Documentation

[`docs/`](docs/README.md) explains the data flow with diagrams: [architecture](docs/architecture.md),
[how a row becomes a log record](docs/data-model.md), [configuration](docs/configuration.md),
[delivery guarantees](docs/delivery.md) and [performance](docs/performance.md).

## Getting a collector with it

Each release has `otelcol-streamio` archives for Linux, macOS and Windows on amd64 and arm64, built with
[`ocb`](https://opentelemetry.io/docs/collector/custom-collector/), plus `checksums.txt` and a build
provenance attestation. Check an archive with `gh attestation verify <archive> --repo AlexAslan/streamio-otelreceiver`.

A container image for linux/amd64 and linux/arm64 is published with each release:

```sh
docker run --rm -v "$PWD/collector.yaml:/etc/otelcol/config.yaml:ro" ghcr.io/alexaslan/streamio-otelreceiver:latest
```

The image has a build provenance attestation too:

```sh
gh attestation verify oci://ghcr.io/alexaslan/streamio-otelreceiver:latest --repo AlexAslan/streamio-otelreceiver
```

To build your own, add the receiver to your manifest, or build the one in this repo:

```sh
go install go.opentelemetry.io/collector/cmd/builder@v0.167.0
builder --config builder-config.yaml
./dist/otelcol-streamio --config collector.yaml
```

`collector.example.yaml` is a starting point. CI builds this manifest on every change and checks the receiver
is in the result.
