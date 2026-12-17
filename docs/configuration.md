# Configuration

The receiver is named `streamiofile`. Settings fall into four groups.

```mermaid
flowchart LR
    cfg["streamiofile:"]
    cfg --> files["Which files<br/>include · exclude · format · poll_interval"]
    cfg --> fields["fields:<br/>which column fills which part of the record"]
    cfg --> fmts["formats:<br/>csv · parquet · arrow"]
    cfg --> run["How to read<br/>workers · batch_size · max_row_errors"]
    cfg --> res["resource_attributes<br/>added to every resource"]
```

## Reference

### Files

| Key | Default | Meaning |
|---|---|---|
| `include` | required | Paths or globs of the files to read (`filepath.Glob` syntax; `**` is not special), or object URLs: `s3://bucket/key-glob`, `gs://bucket/key-glob`, `azblob://account/container/key-glob`, or one `https://` URL (see [Objects](#objects)). |
| `exclude` | none | Globs of files to leave out of `include`'s matches. For objects, a pattern without a `/` is matched against the key's last segment and one with a `/` against the whole URL. |
| `format` | `auto` | `auto`, `ndjson`, `parquet`, `arrow`, `csv` or `tsv`. `auto` detects it from the file's contents, seeing through compression. |
| `poll_interval` | `0s` | At `0` the matched files are read once. Above `0` the patterns are rescanned on that interval and new or changed files are read. |

### Objects

An `include` entry with a URL scheme reads objects instead of files. The reading is done by
[`objectio`](https://github.com/AlexAslan/streamio/blob/main/docs/objectio.md), which fetches large byte
ranges instead of the many small reads a decoder makes, so Parquet projection (`columns`) also saves network
traffic.

| Key | Default | Meaning |
|---|---|---|
| `remote.endpoint` | none | Send requests to an S3-compatible service or an emulator instead of the cloud. No user info, query or fragment. |
| `remote.region` | from the environment | The S3 region. |
| `remote.path_style` | `false` | Address S3 buckets as `host/bucket/key`, which most S3-compatible services need. |
| `remote.allow_insecure` | `false` | Allow a plain `http://` endpoint, including one named by `AWS_ENDPOINT_URL` or `STORAGE_EMULATOR_HOST`. |
| `remote.anonymous` | `false` | Send no credentials for `s3://`, `gs://` and `azblob://` includes, to read a public bucket. |
| `remote.headers` | none | Headers, such as `X-Api-Key` or `Authorization`, sent with every request to an `https://` include (all of them, if there are several). Values are secrets: shown as `[REDACTED]`, never logged, and dropped when a redirect changes the scheme, host or port. Needs an `https://` include. |
| `remote.block_size` | 4 MiB | Bytes per request. |
| `remote.concurrent_objects` | 1 | Objects read at the same time. Raise it for many small objects, where each costs a few round trips; memory grows with it, since every object has its own workers and cache. |

- **Credentials** are never configured here. They come from each cloud's default chain (AWS environment,
  shared config, IRSA; Google Application Default Credentials; `AZURE_STORAGE_KEY` or the Azure default
  chain), or from a presigned `https://` URL. A URL's query string, which holds its signature, is never logged
  or put on a record: `log.file.path` is `s3://bucket/key`.
- **Globs** stay within one `/`-separated segment, and there is no `**`. An `https://` entry names one
  object and cannot hold `*` or `[`.
- **Listing** costs requests in proportion to the keys under the pattern's literal prefix, on every poll:
  keep the prefix narrow and `poll_interval` generous. An object is read again when its size, modified time or
  version (ETag or generation) changes. Reading new objects from storage events instead is tracked in
  [#18](https://github.com/AlexAslan/streamio-otelreceiver/issues/18).
- **Failures:** a read that fails is tried up to three times with a growing pause, except when the object is
  missing or forbidden. A file that fails part-way is read again from the start on the next poll, so rows can
  be delivered twice (at least once), as for local files.
- **Compressed objects:** a `.gz`, `.zst` or other compressed object is read through to the end and decompressed
  into memory, spilling to a temporary file past 64 MiB, before its rows are read, as for a compressed local file.
  It costs the object's whole size in transfer and a temporary file as large as the decompressed data. Streaming
  it instead is tracked in [streamio#60](https://github.com/AlexAslan/streamio/issues/60).
- **Binary size:** on the collector built from `builder-config.yaml` (stripped), the receiver without object
  support is 65.1 MB. With every provider it is 88.8 MB (+23.7 MB). The providers are separate packages
  (`objectio/providers/{aws,azure,gcp}`), and the receiver's `providers.go` lists the ones a build links.
  The `objectio_no_gcs` build tag selects the file that leaves out Google Cloud Storage:

  | Build | Size | Over no objects |
  |---|---:|---:|
  | all providers | 88.8 MB | +23.7 MB |
  | `-tags objectio_no_gcs` | 71.2 MB | +6.1 MB |
  | AWS only (edit `providers_no_gcs.go`) | 68.8 MB | +3.7 MB |

  The released collector and container image are built with `objectio_no_gcs` (`build_tags` in
  `builder-config.yaml`), so `gs://` does not work in them. To read from Google Cloud Storage, remove that line
  and build your own collector with `ocb`.

  An include for a provider that was left out fails with `objectio: no provider for this URL scheme`.
- **Memory:** each worker may hold about 32 MiB of fetched blocks. Many small objects are read one after
  another and cost a few requests each.

### Fields

| Key | Default | Meaning |
|---|---|---|
| `fields.timestamp` | none | Column holding the event time. Without it `Timestamp` stays zero. |
| `fields.timestamp_format` | `auto` | `auto`, `rfc3339`, `unix_s`, `unix_ms`, `unix_us`, `unix_ns`, or a Go time layout such as `2006-01-02 15:04:05`. See [data-model.md](data-model.md#the-timestamp). |
| `fields.severity` | none | Column holding a level such as `info` or `ERROR`. |
| `fields.body` | none | Column that becomes the body, with its type kept. |
| `fields.trace_id`, `fields.span_id` | none | Columns holding hex ids (32 and 16 characters). |
| `fields.resource` | none | Columns whose values go on the resource. Rows that differ in them are delivered under different resources. |
| `fields.unmapped` | `attributes` | Where the remaining columns go: `attributes`, or `body` as a map. |

A column can fill only one role. `fields.body` cannot be set together with `fields.unmapped: body`.

### Formats

| Key | Default | Meaning |
|---|---|---|
| `formats.csv.has_header` | `true` | The first row of a CSV or TSV file names the columns. Set `false` for a file with no header row. |
| `formats.parquet.columnar` | `true` | Read Parquet column by column when possible. Turn it off to compare with the record path. |
| `formats.arrow.columnar` | `true` | The same for Arrow. |

`formats.csv` applies to TSV too.

### Reading

| Key | Default | Meaning |
|---|---|---|
| `workers` | `0` | Decode workers per file. `0` means one per CPU. |
| `columns` | all | The only columns to read, plus every column `fields` names. Parquet and Arrow never read the others; NDJSON, CSV and TSV read everything and drop the rest. A name also selects a map column's entries (`attributes.region` selects `attributes`). |
| `read_buffer_size` | `0` | Bytes of read buffer each worker holds for an NDJSON, CSV or TSV file. `0` means 32 MiB. See [memory](#memory). |
| `batch_size` | `250` | Rows per `plog.Logs` passed down the pipeline. |
| `max_row_errors` | `0` | Unreadable rows to skip per file. `0` fails the file on the first one. Applies to the record path. |
| `resource_attributes` | none | Attributes added to every resource as given. |

### Memory

An NDJSON, CSV or TSV file is read in chunks, and each worker holds a read buffer the size of its chunk, up to
32 MiB. Memory therefore climbs with the size of the file and levels off at about 70 MB per worker, so 16
workers on a file of 1 GB or more peak at about 1.1 GB. Parquet and Arrow do not use a read buffer.

Measured on a 1.95 GB NDJSON file (10M rows, 16 cores, `workers: 0`):

| `read_buffer_size` | Peak memory | Rows/s |
|---|---:|---:|
| `0` (32 MiB) | 1.1 GB | 7.7M |
| `16777216` | 0.7 to 0.8 GB | 6.6M |
| `8388608` | 0.5 GB | 6.3M |
| `4194304` | 0.3 to 0.35 GB | 5.2M |

For the same saving, a smaller buffer costs less speed than fewer workers: `4194304` with every worker reads about
5.2M rows/s in about 340 MB, while `workers: 8` with the default buffer reads about 5.1M rows/s in about 585 MB.

### Telemetry

The receiver reports the collector's standard receiver metrics, so existing dashboards and alerts work:

| Metric | Meaning |
|---|---|
| `otelcol_receiver_accepted_log_records` | Log records the next component took. |
| `otelcol_receiver_refused_log_records` | Log records the next component returned an error for. |
| `otelcol_receiver_streamiofile_object_requests` | Requests made to object storage while reading objects. |
| `otelcol_receiver_streamiofile_object_bytes_fetched` | Bytes fetched from object storage. More than the bytes decoded when blocks are fetched and not used. |
| `otelcol_receiver_streamiofile_object_retries` | Requests to object storage that were retried after a failure. |

The three object metrics have no per-object attributes, because an object name would make their cardinality grow with
the bucket. They count reads only: listing requests are not included, and they are added when an object's read ends.

Each batch of `batch_size` rows counts once as it is passed on, so the counters climb steadily while a large file is read. Both carry the
`receiver` and `transport` (`file`) attributes. Set `service::telemetry::metrics::level` to `normal` or above
and add a `prometheus` reader to scrape them, along with the collector's own `otelcol_process_*` CPU and memory
metrics.

## How the settings are checked

`Validate` runs before any file is touched and rejects:

- an empty `include`;
- a `format` that is not in the list;
- an `unmapped` that is not `attributes` or `body`;
- an `include` URL with an unknown scheme, a bucket with no key, or a glob in an `https://` URL; a `remote.endpoint` that is not an `http(s)` URL or holds user info, a query or a fragment; a negative `remote.block_size` or `remote.concurrent_objects`; `remote.headers` with a reserved name (`Range`, `If-Match`, `Host`, `User-Agent` and the like), a bad name or value, or no `https://` include;
- a negative `workers`, `batch_size`, `max_row_errors`, `read_buffer_size` or `poll_interval`;
- one column named for two roles, or a resource column that is also a role;
- an empty name in `fields.resource` or `columns`;
- `fields.body` together with `fields.unmapped: body`.

## Examples

### Parquet log export

```yaml
receivers:
  streamiofile:
    include: [/data/logs/*.parquet]
    fields:
      timestamp: time            # a Parquet timestamp column is used as it is
      severity: level
      body: message
      resource: [service, host]
```

### CSV with a text timestamp

```yaml
receivers:
  streamiofile:
    include: [/data/export/*.csv]
    fields:
      timestamp: created_at
      timestamp_format: "2006-01-02 15:04:05"
      severity: severity
      body: description
```

Every CSV value is text, so the other columns arrive as string attributes.

### A file with no header

```yaml
receivers:
  streamiofile:
    include: [/data/raw/*.tsv]
    format: tsv
    formats:
      csv:
        has_header: false
```

Without a header row the columns are named `col0`, `col1` and so on, so `fields.timestamp: col0` picks
the first.

### Keep a whole row together as the body

```yaml
receivers:
  streamiofile:
    include: [/data/events/*.ndjson]
    fields:
      timestamp: ts
      unmapped: body             # every other column becomes a map in the body
```

### Watch a folder

```yaml
receivers:
  streamiofile:
    include: [/var/spool/exports/*.parquet]
    exclude: [/var/spool/exports/*.tmp]
    poll_interval: 30s           # pick up new or changed files
```

A file still being written can be read half way. Write to a name `exclude` matches (here `.tmp`) and
rename it when it is complete.

## A full pipeline

```mermaid
flowchart LR
    r["streamiofile<br/>receiver"] --> m["memory_limiter"] --> b["batch"] --> e["otlp / file / ... exporter"]
```

```yaml
service:
  pipelines:
    logs:
      receivers: [streamiofile]
      processors: [memory_limiter, batch]
      exporters: [otlp]
```

The receiver reads as fast as the pipeline accepts; put a `memory_limiter` first so a slow exporter
applies back-pressure instead of growing memory. See [delivery.md](delivery.md).
