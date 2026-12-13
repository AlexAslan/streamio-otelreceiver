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
| `include` | required | Paths or globs of the files to read (`filepath.Glob` syntax; `**` is not special). |
| `exclude` | none | Globs of files to leave out of `include`'s matches. |
| `format` | `auto` | `auto`, `ndjson`, `parquet`, `arrow`, `csv` or `tsv`. `auto` detects it from the file's contents, seeing through compression. |
| `poll_interval` | `0s` | At `0` the matched files are read once. Above `0` the patterns are rescanned on that interval and new or changed files are read. |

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
| `batch_size` | `250` | Rows per `plog.Logs` passed down the pipeline. |
| `max_row_errors` | `0` | Unreadable rows to skip per file. `0` fails the file on the first one. Applies to the record path. |
| `resource_attributes` | none | Attributes added to every resource as given. |

## How the settings are checked

`Validate` runs before any file is touched and rejects:

- an empty `include`;
- a `format` that is not in the list;
- an `unmapped` that is not `attributes` or `body`;
- a negative `workers`, `batch_size`, `max_row_errors` or `poll_interval`;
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
