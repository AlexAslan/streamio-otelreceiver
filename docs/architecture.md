# Architecture

## The pieces

```mermaid
flowchart TB
    subgraph collector["OpenTelemetry Collector"]
        direction TB
        subgraph pkg["package streamiofilereceiver"]
            factory["factory.go<br/>NewFactory"]
            config["config.go<br/>Config, Validate, defaults"]
            recv["receiver.go, source.go<br/>Start / Shutdown<br/>scan, list, open, readFile"]
        end
        subgraph lm["internal/logmap"]
            bc["columns.go<br/>ColumnConsumer<br/>(column batches to records)"]
            conv["mapper.go, batch.go<br/>row to plog.LogRecord"]
        end
        next["consumer.Logs<br/>(next component)"]
    end
    subgraph oio["github.com/AlexAslan/streamio/objectio"]
        objects["Open, List<br/>S3 · GCS · Azure · https<br/>(rangeio: blocks, read-ahead, retries)"]
    end
    subgraph sio["github.com/AlexAslan/streamio"]
        consumeColumns["ConsumeColumnsReaderAt<br/>typed column batches"]
        consumeFile["ConsumeReaderAt<br/>one record per row"]
        decoders["Decoders<br/>NDJSON · CSV/TSV · Parquet · Arrow<br/>compression"]
    end

    factory --> config
    factory --> recv
    recv -- "s3:// gs:// azblob:// https://" --> objects
    objects -- "io.ReaderAt" --> consumeColumns
    recv --> consumeColumns
    recv --> consumeFile
    consumeColumns --> decoders
    consumeFile --> decoders
    consumeColumns -- "record.Batch" --> bc
    consumeFile -- "[]record.Record" --> conv
    bc -- "[]record.Record" --> conv
    conv -- "plog.Logs" --> next
```

| File | Responsibility |
|---|---|
| `factory.go` | Registers the receiver as `streamiofile`, logs only, development stability. |
| `config.go` | The `Config` type, its defaults and `Validate`. No file is touched while validating. |
| `receiver.go` | Lifecycle (`Start`, `Shutdown`), remembering what was read and choosing how to read a file. |
| `source.go` | Where a file or object comes from: listing `include` and `exclude` into `location`s, opening one as a `streamio.Source`, and the `objectStore` seam over `objectio` that tests replace. |
| `internal/metadata` | The component's type and stability. |
| `internal/logmap` | Everything between a row and a `plog.Logs`; it knows nothing of files or the collector's lifecycle. |
| `testdata/` | Configurations the config test loads. |

Inside `internal/logmap`:

| File | Responsibility |
|---|---|
| `mapper.go` | `Mapper`: which column fills which part of a log record. |
| `batch.go` | `Batch`: one `plog.Logs` out of rows, grouping records under resources. |
| `columns.go` | `ColumnConsumer`: rebuilds records from column batches, with the strings of each column built once per batch. |
| `delivery.go` | `Delivery`: hands each batch of logs to the next component and counts rows. |
| `timestamp.go`, `value.go` | Reading timestamps, severities and ids, and copying a value into a log attribute or body. |

## Lifecycle of the receiver

`Start` returns at once. A single background goroutine does the scanning; the parallelism is inside
each file read, not across the scan.

```mermaid
sequenceDiagram
    autonumber
    participant C as Collector
    participant R as fileReceiver
    participant S as streamio
    participant N as Next consumer

    C->>R: Start()
    R-->>C: nil (returns immediately)
    activate R
    Note over R: background goroutine
    loop every scan
        R->>R: matches(): expand include, drop exclude
        loop each file that is new or changed
            R->>S: ConsumeColumns / ConsumeFile (workers)
            S-->>R: batches, from several goroutines
            R->>N: ConsumeLogs(plog.Logs)
        end
        alt poll_interval = 0
            R->>R: log "finished reading" and stop scanning
        else poll_interval > 0
            R->>R: wait for the next tick
        end
    end
    C->>R: Shutdown()
    R->>R: cancel context, wait for the batch in flight
    deactivate R
    R-->>C: nil
```

With `poll_interval: 0` the receiver reads what matches once and then idles until shutdown. The
collector keeps running; it simply has nothing more to read.

## What happens to one file

```mermaid
stateDiagram-v2
    [*] --> Matched: include matches, exclude does not
    Matched --> Skipped: same size, modification time and version as last read
    Matched --> Reading: new, or size or time changed
    Reading --> Done: every row delivered
    Reading --> Failed: error, or next consumer refused a batch
    Done --> Matched: next poll
    Reading --> Reading: object read failed, tried again up to 3 times
    Failed --> Matched: next poll, tried again
    Skipped --> Matched: next poll
    Done --> [*]: shutdown
    note right of Failed
        Rows already delivered stay delivered,
        so a retry can deliver some twice.
    end note
```

"Done" is remembered in memory only, keyed by path or URL, with the size, modification time and, for an object, its version (ETag or generation). See
[delivery.md](delivery.md).

## Files and objects

Both reach the decoders as a `streamio.Source`: an `io.ReaderAt`, a size and a name. `source.go` makes it
the same way for every `include` entry, so nothing after it knows which it is.

| | File | Object |
|---|---|---|
| Listed by | `filepath.Glob`, then `os.Stat` | `objectio.List` (one `https://` URL is opened instead) |
| Opened by | `os.Open` | `objectio.Open`, which reads the range-fetching `rangeio` reader |
| Name on records | the path | `scheme://bucket/key`, never the query or user info |
| Changed when | size or modification time | size, modification time or version |
| On failure | read again at the next poll | tried up to three times, then at the next poll |

The receiver keeps two names for an object. The URL that opens it may hold a signature, so it only goes to
`objectio`; the redacted name is what is logged and put on records. `objectio` fetches large byte ranges
instead of the many small reads a decoder makes, so Parquet column projection also saves network traffic.
The `objectStore` interface is the one place the receiver touches it, which is why the unit tests run
against an in-memory store and only the emulator tests need Docker.

## Choosing how to read: columns or records

streamio offers two read paths. The receiver tries the column path first for formats that have one
and falls back to the record path when streamio says it cannot.

```mermaid
flowchart TD
    start([readFile location]) --> fmt{"Format<br/>(config.format, else detected)"}
    fmt -- "parquet" --> pq{"formats.parquet.columnar?"}
    fmt -- "arrow" --> ar{"formats.arrow.columnar?"}
    fmt -- "ndjson · csv · tsv" --> rec
    pq -- "false" --> rec
    ar -- "false" --> rec
    pq -- "true" --> col
    ar -- "true" --> col
    col["streamio.ConsumeColumnsReaderAt"] --> ok{"Result"}
    ok -- "rows delivered" --> done([done])
    ok -- "ErrNotColumnar<br/>e.g. a Parquet list, an Arrow map of integers" --> rec
    ok -- "other error" --> fail([file failed, logged])
    rec["streamio.ConsumeReaderAt<br/>one record.Record per row"] --> done
```

Both paths give the **same log records**; `TestColumnarMatchesRecordPath` pins that. The column path
only skips work:

| | Record path | Column path |
|---|---|---|
| Unit decoded | a row, as a list of tagged values | a batch of typed vectors per column |
| Strings from a dictionary column | one Go string per row | one Go string per dictionary entry, shared by every row that uses it |
| Formats | all | Parquet and Arrow with flat columns or string maps, and Arrow lists and structs |
| Row errors (`max_row_errors`) | skipped up to the limit | not applicable |

## How rows move: parallel reading

streamio splits a file into independent units: a Parquet row group, an Arrow record batch, or a
byte range of NDJSON, CSV or TSV. Workers claim units from a shared queue. The receiver hands streamio
a *factory* so that every worker gets its own consumer and needs no locks of its own.

```mermaid
flowchart LR
    file[("one file")] --> split["split into units<br/>row groups · record batches · chunks"]
    split --> q[["claim queue"]]
    q --> w1["worker 1<br/>own consumer + mapper state"]
    q --> w2["worker 2<br/>own consumer + mapper state"]
    q --> wn["worker N<br/>(workers, default one per CPU)"]
    w1 -- "plog.Logs<br/>batch_size rows" --> next["next.ConsumeLogs"]
    w2 --> next
    wn --> next
```

Consequences:

- **Order is not kept.** Rows from one file arrive interleaved. A sort processor downstream restores
  order if it matters.
- **The next consumer is called from several goroutines at once.** Collector consumers are required
  to allow that.
- **Parallelism is capped by the file's units.** A Parquet file with one row group is read by one
  worker, however many `workers` are set.
- **Memory does not grow with file size.** For Parquet on the column path it is about `workers × (one batch + one page per column)`.

## From a column batch to a log record

On the column path, each worker turns a batch of vectors back into row-shaped records and hands
them to the same mapper the record path uses.

```mermaid
sequenceDiagram
    autonumber
    participant S as streamio worker
    participant B as batchConsumer
    participant M as mapper / batch
    participant N as next.ConsumeLogs

    S->>B: ConsumeBatch(record.Batch)
    loop each column
        alt dictionary column
            B->>B: build strings once per dictionary id (cached)
        end
        loop each row in the batch
            B->>B: append field (skip nulls) to that row's record
        end
    end
    B->>M: deliver(records, shared strings)
    loop each record
        M->>M: group under resource, map fields to log record
    end
    M->>N: ConsumeLogs(plog.Logs)
    Note over S,B: The batch's vectors are reused for the next batch,<br/>so nothing from it is kept after ConsumeBatch returns.
```

The cache is per worker and per column, keyed by streamio's dictionary id, so a column whose
dictionary does not change from one batch to the next converts its strings only once.
