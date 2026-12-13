# Documentation

`streamiofile` is an OpenTelemetry Collector receiver that reads files in bulk and turns every row
into a log record. It is a thin layer over [streamio](https://github.com/AlexAslan/streamio), which
does the reading.

| Read this | To learn |
|---|---|
| [architecture.md](architecture.md) | The pieces, how a file is read from start to finish, and how reading is parallelised. |
| [data-model.md](data-model.md) | How a row becomes a log record: columns to fields, timestamps, severity, types. |
| [configuration.md](configuration.md) | Every setting, its default, and worked examples. |
| [delivery.md](delivery.md) | Ordering, retries, duplicates and restarts: what the receiver promises and what it does not. |
| [distribution.md](distribution.md) | Release archives, the container image, how to verify them, and how a release is made. |
| [performance.md](performance.md) | Why it is fast, what the numbers are, and how to measure them. |
| [../bench/README.md](../bench/README.md) | The comparison with `filelogreceiver` and `otlpjsonfilereceiver`. |

## The idea in one picture

```mermaid
flowchart LR
    files[("Files on disk<br/>NDJSON · CSV · TSV<br/>Parquet · Arrow")]
    subgraph receiver["streamiofile receiver"]
        direction LR
        scan["Find files<br/>include / exclude"] --> read["Read rows<br/>(streamio, in parallel)"] --> map["Map each row<br/>to a log record"]
    end
    next["Next component<br/>processors → exporters"]

    files --> scan
    map -- "plog.Logs, batch by batch" --> next
```

Everything about a file's *shape* (columns, types, compression) is streamio's job. Everything about
*meaning* (which column is the timestamp, the severity, the body) is this receiver's configuration.
