# Performance

Numbers are in [../bench/README.md](../bench/README.md), with the method and the caveats. This page
explains *why* the receiver is shaped the way it is.

## Where the time goes

A row's journey has four costs. The receiver attacks each of them.

```mermaid
flowchart LR
    a["1. Read and decompress"] --> b["2. Decode into values"] --> c["3. Build the log record"] --> d["4. Hand it on and free it"]

    a -.- ta["Parallel: one worker per row group, record batch or byte range"]
    b -.- tb["Column path: typed vectors,<br/>no per-row value list"]
    c -.- tc["Dictionary strings shared,<br/>maps sized up front"]
    d -.- td["One plog.Logs per 250 rows,<br/>not per row"]
```

| Change | What it removes |
|---|---|
| Parallel decode inside one file | Reading a file on one goroutine. |
| Column path for Parquet and Arrow | A per-row list of values. |
| One Go string per dictionary entry | A string allocation for every repeated value. |
| `EnsureCapacity` on the attribute map | Repeated growth of the map while columns are added. |
| Batches of 250 rows | Per-call overhead through the pipeline. |
| One clock read per batch | `time.Now` for every row, which was over a tenth of CPU time in a profile. |
| Severity text from the dictionary string | A string allocation per row (about 13% of all allocations). |
| Attribute map sized without role columns | Over-allocating the map by the columns that do not become attributes (about 23% of bytes allocated). |

## What is left

A profile of the Parquet path now shows about 70% of allocations inside the OpenTelemetry `pdata`
API itself: every string attribute boxes its value, and every record is an object. That cannot be
avoided from this receiver. About a quarter of CPU is the Parquet reader's page reads, which belong
to streamio, and much of the rest is garbage collection of the batches.

Ideas not done, because they need more than a change here:

- **Column projection.** Reading only the columns a pipeline uses would skip decoding the rest, which
  matters on wide files; see the measurement below. streamio does not expose projection for
  `ConsumeColumns` yet.
- **`GOMEMLIMIT`.** Tuning the collector's memory limit changes how often the collector's GC runs;
  that is a deployment setting.

### What column projection could save

`BenchmarkReceiver_WideAllColumns` reads a 100-column Parquet file (36 integer, 24 float, 24\
dictionary-string, 12 boolean columns and four more for the time, level, message and service).
`BenchmarkReceiver_WideEightColumns` reads a file holding only 8 of them, which is the most that\
skipping the other 92 could save. 200,000 rows, mean of 3 runs, each in its own process:

| | 100 columns | 8 columns | Ratio |
|---|---:|---:|---:|
| rows/s | 0.70 M | 9.67 M | 13.8x |
| bytes allocated per run | 1,218 MB | 98 MB | 12.4x |
| allocations per run | 20.4 M | 1.95 M | 10.5x |
| file size | 100.7 MB | 9.0 MB | 11.2x |
| peak RSS | about 740 MB | about 115 MB | about 6x |

The ratios follow the column count (12.5x here), so cost per column is roughly constant. Real
projection would land a little under this, since the footer of the wide file is still read. Peak
RSS includes the process that wrote the file, so it overstates the gap.

## A real log export

`BenchmarkReceiver_RealFile` reads a Parquet file in the OpenTelemetry logs layout named by
`STREAMIO_REAL_PARQUET`. The one measured is the first 284 million rows (11 GB, 462 row groups, ZSTD)
of [ClickHouse TextBench](https://github.com/ClickHouse/TextBench) `part_000`: 16 columns, three of them
attribute maps (`ResourceAttributes`, `ScopeAttributes`, `LogAttributes`) with dozens of entries a row.

Nested columns mean the receiver reads this file on the **record path**, not the column path.

| Workers | Rows | rows/s | Peak RSS |
|---:|---:|---:|---:|
| 16 (default) | 284 M | 3.03 M | 16.2 GB |
| 2 | 39 M | 0.66 M | 2.9 GB |
| 4 | 39 M | 1.24 M | 4.3 GB |
| 8 | 39 M | 2.22 M | 6.0 GB |
| 16 | 39 M | 3.09 M | 8.7 GB |

- Throughput scales almost linearly with workers, and so does memory: each worker holds a whole
  row group (614,400 rows) of decoded columns, which is over half a gigabyte here.
- Memory also grew with the length of the run (8.7 GB over 39 M rows, 16.2 GB over 284 M), which has
  not been explained. It may be heap fragmentation under 850 GB of allocation churn, or something
  retained; it needs a heap profile taken at the peak.
- About 4 KB and 60 allocations per row, nearly all of them `pdata` attribute objects.
- Sizing nested maps and lists up front (before: grown one entry at a time) made this file 10% faster
  and cut bytes allocated by a quarter.

The record path's memory is the weak point. The column path reads a bounded amount per worker, so
extending it to maps would fix this and not only speed things up.

## What did not help

- **Interning strings per batch with a map.** The map cost more than the allocations it saved.
- **`GOGC`.** Not tried; it is a deployment setting rather than a change to the receiver.

## Measuring

```sh
cd bench
go test -run TestOutputsAgree ./...                                  # same rows out of every receiver?
go test -run xxx -bench Compare -benchtime=1x -count=5 ./...        # throughput, CPU, allocations
```

For a profile of the receiver alone, the in-package benchmarks need no contrib dependencies:

```sh
go test -run xxx -bench Receiver -benchmem -cpuprofile cpu.out
go tool pprof -top cpu.out
```

## Reading the numbers

- Throughput is wall time. The receiver uses several cores to get it, so also read `cpu-s/op`.
- Into a consumer that does nothing, the receiver is the whole cost. In a real pipeline the exporter
  is usually the limit, and the receiver is only as fast as the exporter lets it be.
- Peak memory is higher than `filelog`'s because workers run in parallel: 110 to 218 MB against 30 MB
  on the benchmark files. Lower `workers` to trade speed for memory.
