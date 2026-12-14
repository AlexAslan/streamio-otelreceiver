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

- **`GOMEMLIMIT`.** Tuning the collector's memory limit changes how often the collector's GC runs;
  that is a deployment setting.

### What column projection saves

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

The ratios follow the column count (12.5x here), so cost per column is roughly constant. Peak RSS includes the
process that wrote the file, so it overstates the gap.

The `columns` setting does this on the wide file: `BenchmarkReceiver_WideProjected` reads the 100-column
file with `columns` naming those 8, and takes 29.8 ms against 282 ms for all columns (9.5x, about
6.7M rows/s) and 99 MB allocated against 1,243 MB. The narrow file takes 19.9 ms, the rest being the
footer and the wide file's page indexes.

## A real log export

`BenchmarkReceiver_RealFile` reads a Parquet file in the OpenTelemetry logs layout named by
`STREAMIO_REAL_PARQUET`. The one measured is the first 284 million rows (11 GB, 462 row groups, ZSTD)
of [ClickHouse TextBench](https://github.com/ClickHouse/TextBench) `part_000`: 16 columns, three of them
attribute maps (`ResourceAttributes`, `ScopeAttributes`, `LogAttributes`) with dozens of entries a row.

String maps are read on the column path (streamio v0.0.12 and later). Before that, nested columns sent
the whole file down the record path:

| 284 M rows, 16 workers | Record path | Column path |
|---|---:|---:|
| rows/s | 3.03 M | **4.64 M** |
| peak RSS | 16.2 GB | **3.2 GB** |
| bytes allocated | 849 GB | 683 GB |
| allocations | 17.6 G | 12.8 G |

| 39 M rows | Record path | Column path |
|---|---:|---:|
| 4 workers: rows/s, RSS | 1.24 M, 4.3 GB | **1.92 M, 0.7 GB** |
| 16 workers: rows/s, RSS | 3.09 M, 8.7 GB | **4.70 M, 2.8 GB** |

- The record path holds a whole row group per worker, so its memory grew with workers (and, for an
  unexplained reason, with the length of the run). The column path holds one batch and a page per
  column, and its memory stayed flat from 39 M rows to 284 M.
- About 45 allocations and 2.4 KB per row remain, nearly all of them `pdata` attribute objects.
- Sizing nested maps and lists up front, and reading maps as columns, are the two changes behind this.

### In a collector

The same file read by the released v0.0.11 collector (`otelcol-streamio`), 16 workers, the file already in the page
cache, with the receiver's own counters scraped once a second from a Prometheus reader:

```yaml
service:
  telemetry:
    metrics:
      level: detailed
      readers:
        - pull: {exporter: {prometheus: {host: 127.0.0.1, port: 8888}}}
```

`otelcol_receiver_accepted_log_records` counts records as they are passed on, and `otelcol_process_cpu_seconds`,
`otelcol_process_memory_rss` and `otelcol_process_runtime_*` give CPU and memory. Every run accepted all
284,196,135 records and refused none.

| 284 M rows, one run each | Records/s | Read time | Cores busy | Peak RSS | CPU |
|---|---:|---:|---:|---:|---:|
| receiver → `nop` | **5.10 M** | 55.7 s | 14.3 | 3.10 GB | 795 core-s |
| `memory_limiter` → `nop` | 4.79 M | 59.3 s | 14.2 | 3.14 GB | 848 core-s |
| `memory_limiter` → `batch` → `nop` | 2.83 M | 100.4 s | 8.5 | 2.81 GB | 849 core-s |

- The receiver is not the limit once a `batch` processor is in the pipeline. Throughput fell by 45% and the busy
  cores from 14 to 8.5, so the receiver spends its time waiting on the processor. That fits one batching
  goroutine, but it has not been profiled here. `memory_limiter` alone cost about 6%.
- Memory stayed flat after the first 10 seconds at about 2.9 GB, and total allocation was 686 GB (2.4 KB a row), the
  same as the earlier run.

Batching in the exporter's sending queue (`sending_queue` with a `batch` section, which the `debug` exporter and
the OTLP exporters accept) is the alternative to the `batch` processor. Same file, `debug` exporter at
`verbosity: basic`, both batching 8,192 records (34,692 batches, 284,196,135 records sent in each):

| 284 M rows, one run each | Records/s | Read time | Cores busy | Peak RSS | CPU |
|---|---:|---:|---:|---:|---:|
| `batch` processor | 2.95 M | 96.3 s | 8.9 | 2.86 GB | 852 core-s |
| queue batching, `num_consumers: 16` | **3.56 M** | 79.8 s | 13.4 | 4.33 GB | 1,076 core-s |
| queue batching, `num_consumers: 1` | 2.79 M | 101.9 s | 13.3 | 6.88 GB | 1,350 core-s |

```yaml
exporters:
  debug:
    verbosity: basic
    sending_queue:
      num_consumers: 16
      block_on_overflow: true   # wait for room instead of refusing the receiver's batch
      sizer: items
      queue_size: 500000
      batch: {min_size: 8192, max_size: 8192, flush_timeout: 200ms}
```

- Queue batching with enough consumers is 21% faster than the `batch` processor and uses the cores it leaves idle,
  but it is still 30% below the receiver alone (5.10 M), and it costs more memory (4.3 GB against 2.9 GB) and
  CPU (26% more). It is not a free replacement.
- With one consumer it is slower than the `batch` processor and holds up to 6.9 GB, because the queue fills while
  the receiver keeps reading. Set `num_consumers` high, and keep `queue_size` to what you can hold in memory.
- Set `block_on_overflow: true`. Without it a full queue returns a retryable error to the receiver, which
  counts the batch as refused.
- The `debug` exporter was used because `nop` takes no configuration. Behind the `batch` processor it read at
  2.95 M, close to the 2.83 M behind `nop`, so the exporter itself is not what limits these runs.

## What did not help

- **Interning strings per batch with a map.** The map cost more than the allocations it saved.
- **A larger Parquet read buffer** (4 KB to 4 MB, on the real file): no change in speed, and memory
  rose with the size. About a sixth of CPU is `pread` copying pages out of the file cache, and that
  is the copy, not the number of calls.
- **A larger `batch_size`.** On the real file 1,000 rows was 10% slower and 4,000 was 22% slower than
  250; 100 was within noise of 250.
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
