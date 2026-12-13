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
- Peak memory (RSS) has not been measured; only allocated bytes per run are.
