# Receiver comparison

A separate module, so the contrib receivers' dependencies stay out of the receiver itself. It loads
the same 500,000 rows (10 columns) into a consumer that only counts, in every format that can be
compared like with like.

| Format | `streamiofile` | contrib `filelogreceiver` | contrib `otlpjsonfilereceiver` |
|---|---|---|---|
| NDJSON | yes | `json_parser` | |
| CSV | yes | `csv_parser` | |
| TSV | yes | `csv_parser` with a tab delimiter | |
| OTLP JSON lines | | | yes (250 records a line, as the file exporter writes them) |
| Parquet | yes | not supported | not supported |
| Arrow | yes | not supported | not supported |

```sh
cd bench
go test -run TestOutputsAgree ./...                                # do all receivers deliver the same rows?
go test -run xxx -bench Compare -benchtime=1x -count=5 ./...       # throughput, CPU, allocations
# peak memory needs one process per case, see below
```

## Are the receivers doing the same work?

`TestOutputsAgree` reads every file once and checks that each receiver delivers 500,000 records with
the same timestamps (compared by their sum) and the same count of `error` severities. It found a bug
in this receiver while the CSV cases were being added: digits in a text column were not read as a
timestamp. That is fixed, and the test keeps all nine cases honest.

What is *not* the same, and is noted in the table of results:

- `filelog` keeps the raw line as the body and puts every column in attributes; this receiver puts a
  chosen column in the body.
- `otlpjsonfile` reads rows that already have the log-record shape, so it maps no columns.
- `filelog` reads the header line of a CSV or TSV file as a data row (its time does not parse), so it
  delivers one record more than the others; the test leaves it out.

## Results

Apple M3 Max (16 cores), Go 1.27.3, `streamiofilereceiver` with default settings (one worker per CPU),
500,000 rows. The `streamio` rows were re-run after the changes in the row-to-log mapping (now `internal/logmap`) that read the clock
once per batch, reuse a dictionary's severity string and size the attribute map without the columns
that have a role; the contrib rows are from the earlier run. Each case ran in its own process, three times in rotation, and the table is the mean
(rows/s also shows the lowest and highest run). `CPU s` is process CPU time per run, including the
garbage collector. `Peak RSS` is the process's peak resident memory; an idle process holding only the
benchmark setup is 22 MB. `allocs` is per run.

| Format | Receiver | rows/s (min to max) | CPU s | Peak RSS | MB allocated | allocs |
|---|---|---:|---:|---:|---:|---:|
| NDJSON | **streamio** | **2.02 M** (1.96 to 2.09) | 0.73 | 218 MB | 424 | 9.2 M |
| NDJSON | filelog | 0.43 M (0.41 to 0.46) | 1.67 | 30 MB | 1,596 | 28.1 M |
| CSV | **streamio** | **1.84 M** (1.75 to 1.90) | 0.45 | 131 MB | 484 | 11.9 M |
| CSV | filelog | 0.29 M (0.28 to 0.31) | 3.07 | 31 MB | 4,138 | 28.2 M |
| TSV | **streamio** | **1.83 M** (1.80 to 1.84) | 0.45 | 130 MB | 484 | 11.9 M |
| TSV | filelog | 0.31 M (0.29 to 0.33) | 2.98 | 30 MB | 4,138 | 28.2 M |
| OTLP JSON | otlpjsonfile | 0.67 M (0.64 to 0.70) | 0.80 | 56 MB | 872 | 28.4 M |
| Parquet | streamio | 9.46 M (8.23 to 10.20) | 0.49 | 106 MB | 328 | 6.4 M |
| Arrow | streamio | 10.51 M (9.78 to 10.99) | 0.44 | 151 MB | 362 | 8.4 M |

On the same file, `streamio` is about 4.7 times faster than `filelog` on NDJSON and 6 times faster on
CSV and TSV, and it uses less total CPU despite using several cores. It also allocates about a third
as many objects.

**Memory is the other side of that.** `streamio` peaks at 4 to 7 times the memory of `filelog`
(110 to 218 MB against 30 MB), because 16 workers each hold a batch in flight and decode buffers,
where `filelog` reads one line at a time. Fewer `workers` lowers it and also lowers throughput. The
peak does not grow with file size (the Parquet file here is 27 MB, the NDJSON 93 MB), but this has
only been measured at this one size.

## Read the numbers with these differences in mind

- `filelog` reads lines and parses them. It reads one file on one goroutine, and was given a 10 ms poll
  interval so its default 200 ms poll does not dominate.
- This receiver reads one file with several workers, so it uses more cores for less wall time. The
  `CPU s` column is there so that is visible.
- Each run includes startup and shutdown, and the consumer does no work, so an exporter would dilute
  all of them.
- Three single runs per case, not a statistical comparison; treat
  differences under about 10% as noise. Run `benchstat` on a saved output for more.
- Peak RSS comes from `getrusage`, so it needs one process per case: the numbers above do that, and
  running `-bench Compare` in a single process reports a running maximum instead. Set `BENCH_DIR` to a
  folder to keep the generated files between runs.

## In CI

Pull requests get a benchstat comparison of the in-package `BenchmarkReceiver_*` benchmarks against the base
branch. The real-file benchmark and this module are left out of it.
