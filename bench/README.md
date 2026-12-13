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
mean of 5 runs of 500,000 rows. `rows/s` is wall time; `CPU s` is process CPU time per run, which
includes the garbage collector; `allocs` is per run.

| Format | Receiver | rows/s | CPU s | MB allocated | allocs |
|---|---|---:|---:|---:|---:|
| NDJSON | **streamio** | **2.03 M** | 0.73 | 511 | 9.2 M |
| NDJSON | filelog | 0.39 M | 2.10 | 1,598 | 28.2 M |
| CSV | **streamio** | **1.69 M** | 0.50 | 572 | 11.9 M |
| CSV | filelog | 0.26 M | 4.27 | 4,141 | 28.2 M |
| TSV | **streamio** | **1.83 M** | 0.46 | 572 | 11.9 M |
| TSV | filelog | 0.26 M | 4.27 | 4,141 | 28.2 M |
| OTLP JSON | otlpjsonfile | 0.65 M | 0.85 | 872 | 28.4 M |
| Parquet | streamio | 9.18 M | 0.53 | 405 | 7.4 M |
| Arrow | streamio | 10.04 M | 0.49 | 450 | 8.4 M |

On the same file, `streamio` is about 5 times faster than `filelog` on NDJSON and 6 to 7 times
faster on CSV and TSV, and it uses less CPU in total despite using several cores. It also allocates about a third as many
objects. The Parquet and Arrow rows have no contrib counterpart; they show
what a columnar format gains over text.

## Read the numbers with these differences in mind

- `filelog` reads lines and parses them. It reads one file on one goroutine, and was given a 10 ms poll
  interval so its default 200 ms poll does not dominate.
- This receiver reads one file with several workers, so it uses more cores for less wall time. The
  `CPU s` column is there so that is visible.
- Each run includes startup and shutdown, and the consumer does no work, so an exporter would dilute
  all of them.
- `-benchtime=1x -count=5` gives five single runs per case, not a statistical comparison; treat
  differences under about 10% as noise. Run `benchstat` on a saved output for more.
- Peak memory (RSS) is not measured.
